"""Command line entrypoint for hb-market-recorder."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import inspect
import logging
import math
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from market_recorder.__about__ import __version__
from market_recorder.recorder import Recorder, cancel_and_reap, install_stop_signals

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from market_recorder.gateway import MarketDataGatewayLike

logger = logging.getLogger(__name__)

MAX_INTERVAL_S = 86_400  # upper bound for --stall-timeout / --rotate-interval (1 day)


class FactoryError(Exception):
    """The --gateway-factory could not be resolved or did not produce a gateway."""


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hb-market-recorder",
        description="Record L1 market data and trades to JSONL(.gz) tapes.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command")
    rec = sub.add_parser("record", help="record L1 quotes and trades from an injected gateway")
    rec.add_argument(
        "--gateway-factory",
        required=True,
        metavar="MODULE:CALLABLE",
        help="callable returning a market data gateway (sync or awaitable)",
    )
    rec.add_argument("--venue", default="kraken")
    rec.add_argument("--pairs", default="BTC-USD,ETH-USD", help="comma separated trading pairs")
    rec.add_argument("--out-dir", type=Path, default=Path("tapes"))
    rec.add_argument(
        "--gzip",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="gzip tape files (default: on)",
    )
    rec.add_argument("--max-bytes", type=int, default=None, help="rotate past N uncompressed bytes")
    rec.add_argument(
        "--rotate-interval",
        type=float,
        default=3600,
        help="start a new tape file every N seconds; 0 disables (default 3600)",
    )
    rec.add_argument(
        "--stall-timeout",
        type=float,
        default=300,
        help="exit 1 if no update or trade arrives for N seconds; 0 disables (default 300)",
    )
    rec.add_argument(
        "--log-level",
        type=str.upper,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
    )
    return parser


def resolve_factory(spec: str) -> Callable[[], Any]:
    """Resolve ``MODULE:CALLABLE`` to a callable."""
    module_name, sep, attr = spec.partition(":")
    if not sep or not module_name or not attr:
        msg = f"invalid --gateway-factory {spec!r}: expected MODULE:CALLABLE"
        raise FactoryError(msg)
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        msg = f"cannot import factory module {module_name!r}: {exc}"
        raise FactoryError(msg) from exc
    factory = getattr(module, attr, None)
    if not callable(factory):
        msg = f"{module_name!r} has no callable {attr!r}"
        raise FactoryError(msg)
    return factory  # type: ignore[no-any-return]


def parse_pairs(raw: str) -> list[str]:
    """Split a comma separated pair list, dropping blanks and duplicates (order kept)."""
    return list(dict.fromkeys(p.strip() for p in raw.split(",") if p.strip()))


async def _build_gateway(factory: Callable[[], Any]) -> MarketDataGatewayLike:
    try:
        gateway = factory()
        if inspect.isawaitable(gateway):
            gateway = await gateway
    except Exception as exc:
        msg = f"gateway factory failed: {exc}"
        raise FactoryError(msg) from exc
    for method in ("subscribe_orderbook", "subscribe_trades"):
        if not callable(getattr(gateway, method, None)):
            msg = f"gateway factory returned {type(gateway).__name__!r} without {method}()"
            raise FactoryError(msg)
    return gateway  # type: ignore[no-any-return]


class _CliStop:
    """SIGTERM/SIGINT handling owned by the CLI for its whole run, factory phase included.

    A signal sets ``signalled`` and ``event``; once the recorder exists it also asks it to stop.
    ``_supervise`` reacts to ``event`` by cancelling the CLI task while it awaits the factory.
    """

    def __init__(self) -> None:
        self.signalled = False
        self.event = asyncio.Event()
        self.building = False  # the CLI task is awaiting the gateway factory
        self.recorder: Recorder | None = None

    def __call__(self) -> None:
        self.signalled = True
        self.event.set()
        if self.recorder is not None:
            self.recorder.request_stop()


async def _shutdown_gateway(gateway: MarketDataGatewayLike) -> None:
    stop = getattr(gateway, "stop", None)
    if callable(stop):
        await stop()


async def _cli_lifecycle(
    args: argparse.Namespace, factory: Callable[[], Any], pairs: list[str], stop: _CliStop
) -> None:
    """Build the gateway, record and shut down, all in THIS task (so a built gateway is released).

    The recorder stops the gateway it ran; a gateway built just as a signal landed (the signal
    ran inside this task, so it could not cancel the factory) is stopped here instead.
    """
    stop.building = True
    try:
        gateway = await _build_gateway(factory)
    finally:
        stop.building = False
    if stop.signalled:
        await _shutdown_gateway(gateway)
        return
    stop.recorder = Recorder(
        gateway,
        args.venue,
        pairs,
        args.out_dir,
        gzip_enabled=args.gzip,
        max_bytes=args.max_bytes,
        rotate_interval_s=args.rotate_interval,
        stall_timeout_s=args.stall_timeout,
    )
    await stop.recorder.run()


async def _supervise(task: asyncio.Task[None], stop: _CliStop) -> bool:
    """Wait for ``task``; a signal during the factory cancels it. True if this cancelled it."""
    waiter = asyncio.create_task(stop.event.wait())
    try:
        await asyncio.wait((task, waiter), return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            return False
        cancelled = stop.building  # later phases stop through the recorder, not by cancellation
        if cancelled:
            task.cancel()
        await asyncio.wait((task,))
        return cancelled
    finally:
        await cancel_and_reap(waiter)


def _exit_code(task: asyncio.Task[None], stop: _CliStop, *, cancelled_for_signal: bool) -> int:
    """0 only for a signal-owned stop; any other ending of the CLI task raises."""
    if task.cancelled():
        if cancelled_for_signal:
            logger.info("stopped before recording started")
            return 0
        if stop.recorder is None:
            msg = "gateway factory was cancelled"
            raise FactoryError(msg)
        msg = "recording was cancelled other than by a signal"
        raise RuntimeError(msg)
    task.result()
    if not stop.signalled:
        msg = "recording ended without a stop signal"
        raise RuntimeError(msg)
    return 0


async def _record(args: argparse.Namespace, factory: Callable[[], Any], pairs: list[str]) -> int:
    stop = _CliStop()
    restore_signals = install_stop_signals(asyncio.get_running_loop(), stop)
    try:
        task = asyncio.create_task(_cli_lifecycle(args, factory, pairs, stop))
        try:
            cancelled_for_signal = await _supervise(task, stop)
        except asyncio.CancelledError:
            await cancel_and_reap(task)
            raise
        return _exit_code(task, stop, cancelled_for_signal=cancelled_for_signal)
    finally:
        restore_signals()


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return the process exit code."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command != "record":
        parser.print_help()
        return 0
    logging.basicConfig(level=args.log_level)
    pairs = parse_pairs(args.pairs)
    if not pairs:
        parser.error("--pairs must name at least one trading pair")
    for flag, value in (
        ("--stall-timeout", args.stall_timeout),
        ("--rotate-interval", args.rotate_interval),
    ):
        if not (math.isfinite(value) and 0 <= value <= MAX_INTERVAL_S):
            parser.error(f"{flag} must be >= 0 and <= {MAX_INTERVAL_S:g} seconds (1 day)")
    if args.max_bytes is not None and args.max_bytes <= 0:
        parser.error("--max-bytes must be > 0")
    try:
        factory = resolve_factory(args.gateway_factory)
        return asyncio.run(_record(args, factory, pairs))
    except FactoryError as exc:
        print(f"hb-market-recorder: error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"hb-market-recorder: failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
