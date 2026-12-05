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
from market_recorder.recorder import (
    Recorder,
    abandon,
    install_stop_signals,
    wait_unless_stopped,
)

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

    Before the recorder exists a signal sets ``signalled`` (the factory await is raced against
    it; nothing is cancelled); after, it asks the recorder to stop.
    """

    def __init__(self) -> None:
        self.signalled = asyncio.Event()
        self.recorder: Recorder | None = None

    def __call__(self) -> None:
        if self.recorder is not None:
            self.recorder.request_stop()
        else:
            self.signalled.set()


async def _build_gateway_unless_stopped(
    factory: Callable[[], Any], stop: _CliStop
) -> MarketDataGatewayLike | None:
    """Build the gateway in a child task raced against a signal; None if the signal stopped it.

    A factory still running when the signal lands is cancelled and its outcome discarded. One
    that already finished keeps its outcome: a failure (a self-cancellation included) is
    raised, a gateway is dropped because the signal asked to stop. A cancellation of the caller
    propagates.
    """
    child = await wait_unless_stopped(_build_gateway(factory), stop.signalled)
    if not child.done():
        await abandon(child)
        return None
    if child.cancelled():
        msg = "gateway factory was cancelled"
        raise FactoryError(msg)
    gateway = child.result()
    return None if stop.signalled.is_set() else gateway


async def _record(args: argparse.Namespace, factory: Callable[[], Any], pairs: list[str]) -> int:
    stop = _CliStop()
    restore_signals = install_stop_signals(asyncio.get_running_loop(), stop)
    try:
        gateway = await _build_gateway_unless_stopped(factory, stop)
        if gateway is None:
            logger.info("stopped before recording started")
            return 0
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
    finally:
        restore_signals()
    return 0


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
