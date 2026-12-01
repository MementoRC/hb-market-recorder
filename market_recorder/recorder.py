"""Recorder: subscribes to an injected gateway and writes L1 quotes and trades to tapes."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import time
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING

from data_type_primitives import TradeType
from data_type_primitives.tape import QuoteRecord, TradeRecord, seconds_to_ns

from market_recorder.book import L1Book
from market_recorder.writer import RotatingTapeWriter

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from data_type_primitives.tape import TapeRecord

    from market_recorder.gateway import (
        MarketDataGatewayLike,
        OrderBookUpdateLike,
        TradeEventLike,
    )

logger = logging.getLogger(__name__)

_SIDES = {"BUY": TradeType.BUY, "SELL": TradeType.SELL}


class RecorderFailure(Exception):  # noqa: N818 - a failure outcome, not an error class
    """The recorder stopped because it could not keep recording (write failures or a stall)."""


class _PairState:
    """Per-pair recorder state: book, tape stream and per-kind COMMITTED sequence counters."""

    def __init__(self, pair: str, writer: RotatingTapeWriter) -> None:
        self.book = L1Book(pair)
        self.writer = writer
        self._seq = {"quote": 0, "trade": 0}

    def next_seq(self, kind: str) -> int:
        """Seq for the next record of ``kind`` (not consumed until ``commit``)."""
        return self._seq[kind] + 1

    def commit(self, kind: str, seq: int) -> None:
        self._seq[kind] = seq


class Recorder:
    """Records top-of-book quotes and trades for ``pairs`` of ``venue`` from ``gateway``.

    ``max_write_failures`` consecutive write errors, or ``stall_timeout_s`` seconds without any
    update or trade (0 disables), stop the recorder; ``run()`` then raises ``RecorderFailure``
    after cleanup.
    """

    def __init__(
        self,
        gateway: MarketDataGatewayLike,
        venue: str,
        pairs: list[str],
        out_dir: Path,
        *,
        gzip_enabled: bool = True,
        max_bytes: int | None = None,
        rotate_interval_s: float = 3600,
        stall_timeout_s: float = 300,
        stall_check_interval_s: float | None = None,
        max_write_failures: int = 5,
        clock_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        self._gateway = gateway
        self._venue = venue
        self._pairs = list(dict.fromkeys(pairs))
        self._clock_ns = clock_ns
        self._max_write_failures = max_write_failures
        self._stall_ns = int(stall_timeout_s * 1_000_000_000)
        self._stall_check_s = (
            stall_check_interval_s
            if stall_check_interval_s is not None
            else min(max(stall_timeout_s / 4, 0.05), 5.0)
        )
        self._failures = 0
        self._last_event_ns = clock_ns()
        self.failure: str | None = None
        self._states = {
            pair: _PairState(
                pair,
                RotatingTapeWriter(
                    out_dir,
                    venue,
                    pair,
                    gzip_enabled=gzip_enabled,
                    max_bytes=max_bytes,
                    rotate_interval_s=rotate_interval_s,
                    clock_ns=clock_ns,
                ),
            )
            for pair in self._pairs
        }
        self.stop_event = asyncio.Event()

    @property
    def written_paths(self) -> dict[str, list[Path]]:
        """Tape files created so far, per pair."""
        return {pair: list(state.writer.paths) for pair, state in self._states.items()}

    def request_stop(self) -> None:
        """Ask ``run()`` to shut down."""
        self.stop_event.set()

    def _fail(self, reason: str) -> None:
        if self.failure is None:
            self.failure = reason
            logger.error("stopping: %s", reason)
        self.request_stop()

    def _write(self, state: _PairState, record: TapeRecord) -> bool:
        """Write one record; True if it landed. Counts consecutive failures."""
        try:
            written = state.writer.write(record)
        except Exception:
            self._failures += 1
            logger.exception(
                "tape write failed for %s %s (%d consecutive)",
                self._venue,
                record.trading_pair,
                self._failures,
            )
            if self._failures >= self._max_write_failures:
                self._fail(f"{self._failures} consecutive tape write failures")
            return False
        if written:
            self._failures = 0
        return written

    def on_orderbook(self, pair: str, update: OrderBookUpdateLike) -> None:
        """Handle one order book update for ``pair`` (never raises)."""
        local_ns = self._clock_ns()
        self._last_event_ns = local_ns
        try:
            state = self._states[pair]
            top = state.book.candidate(update)
            if top is None:
                return
            record = QuoteRecord(
                venue=self._venue,
                trading_pair=pair,
                recv_ts_ns=update.recv_ts_ns if update.recv_ts_ns is not None else local_ns,
                exch_ts_ns=update.exch_ts_ns,
                seq=state.next_seq("quote"),
                venue_seq=update.venue_seq,
                bid_price=top.bid_price,
                bid_size=top.bid_size,
                ask_price=top.ask_price,
                ask_size=top.ask_size,
            )
            if self._write(state, record):
                state.book.mark_emitted(top)
                state.commit("quote", record.seq)
        except Exception:
            logger.exception("order book callback failed for %s %s", self._venue, pair)

    def on_trade(self, pair: str, event: TradeEventLike) -> None:
        """Handle one trade for ``pair`` (never raises).

        ``exch_ts_ns`` is taken as given; when absent it is derived from the legacy ``timestamp``
        (float seconds) via ``seconds_to_ns`` (None when that timestamp is not positive).
        """
        local_ns = self._clock_ns()
        self._last_event_ns = local_ns
        try:
            side = _SIDES.get(event.side.name)
            if side is None:
                logger.warning(
                    "skipping trade %s with side %r", event.exchange_trade_id, event.side
                )
                return
            state = self._states[pair]
            exch = event.exch_ts_ns
            if exch is None and event.timestamp > 0:
                exch = seconds_to_ns(event.timestamp)
            record = TradeRecord(
                venue=self._venue,
                trading_pair=pair,
                recv_ts_ns=event.recv_ts_ns if event.recv_ts_ns is not None else local_ns,
                exch_ts_ns=exch,
                seq=state.next_seq("trade"),
                price=event.price,
                size=event.amount,
                side=side,
                trade_id=event.exchange_trade_id,
            )
            if self._write(state, record):
                state.commit("trade", record.seq)
        except Exception:
            logger.exception("trade callback failed for %s %s", self._venue, pair)

    def _install_signals(self, loop: asyncio.AbstractEventLoop) -> list[signal.Signals]:
        installed: list[signal.Signals] = []
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.request_stop)
            except (NotImplementedError, RuntimeError):  # pragma: no cover - non-unix loops
                logger.warning("cannot install handler for %s", sig.name)
            else:
                installed.append(sig)
        return installed

    async def _watch_stall(self) -> None:
        while True:
            await asyncio.sleep(self._stall_check_s)
            idle = self._clock_ns() - self._last_event_ns
            if idle >= self._stall_ns:
                self._fail(f"no market data for {idle / 1_000_000_000:.0f}s (stall)")
                return

    async def run(self) -> None:
        """Subscribe and record until stopped (SIGTERM/SIGINT, ``request_stop`` or failure).

        Raises:
            RecorderFailure: after cleanup, if the recorder stopped on write failures or a stall.
        """
        loop = asyncio.get_running_loop()
        signals = self._install_signals(loop)
        watchdog: asyncio.Task[None] | None = None
        try:
            async with AsyncExitStack() as stack:
                await self._start_gateway(stack)
                for pair in self._pairs:
                    book_cm = await self._gateway.subscribe_orderbook(
                        pair, partial(self.on_orderbook, pair)
                    )
                    await stack.enter_async_context(book_cm)
                    trade_cm = await self._gateway.subscribe_trades(
                        pair, partial(self.on_trade, pair)
                    )
                    await stack.enter_async_context(trade_cm)
                logger.info("recording %s %s", self._venue, ",".join(self._pairs))
                self._last_event_ns = self._clock_ns()
                if self._stall_ns > 0:
                    watchdog = asyncio.create_task(self._watch_stall())
                await self.stop_event.wait()
        finally:
            if watchdog is not None:
                watchdog.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await watchdog
            for sig in signals:
                loop.remove_signal_handler(sig)
            self.close_writers()
        if self.failure is not None:
            raise RecorderFailure(self.failure)

    def close_writers(self) -> None:
        """Final-close every writer. Each is closed even if another fails.

        Raises:
            Exception: the first close error, after all writers were closed.
        """
        first: Exception | None = None
        for pair, state in self._states.items():
            try:
                state.writer.close()
            except Exception as exc:
                logger.exception("closing tape for %s %s failed", self._venue, pair)
                first = first or exc
        if first is not None:
            raise first

    async def _start_gateway(self, stack: AsyncExitStack) -> None:
        start = getattr(self._gateway, "start", None)
        if callable(start):
            await start()
        stop = getattr(self._gateway, "stop", None)
        if callable(stop):
            stack.push_async_callback(stop)
