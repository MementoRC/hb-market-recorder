"""Recorder: subscribes to an injected gateway and writes L1 quotes and trades to tapes."""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from collections import deque
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING, Any, NamedTuple

from data_type_primitives import TradeType
from data_type_primitives.tape import QuoteRecord, TradeRecord, seconds_to_ns

from market_recorder.book import L1Book
from market_recorder.writer import RotatingTapeWriter, sanitize

if TYPE_CHECKING:
    from collections.abc import Callable
    from decimal import Decimal
    from pathlib import Path

    from data_type_primitives.tape import TapeRecord

    from market_recorder.book import TopOfBook
    from market_recorder.gateway import (
        MarketDataGatewayLike,
        OrderBookUpdateLike,
        TradeEventLike,
    )

logger = logging.getLogger(__name__)

_SIDES = {"BUY": TradeType.BUY, "SELL": TradeType.SELL}
_TRADE_DEDUPE_WINDOW = 4096
_PENDING_TRADES_MAX = 256


class _PendingTrade(NamedTuple):
    """A trade accepted but not yet durably written, snapshotted at acceptance.

    Holds plain values, not the gateway event, so a later mutation of the event cannot change it.
    """

    trade_id: str
    recv_ts_ns: int
    exch_ts_ns: int | None
    venue_seq: int | None
    price: Decimal
    size: Decimal
    side: TradeType


class _PendingQuote(NamedTuple):
    """A top-of-book quote whose write failed, snapshotted so it can be retried in order."""

    top: TopOfBook
    recv_ts_ns: int
    exch_ts_ns: int | None
    venue_seq: int | None


def _reject_colliding_pairs(pairs: list[str]) -> None:
    """Raise ValueError if two distinct pairs would share one tape directory.

    Compared case-insensitively: ``sanitize`` keeps case, but the output directory may live on a
    case-insensitive filesystem where ``btc-usd`` and ``BTC-USD`` are the same directory.
    """
    owner: dict[str, str] = {}
    for pair in pairs:
        key = sanitize(pair).casefold()
        if owner.setdefault(key, pair) != pair:
            msg = (
                f"trading pairs {owner[key]!r} and {pair!r} map to the same tape directory {key!r}"
            )
            raise ValueError(msg)


class RecorderFailure(Exception):  # noqa: N818 - a failure outcome, not an error class
    """The recorder stopped because it could not keep recording (write failures or a stall)."""


class _PairState:
    """Per-pair recorder state: book, tape stream and per-kind COMMITTED sequence counters."""

    def __init__(self, pair: str, writer: RotatingTapeWriter) -> None:
        self.book = L1Book(pair)
        self.writer = writer
        self.failures = 0
        self.evicted = 0  # trades dropped from a full pending buffer (data loss, fails the run)
        self.seen_trades: set[str] = set()
        # trades whose write failed, retried in order before the next trade write; the oldest is
        # dropped (and logged) once ``_PENDING_TRADES_MAX`` are waiting
        self.pending: deque[_PendingTrade] = deque(maxlen=_PENDING_TRADES_MAX)
        # the quote whose write failed, written before the next different quote; a quote that
        # could not be retried before being superseded is counted in ``quotes_lost`` (fails the run)
        self.pending_quote: _PendingQuote | None = None
        self.quotes_lost = 0
        self._seen_order: deque[str] = deque()
        # dtp's reader requires seq == previous + 1 per (venue, pair, kind) stream
        self._seq = {"quote": 0, "trade": 0}

    def next_seq(self, kind: str) -> int:
        """Seq for the next record of ``kind`` (not consumed until ``commit``)."""
        return self._seq[kind] + 1

    def commit(self, kind: str, seq: int) -> None:
        self._seq[kind] = seq

    def remember_trade(self, trade_id: str) -> bool:
        """Remember ``trade_id``; False if it was already seen (bounded memory)."""
        if trade_id in self.seen_trades:
            return False
        self.seen_trades.add(trade_id)
        self._seen_order.append(trade_id)
        if len(self._seen_order) > _TRADE_DEDUPE_WINDOW:
            self.seen_trades.discard(self._seen_order.popleft())
        return True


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
        monotonic_ns: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        self._gateway = gateway
        self._venue = venue
        self._pairs = list(dict.fromkeys(pairs))
        _reject_colliding_pairs(self._pairs)
        self._clock_ns = clock_ns
        self._mono_ns = monotonic_ns
        self._max_write_failures = max_write_failures
        self._stall_ns = int(stall_timeout_s * 1_000_000_000)
        self._stall_check_s = (
            stall_check_interval_s
            if stall_check_interval_s is not None
            else min(max(stall_timeout_s / 4, 0.05), 5.0)
        )
        self._last_event_ns = monotonic_ns()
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
                    monotonic_ns=monotonic_ns,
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
        """Write one record; True if it landed. Counts consecutive failures PER PAIR."""
        try:
            written = state.writer.write(record)
        except Exception:
            state.failures += 1
            logger.exception(
                "tape write failed for %s %s (%d consecutive)",
                self._venue,
                record.trading_pair,
                state.failures,
            )
            if state.failures >= self._max_write_failures:
                self._fail(
                    f"{state.failures} consecutive tape write failures for {record.trading_pair}"
                )
            return False
        if written:
            state.failures = 0
        return written

    def on_orderbook(self, pair: str, update: OrderBookUpdateLike) -> None:
        """Handle one order book update for ``pair`` (never raises).

        The stall watchdog is only fed by updates that were processed without error.
        """
        local_ns = self._clock_ns()
        try:
            if self._handle_orderbook(pair, update, local_ns):
                self._last_event_ns = self._mono_ns()
        except Exception:
            logger.exception("order book callback failed for %s %s", self._venue, pair)

    def _handle_orderbook(self, pair: str, update: OrderBookUpdateLike, local_ns: int) -> bool:
        """Process one update; False if it was rejected (so it must not feed the watchdog)."""
        if self._foreign_pair(pair, update):
            return False
        state = self._states[pair]
        top = state.book.candidate(update)
        if top is None:
            return True
        new = _PendingQuote(
            top,
            update.recv_ts_ns if update.recv_ts_ns is not None else local_ns,
            update.exch_ts_ns,
            update.venue_seq,
        )
        old, state.pending_quote = state.pending_quote, None
        # an earlier quote that never landed is written first, unless this one supersedes it
        if old is not None and old.top != top and not self._write_quote(pair, state, old):
            state.quotes_lost += 1
            state.pending_quote = new
            return True
        if not self._write_quote(pair, state, new):
            state.pending_quote = new
        return True

    def _write_quote(self, pair: str, state: _PairState, quote: _PendingQuote) -> bool:
        """Write one quote; on failure forget the last emitted top so the book re-emits."""
        record = QuoteRecord(
            venue=self._venue,
            trading_pair=pair,
            recv_ts_ns=quote.recv_ts_ns,
            exch_ts_ns=quote.exch_ts_ns,
            seq=state.next_seq("quote"),
            venue_seq=quote.venue_seq,
            bid_price=quote.top.bid_price,
            bid_size=quote.top.bid_size,
            ask_price=quote.top.ask_price,
            ask_size=quote.top.ask_size,
        )
        if not self._write(state, record):
            state.book.forget_emitted()
            return False
        state.book.mark_emitted(quote.top)
        state.commit("quote", record.seq)
        return True

    def on_trade(self, pair: str, event: TradeEventLike) -> None:
        """Handle one trade for ``pair`` (never raises).

        ``exch_ts_ns`` is taken as given; when absent it is derived from the legacy ``timestamp``
        (float seconds) via ``seconds_to_ns`` (None when that timestamp is not positive).
        A trade id seen recently for the pair is a redelivery and is skipped.
        """
        local_ns = self._clock_ns()
        try:
            if self._handle_trade(pair, event, local_ns):
                self._last_event_ns = self._mono_ns()
        except Exception:
            logger.exception("trade callback failed for %s %s", self._venue, pair)

    def _handle_trade(self, pair: str, event: TradeEventLike, local_ns: int) -> bool:
        """Process one trade; False if it was rejected (so it must not feed the watchdog)."""
        side = _SIDES.get(event.side.name)
        if side is None:
            logger.warning("skipping trade %s with side %r", event.exchange_trade_id, event.side)
            return False
        if self._foreign_pair(pair, event):
            return False
        state = self._states[pair]
        trade_id = event.exchange_trade_id
        if trade_id and (
            trade_id in state.seen_trades or any(p.trade_id == trade_id for p in state.pending)
        ):
            logger.debug("skipping redelivered trade %s %s %r", self._venue, pair, trade_id)
            return True
        exch = event.exch_ts_ns
        if exch is None and event.timestamp > 0:
            exch = seconds_to_ns(event.timestamp)
        # snapshot every field now: the gateway may reuse or mutate the event after this returns
        pending = _PendingTrade(
            trade_id=trade_id,
            recv_ts_ns=event.recv_ts_ns if event.recv_ts_ns is not None else local_ns,
            exch_ts_ns=exch,
            venue_seq=getattr(event, "venue_seq", None),
            price=event.price,
            size=event.amount,
            side=side,
        )
        # Intentional: trades are written synchronously from the callback (there is no background
        # task), so each new trade also retries earlier failed writes, in order, before itself.
        if len(state.pending) == state.pending.maxlen:
            state.evicted += 1
            logger.error("pending trade buffer full for %s %s: dropping oldest", self._venue, pair)
        state.pending.append(pending)
        self._drain_pending(pair, state)
        return True

    def _drain_pending(self, pair: str, state: _PairState) -> None:
        """Write pending trades in order; stop at the first failure (kept for the next attempt).

        A trade that cannot even be turned into a record is dropped (logged), not retried: it
        would otherwise block every later write and the final drain at shutdown.
        """
        while state.pending:
            item = state.pending[0]
            try:
                record = TradeRecord(
                    venue=self._venue,
                    trading_pair=pair,
                    recv_ts_ns=item.recv_ts_ns,
                    exch_ts_ns=item.exch_ts_ns,
                    seq=state.next_seq("trade"),
                    venue_seq=item.venue_seq,
                    price=item.price,
                    size=item.size,
                    side=item.side,
                    trade_id=item.trade_id,
                )
            except Exception:
                logger.exception("dropping malformed pending trade %r for %s", item.trade_id, pair)
                state.pending.popleft()
                continue
            if not self._write(state, record):
                return
            state.pending.popleft()
            state.commit("trade", record.seq)
            if item.trade_id:
                state.remember_trade(item.trade_id)

    def _foreign_pair(self, pair: str, event: object) -> bool:
        """True (and warn) if the event names a different pair than the one it was bound to."""
        claimed = getattr(event, "trading_pair", None)
        if claimed and claimed != pair:
            logger.warning(
                "skipping event for %r delivered to the %s %s callback", claimed, self._venue, pair
            )
            return True
        return False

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
            idle = self._mono_ns() - self._last_event_ns
            if idle >= self._stall_ns:
                self._fail(f"no market data for {idle / 1_000_000_000:.0f}s (stall)")
                return

    async def _setup(self, stack: AsyncExitStack) -> None:
        await self._start_gateway(stack)
        for pair in self._pairs:
            book_cm = await self._gateway.subscribe_orderbook(
                pair, partial(self.on_orderbook, pair)
            )
            await stack.enter_async_context(book_cm)
            trade_cm = await self._gateway.subscribe_trades(pair, partial(self.on_trade, pair))
            await stack.enter_async_context(trade_cm)

    async def _setup_unless_stopped(self, stack: AsyncExitStack) -> bool:
        """Run setup, abandoning it if a stop is requested first; True if setup completed.

        An abandoned setup is cancelled and awaited, so whatever it already pushed on ``stack`` is
        unwound by the caller.
        """
        setup = asyncio.create_task(self._setup(stack))
        stopper = asyncio.create_task(self.stop_event.wait())
        try:
            await asyncio.wait({setup, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopper.cancel()
            if not setup.done():
                await self._cancel(setup)
        if setup.cancelled():
            return False
        setup.result()
        return True

    async def run(self, *, install_signals: bool = False) -> None:
        """Subscribe and record until stopped (``request_stop``, failure or, opt-in, a signal).

        ``install_signals`` makes SIGTERM/SIGINT request a stop for the duration of the run; it
        is for the CLI, which owns the process. Library callers leave it off and call
        ``request_stop()``.

        Raises:
            RecorderFailure: after cleanup, if the recorder stopped on write failures or a stall.
        """
        loop = asyncio.get_running_loop()
        signals = self._install_signals(loop) if install_signals else []
        watchdog: asyncio.Task[None] | None = None
        try:
            async with AsyncExitStack() as stack:
                if await self._setup_unless_stopped(stack):
                    logger.info("recording %s %s", self._venue, ",".join(self._pairs))
                    self._last_event_ns = self._mono_ns()
                    if self._stall_ns > 0:
                        watchdog = asyncio.create_task(self._watch_stall())
                    await self.stop_event.wait()
                    # before teardown: a slow unsubscribe/gateway stop must not read as a stall
                    await self._cancel(watchdog)
        finally:
            try:
                await self._cancel(watchdog)
            finally:
                for sig in signals:
                    loop.remove_signal_handler(sig)
                self.close_writers()
        if self.failure is not None:
            raise RecorderFailure(self.failure)

    @staticmethod
    async def _cancel(task: asyncio.Task[Any] | None) -> None:
        """Cancel ``task`` and wait for it, consuming only the task's own CancelledError.

        If the caller itself is being cancelled, that cancellation propagates.
        """
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise

    def close_writers(self) -> None:
        """Final-close every writer. Each is closed even if another fails.

        Trades still pending after the final drain, and any failed file close (even a rotation
        close that a later write outlived), mark the run failed, as do trades evicted from a full
        pending buffer. Close errors are logged, not raised: they surface as ``RecorderFailure``
        from ``run()`` through ``failure``.
        """
        for pair, state in self._states.items():
            if state.evicted:
                self._fail(f"{state.evicted} trades evicted for {pair} (pending buffer overflow)")
            if state.quotes_lost or state.pending_quote is not None:
                lost = state.quotes_lost + (state.pending_quote is not None)
                self._fail(f"{lost} quotes not written for {pair}")
            if state.pending:
                self._drain_pending(pair, state)  # last chance for trades that failed earlier
            if state.pending:
                logger.error(
                    "%d trades for %s %s were never written", len(state.pending), self._venue, pair
                )
                self._fail(f"{len(state.pending)} trades not written for {pair} at shutdown")
            try:
                state.writer.close()
            except Exception:
                logger.exception("closing tape for %s %s failed", self._venue, pair)
                self._fail(f"tape close failed for {pair}")
            if state.writer.close_failures:
                self._fail(f"{state.writer.close_failures} tape close failures for {pair}")

    async def _start_gateway(self, stack: AsyncExitStack) -> None:
        start = getattr(self._gateway, "start", None)
        stop = getattr(self._gateway, "stop", None)
        if callable(start):
            try:
                await start()
            except BaseException:
                # start() may have acquired resources before failing: release them best-effort.
                if callable(stop):
                    try:
                        await stop()
                    except Exception:
                        logger.exception("gateway stop after failed start also failed")
                raise
        if callable(stop):
            stack.push_async_callback(stop)
