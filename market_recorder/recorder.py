"""Recorder: subscribes to an injected gateway and writes L1 quotes and trades to tapes."""

from __future__ import annotations

import asyncio
import enum
import logging
import signal
import time
import uuid
from collections import deque
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from data_type_primitives import TradeType
from data_type_primitives.tape import QuoteRecord, TradeRecord, seconds_to_ns

from market_recorder.book import L1Book
from market_recorder.writer import RotatingTapeWriter, sanitize

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from decimal import Decimal
    from pathlib import Path
    from types import FrameType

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
_PENDING_QUOTES_MAX = 256


_MAX_WAITER_DEPTH = 64  # bound on the chain of awaited Tasks followed by ``_inspect_waiters``
_CANCELLING_RECHECK_S = 0.05  # how often a stop held back by a cancelling child is retried
_MISSING = object()
# plain Futures, which end a waiter chain (CPython has a C and a pure-Python implementation)
_FUTURE_TYPES: tuple[type[asyncio.Future[Any]], ...] = (
    asyncio.Future,
    getattr(asyncio.futures, "_PyFuture", asyncio.Future),
)


async def _wait_absorbing(task: asyncio.Future[Any]) -> asyncio.CancelledError | None:
    """Wait until ``task`` is done; return the caller's CancelledError if it was cancelled.

    A cancellation of the caller is not forwarded to ``task`` (which could absorb it or be
    interrupted mid-cleanup): the first one is kept (with its reason) and the wait goes on.
    """
    caller_cancel: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.wait((task,))
        except asyncio.CancelledError as exc:
            caller_cancel = caller_cancel or exc
    return caller_cancel


async def _cancel_and_wait(task: asyncio.Future[Any]) -> None:
    """Cancel ``task`` and wait until it is done, then raise a caller cancellation, if any."""
    task.cancel()
    caller_cancel = await _wait_absorbing(task)
    if caller_cancel is not None:
        raise caller_cancel


class _Waiters(enum.Enum):
    """How a ``cancel()`` of a Task would land, as seen by ``_inspect_waiters``."""

    CLEAR = "clear"  # at a pending plain Future (or no await): nothing would be lost
    QUEUED = "queued"  # a Future in the chain already completed: its wakeup is queued
    UNKNOWN = "unknown"  # the chain could not be followed to its end


def _inspect_waiters(task: asyncio.Task[Any]) -> _Waiters | asyncio.Future[Any]:
    """Follow the chain of Futures ``task`` awaits (``_fut_waiter``) to see how a cancel lands.

    Cancelling a Task forwards the cancel to the Future it awaits, and on through awaited Tasks.

    - ``QUEUED``: a Future in the chain has already completed. Its wakeup is queued, and a
      cancel now would make asyncio throw CancelledError at that await instead of delivering
      the Future's result or error (the Task's ``_must_cancel``).
    - A Task of the chain that is already cancelling (cancelled independently, maybe still
      cleaning up) is returned: a second cancel would interrupt its cleanup and hide the
      independent cancel, so its outcome must reach ``task`` first.
    - ``UNKNOWN``: a Task without ``_fut_waiter``, an awaited object that is neither a Task
      nor a plain Future, or a chain longer than ``_MAX_WAITER_DEPTH``.
    - ``CLEAR``: the chain ends at a pending plain Future, or ``task`` awaits nothing.

    Both CPython Task implementations (C and pure Python) expose ``_fut_waiter``.
    """
    waiter: Any = getattr(task, "_fut_waiter", _MISSING)
    for _ in range(_MAX_WAITER_DEPTH):
        if waiter is None:
            return _Waiters.CLEAR
        if waiter is _MISSING or not isinstance(waiter, _FUTURE_TYPES):
            return _Waiters.UNKNOWN
        if waiter.done():
            return _Waiters.QUEUED
        nested = getattr(waiter, "_fut_waiter", _MISSING)
        if nested is _MISSING:
            return _Waiters.CLEAR  # a plain Future
        cancelling = getattr(waiter, "cancelling", None)
        if not callable(cancelling):
            return _Waiters.UNKNOWN
        if cancelling() > 0:
            return waiter
        waiter = nested
    return _Waiters.UNKNOWN


def _log_failure(task: asyncio.Future[Any]) -> None:
    """Retrieve the outcome of a finished ``task``, logging an error it ended with."""
    if task.done() and not task.cancelled() and task.exception() is not None:
        logger.error("recorder lifecycle failed as run() was cancelled", exc_info=task.exception())


class _StopRequested(BaseException):  # noqa: N818 - a control-flow signal, like CancelledError
    """Raised inside the lifecycle task when a stop ends acquisition; never leaves it.

    A BaseException so ``except Exception`` blocks cannot swallow it.
    """


def install_stop_signals(
    loop: asyncio.AbstractEventLoop, on_signal: Callable[[], None]
) -> Callable[[], None]:
    """Make SIGTERM/SIGINT call ``on_signal`` on ``loop``; return a callable that undoes it.

    Loops without ``add_signal_handler`` (e.g. Windows Proactor) get a main-thread
    ``signal.signal`` handler that hands the call to the loop thread-safely. Undoing re-installs
    a callback that was registered with ``loop.add_signal_handler`` before (read from the loop's
    private ``_signal_handlers``, when it has one) and otherwise restores the previous disposition
    of each signal (``SIG_IGN``, a Python handler or ``SIG_DFL``).
    """
    on_loop: list[signal.Signals] = []
    previous: dict[signal.Signals, Any] = {}
    prior_callbacks: dict[signal.Signals, tuple[Callable[..., object], tuple[Any, ...]]] = {}
    for sig in (signal.SIGTERM, signal.SIGINT):
        saved = signal.getsignal(sig)
        prior = _loop_signal_callback(loop, sig)
        try:
            loop.add_signal_handler(sig, on_signal)
        except (NotImplementedError, RuntimeError):
            _install_fallback_signal(loop, sig, on_signal, previous)
        else:
            on_loop.append(sig)
            if prior is not None:
                prior_callbacks[sig] = prior
            else:
                previous[sig] = saved

    def restore() -> None:
        for sig in on_loop:
            loop.remove_signal_handler(sig)  # resets the disposition to the default
        for sig, (callback, args) in prior_callbacks.items():
            loop.add_signal_handler(sig, callback, *args)
        for sig, handler in previous.items():
            signal.signal(sig, handler if handler is not None else signal.SIG_DFL)

    return restore


def _loop_signal_callback(
    loop: asyncio.AbstractEventLoop, sig: signal.Signals
) -> tuple[Callable[..., object], tuple[Any, ...]] | None:
    """The callback and args ``loop.add_signal_handler`` registered for ``sig``, if any.

    Reads the private ``_signal_handlers`` of asyncio's Unix loops; None when it is missing.
    """
    handlers = getattr(loop, "_signal_handlers", None)
    handle = handlers.get(sig) if isinstance(handlers, dict) else None
    callback = getattr(handle, "_callback", None)
    if not callable(callback):
        return None
    return callback, tuple(getattr(handle, "_args", None) or ())


def _install_fallback_signal(
    loop: asyncio.AbstractEventLoop,
    sig: signal.Signals,
    on_signal: Callable[[], None],
    previous: dict[signal.Signals, Any],
) -> None:
    def handler(signum: int, frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(on_signal)

    try:
        previous[sig] = signal.signal(sig, handler)
    except (ValueError, OSError):  # not the main thread, or not settable on this platform
        logger.warning("cannot install handler for %s", sig.name)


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
    generation: int  # the book generation (bumped on every reset) the quote was observed in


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


def _validate_session_id(value: str) -> str:
    """Return ``value`` if it is a non-empty string without whitespace or control chars."""
    if (
        not isinstance(value, str)
        or not value
        or any(ch.isspace() or not ch.isprintable() for ch in value)
    ):
        msg = "session_id must be a non-empty string without whitespace or control characters"
        raise ValueError(msg)
    return value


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
        # quotes not yet written, oldest first; one leaves only once written. Retried from the
        # head on every update; a quote refused by a full queue is counted in ``quotes_lost``
        # (fails the run), as is any quote still queued at shutdown.
        self.pending_quotes: deque[_PendingQuote] = deque()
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

    Pass either ``gateway`` or ``gateway_factory`` (with ``gateway=None``). A factory is awaited
    inside ``run()``'s lifecycle task, the same task that starts, records and stops the gateway
    it returns, so task-scoped state it opens unwinds where it was created.
    """

    def __init__(
        self,
        gateway: MarketDataGatewayLike | None,
        venue: str,
        pairs: list[str],
        out_dir: Path,
        *,
        gateway_factory: Callable[[], Awaitable[MarketDataGatewayLike]] | None = None,
        gzip_enabled: bool = True,
        max_bytes: int | None = None,
        rotate_interval_s: float = 3600,
        stall_timeout_s: float = 300,
        stall_check_interval_s: float | None = None,
        max_write_failures: int = 5,
        clock_ns: Callable[[], int] = time.time_ns,
        monotonic_ns: Callable[[], int] = time.monotonic_ns,
        session_id: str | None = None,
    ) -> None:
        if (gateway is None) == (gateway_factory is None):
            msg = "pass exactly one of gateway and gateway_factory"
            raise ValueError(msg)
        self._gateway = gateway
        self._gateway_factory = gateway_factory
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
        self._session_id = _validate_session_id(session_id) if session_id is not None else None
        if self._session_id is None:
            self._session_id = uuid.uuid4().hex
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
                    session_id=self._session_id,
                ),
            )
            for pair in self._pairs
        }
        self.stop_event = asyncio.Event()
        # lifecycle supervision state (see ``_supervise`` and ``_acquire``)
        self._watchdog: asyncio.Task[None] | None = None
        self._stop_cancels = 0  # stop cancels run() sent to the lifecycle, not yet consumed
        self._stop_unverified = False  # a stop cancel was sent without inspecting the waiter
        self._stop_interrupted = False  # the lifecycle consumed a stop cancel (it interrupted)
        self._aborting = False  # run() itself is being cancelled and cancelled the lifecycle
        self._tearing_down = False  # the lifecycle task is releasing what it acquired

    @property
    def session_id(self) -> str:
        """Id stamped into the header of every tape this recorder writes."""
        return cast("str", self._session_id)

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
            self._drain_quotes(pair, state)  # writes may have recovered since the last attempt
            return True
        queue = state.pending_quotes
        generation = state.book.generation
        # a repeat of the newest unwritten quote keeps that quote (and its metadata) queued, but
        # only within one book generation: after a snapshot, gap or empty side an equal top is a
        # new observation
        tail = queue[-1] if queue else None
        if tail is None or tail.top != top or tail.generation != generation:
            new = _PendingQuote(
                top,
                update.recv_ts_ns if update.recv_ts_ns is not None else local_ns,
                update.exch_ts_ns,
                update.venue_seq,
                generation,
            )
            self._quote_record(pair, new, seq=1)  # reject an invalid quote before queueing it
            if len(queue) >= _PENDING_QUOTES_MAX:
                self._drain_quotes(pair, state)  # writes may have recovered: make room first
            if len(queue) >= _PENDING_QUOTES_MAX:
                state.quotes_lost += 1
                self._fail(f"pending quote queue full for {pair} ({len(queue)} unwritten)")
                return True
            queue.append(new)
        self._drain_quotes(pair, state)
        return True

    def _drain_quotes(self, pair: str, state: _PairState) -> None:
        """Write queued quotes in order; stop at the first failure (kept for the next attempt)."""
        while state.pending_quotes:
            if not self._write_quote(pair, state, state.pending_quotes[0]):
                return
            state.pending_quotes.popleft()

    def _quote_record(self, pair: str, quote: _PendingQuote, seq: int) -> QuoteRecord:
        return QuoteRecord(
            venue=self._venue,
            trading_pair=pair,
            recv_ts_ns=quote.recv_ts_ns,
            exch_ts_ns=quote.exch_ts_ns,
            seq=seq,
            venue_seq=quote.venue_seq,
            bid_price=quote.top.bid_price,
            bid_size=quote.top.bid_size,
            ask_price=quote.top.ask_price,
            ask_size=quote.top.ask_size,
        )

    def _write_quote(self, pair: str, state: _PairState, quote: _PendingQuote) -> bool:
        """Write one quote; on failure forget the last emitted top so the book re-emits.

        Only a quote of the book's current generation touches its dedup state: an older queued
        quote says nothing about the book as it is now.
        """
        current = quote.generation == state.book.generation
        record = self._quote_record(pair, quote, state.next_seq("quote"))
        if not self._write(state, record):
            if current:
                state.book.forget_emitted()
            return False
        if current:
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

    async def _watch_stall(self) -> None:
        while True:
            await asyncio.sleep(self._stall_check_s)
            idle = self._mono_ns() - self._last_event_ns
            if idle >= self._stall_ns:
                self._fail(f"no market data for {idle / 1_000_000_000:.0f}s (stall)")
                return

    async def _lifecycle(self) -> None:
        """Obtain and start the gateway, subscribe, record, then release it all, in THIS task.

        Every acquisition (the factory's gateway, its start, each subscription entered into the
        exit stack) goes through ``_acquire`` and is released by this task's own ``finally``
        blocks, so task-affine scopes and ContextVar tokens unwind where they were opened and
        nothing acquired is ever discarded. ``run()`` cancels this task at most once, for a stop
        or for its own cancellation, and never once it is tearing down: a CancelledError out of
        a teardown await is therefore a failed cleanup, never a stop.
        """
        if self.stop_event.is_set():
            return
        if self._gateway_factory is not None:
            self._gateway = None  # adopted from the factory by ``_open_gateway``
        try:
            await self._subscribed_session()
        finally:
            self._tearing_down = True
            await self._stop_gateway()

    async def _subscribed_session(self) -> None:
        """Acquire and record inside an exit stack; a stop ends it cleanly after releasing."""
        body_cancelled = False
        try:
            async with AsyncExitStack() as stack:
                try:
                    await self._acquire_and_record(stack)
                except _StopRequested:
                    pass  # a stop: release what was acquired, then end cleanly
                except asyncio.CancelledError:
                    body_cancelled = True
                    raise
                finally:
                    self._tearing_down = True
                    # before unwinding: a slow unsubscribe/gateway stop must not read as a stall
                    await self._cancel(self._watchdog)
        except asyncio.CancelledError:
            if body_cancelled:
                raise
            logger.error("releasing the subscriptions was cancelled")
            self._fail("subscription release cancelled")

    async def _open_gateway(self) -> MarketDataGatewayLike:
        """The injected gateway, or the factory's, adopted (so it gets stopped) before any stop."""
        if self._gateway_factory is None:
            return cast("MarketDataGatewayLike", self._gateway)  # set by __init__
        return await self._acquire(self._gateway_factory, self._adopt)

    async def _adopt(self, gateway: MarketDataGatewayLike) -> None:
        self._gateway = gateway

    async def _acquire_and_record(self, stack: AsyncExitStack) -> None:
        gateway = await self._open_gateway()
        start = getattr(gateway, "start", None)
        if callable(start):
            await self._acquire(start)
        for pair in self._pairs:
            for subscribe, callback in (
                (gateway.subscribe_orderbook, self.on_orderbook),
                (gateway.subscribe_trades, self.on_trade),
            ):
                # entered at once, even with a stop pending: an eager one is released by ``stack``
                await self._acquire(
                    partial(subscribe, pair, partial(callback, pair)), stack.enter_async_context
                )
        logger.info(
            "recording %s %s (session %s)", self._venue, ",".join(self._pairs), self._session_id
        )
        self._last_event_ns = self._mono_ns()
        if self._stall_ns > 0:
            self._watchdog = asyncio.create_task(self._watch_stall())
        await self._acquire(self.stop_event.wait)

    async def _acquire[T](
        self,
        step: Callable[[], Awaitable[T]],
        register: Callable[[T], Awaitable[object]] | None = None,
    ) -> T:
        """Await one acquisition ``step`` in the lifecycle task and classify how it ended.

        Modelled on ``asyncio.timeout``: ``task.cancelling()`` is sampled before the await and
        the cancel requests that arrived during it are compared with the stop cancels run() sent
        and the lifecycle has not consumed yet (``_stop_cancels``).

        - Returned: a stop cancel the step absorbed is consumed at once (``uncancel()``), so the
          registration that follows is classified on its own: a CancelledError out of it is a
          stop only if a stop cancel arrives during it. The result is passed to ``register``
          (e.g. entered into the exit stack) BEFORE a pending stop is honoured, so it is always
          released. Then a stop raises ``_StopRequested``.
        - Raised an error: it propagates even with a stop pending; our cancel is consumed.
        - Raised CancelledError: it is our stop if at least one and at most ``_stop_cancels``
          cancels arrived (consumed, ``_StopRequested``). During run()'s own cancellation, or for
          any other cancel (an inner Future cancelled independently: none arrived; an extra
          cancel of this task: too many), it propagates and run() reports a failure.
        """
        task = cast("asyncio.Task[None]", asyncio.current_task())
        baseline = task.cancelling()
        try:
            result = await step()
            if task.cancelling() > baseline:  # the step absorbed a cancel: account for it now
                # ours: consumed, so the count is back at ``baseline`` and the stop (its event is
                # set) is honoured after registering; not ours: left counted, so it still fails
                self._consume_stop_cancel(task, baseline)
            if register is not None:
                await register(result)
        except asyncio.CancelledError:
            if self._consume_stop_cancel(task, baseline):
                raise _StopRequested from None
            raise
        except Exception:
            self._consume_stop_cancel(task, baseline)
            raise
        self._honour_stop(task, baseline)
        return result

    def _consume_stop_cancel(self, task: asyncio.Task[None], baseline: int) -> bool:
        """Uncancel ``task`` if exactly our stop cancels arrived since ``baseline``; True if so."""
        arrived = task.cancelling() - baseline
        if self._aborting or not 0 < arrived <= self._stop_cancels:
            return False
        for _ in range(arrived):
            task.uncancel()
        self._stop_cancels -= arrived
        self._stop_interrupted = True
        return True

    def _honour_stop(self, task: asyncio.Task[None], baseline: int) -> None:
        """After a step returned (its result registered): raise if the lifecycle must end."""
        if self._aborting:
            raise asyncio.CancelledError
        if task.cancelling() > baseline:  # a cancel the step or registration absorbed
            if not self._consume_stop_cancel(task, baseline):
                raise asyncio.CancelledError  # not ours: surfaces as a failure
            raise _StopRequested
        if self.stop_event.is_set():
            raise _StopRequested

    async def _stop_gateway(self) -> None:
        """Stop the gateway (also after a failed or interrupted start); a failure fails the run.

        run() never cancels teardown, so a CancelledError out of ``stop()`` is a failed cleanup.
        """
        stop = getattr(self._gateway, "stop", None)
        if not callable(stop):
            return
        try:
            await stop()
        except asyncio.CancelledError:
            logger.error("gateway stop was cancelled")
            self._fail("gateway stop cancelled")
        except Exception:
            logger.exception("gateway stop failed")
            self._fail("gateway stop failed")

    async def _supervise(self) -> None:
        """Run ``_lifecycle`` in its own task until it ends, then classify how it ended.

        A stop becomes ONE cancel of the lifecycle task (counted in ``_stop_cancels``), a caller
        cancellation of run() before that one cancel too (``_aborting``). Neither is sent while
        the lifecycle is tearing down, nor while it is suspended on an already-completed Future
        (``_inspect_waiters``): asyncio would throw CancelledError there instead of delivering
        the Future's result or error, so run() yields until the lifecycle has received it. Nor
        while a Task it awaits is already cancelling: run() waits for that Task's outcome to
        reach the lifecycle (an independent cancel, so a failure) and only then sends the cancel,
        if still needed. Once a cancel was sent or teardown began, run() only waits; a caller
        cancellation arriving then is re-raised (the same CancelledError, so its reason is kept)
        after the lifecycle ended. The lifecycle's outcome is always retrieved.

        Residual ambiguity: a Future still PENDING when the stop cancel is sent although its
        producer already finished, because the completion itself is queued
        (``call_soon_threadsafe`` from an executor thread, ``asyncio.wrap_future``) or passes
        through a forwarding wrapper (``asyncio.shield``, a custom awaitable) that this check
        cannot see into. The gateway's await raises our CancelledError, the step is classified
        as the stop (a clean stop), and the producer's value or error is dropped inside the
        gateway, which must release it on cancellation as for any asyncio cancellation. A chain
        that cannot be inspected to its end (a Task without ``_fut_waiter``, an opaque awaited
        object, more than ``_MAX_WAITER_DEPTH`` nested Tasks): a stop that then interrupts
        startup is reported as a failure (fail safe).
        """
        self._stop_cancels = 0
        self._stop_unverified = self._stop_interrupted = False
        self._aborting = self._tearing_down = False
        lifecycle = asyncio.create_task(self._lifecycle())
        stopper = asyncio.create_task(self.stop_event.wait())
        caller_cancel: asyncio.CancelledError | None = None
        try:
            caller_cancel = await self._join(lifecycle, stopper)
        finally:
            stopper.cancel()
            try:
                late_cancel = await _wait_absorbing(stopper)
                caller_cancel = caller_cancel or late_cancel
            finally:
                self._classify(lifecycle, caller_cancel=caller_cancel)

    async def _join(
        self, lifecycle: asyncio.Task[None], stopper: asyncio.Task[bool]
    ) -> asyncio.CancelledError | None:
        """Wait for the lifecycle, cancelling it once for a stop or an abort.

        Returns the caller's first CancelledError, if run() was cancelled.
        """
        caller_cancel: asyncio.CancelledError | None = None
        try:
            await asyncio.wait((lifecycle, stopper), return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError as exc:
            caller_cancel = exc
        to_send = True  # the stop (or abort) cancel is still to be sent
        while not lifecycle.done():
            hold: Awaitable[object] | None = None  # what to await before trying again
            if to_send and not self._tearing_down:
                hold = self._try_cancel(lifecycle, abort=caller_cancel is not None)
            to_send = hold is not None
            try:
                await (hold if hold is not None else asyncio.wait((lifecycle,)))
            except asyncio.CancelledError as exc:
                caller_cancel = caller_cancel or exc
        return caller_cancel

    def _try_cancel(
        self, lifecycle: asyncio.Task[None], *, abort: bool
    ) -> Awaitable[object] | None:
        """Cancel the lifecycle for an abort or a stop, unless that must wait; None if sent.

        Otherwise return what to await before trying again: one loop iteration when a wakeup is
        queued (the lifecycle runs first), or an already-cancelling Task's outcome.
        """
        found = _inspect_waiters(lifecycle)
        if found is _Waiters.QUEUED:
            return asyncio.sleep(0)
        if not isinstance(found, _Waiters):  # a cancelling Task: let its outcome arrive first
            # rechecked periodically too, in case it uncancels and keeps running
            return asyncio.wait(
                (lifecycle, found),
                timeout=_CANCELLING_RECHECK_S,
                return_when=asyncio.FIRST_COMPLETED,
            )
        if abort:
            self._aborting = True
        else:
            self._stop_cancels += 1
            self._stop_unverified = found is _Waiters.UNKNOWN
        lifecycle.cancel()
        return None

    def _classify(
        self, lifecycle: asyncio.Task[None], *, caller_cancel: asyncio.CancelledError | None
    ) -> None:
        """Turn the ended lifecycle into run()'s outcome, always retrieving it.

        A clean return (a stop included) is success, an error is re-raised, and a CancelledError
        is run()'s own cancellation if the caller cancelled run() (re-raised as caught, with its
        reason), otherwise a failure.
        """
        if not lifecycle.done():  # no cov - supervision interrupted by a non-cancel BaseException
            return
        if caller_cancel is not None:
            _log_failure(lifecycle)
            raise caller_cancel
        if lifecycle.cancelled():
            self._fail("the recorder lifecycle was cancelled other than by a stop request")
            return
        lifecycle.result()
        if self._stop_interrupted and self._stop_unverified:
            self._fail("a stop interrupted startup but its outcome could not be verified")

    async def run(self, *, install_signals: bool = False) -> None:
        """Subscribe and record until stopped (``request_stop``, failure or, opt-in, a signal).

        ``install_signals`` makes SIGTERM/SIGINT request a stop for the duration of the run; it
        is for an application that owns the process (the CLI installs ``install_stop_signals``
        itself so the gateway factory phase is covered too). Library callers leave it off and
        call ``request_stop()``.

        Raises:
            RecorderFailure: after cleanup, if the recorder stopped on write failures or a stall.
        """
        loop = asyncio.get_running_loop()
        restore_signals = install_stop_signals(loop, self.request_stop) if install_signals else None
        try:
            await self._supervise()
        finally:
            try:
                if restore_signals is not None:
                    restore_signals()
            finally:
                self.close_writers()
        if self.failure is not None:
            raise RecorderFailure(self.failure)

    @staticmethod
    async def _cancel(task: asyncio.Task[Any] | None) -> None:
        """Cancel ``task`` and wait for its cleanup, consuming only the task's own CancelledError.

        A cancellation of the caller is not forwarded to ``task`` (which could absorb it): the
        wait goes on until ``task`` is done, then the caller's CancelledError is raised.
        """
        if task is None:
            return
        await _cancel_and_wait(task)
        if not task.cancelled():
            task.result()

    def close_writers(self) -> None:
        """Final-close every writer. Each is closed even if another fails.

        Quotes and trades still pending after the final drain, and any failed file close (even a
        rotation close that a later write outlived), mark the run failed, as do trades evicted
        from a full pending buffer and quotes refused by a full quote queue. Close errors are
        logged, not raised: they surface as ``RecorderFailure`` from ``run()`` through ``failure``.
        """
        for pair, state in self._states.items():
            if state.evicted:
                self._fail(f"{state.evicted} trades evicted for {pair} (pending buffer overflow)")
            if state.quotes_lost:
                self._fail(f"{state.quotes_lost} quotes not written for {pair} (queue overflow)")
            self._drain_quotes(pair, state)  # last chance for quotes that failed earlier
            if state.pending_quotes:
                n = len(state.pending_quotes)
                self._fail(f"{n} quotes not written for {pair} at shutdown")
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
