from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader, TapeWriter

from market_recorder import recorder as recorder_mod
from market_recorder import writer as writer_mod
from market_recorder.recorder import Recorder, RecorderFailure
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import (
    Clock,
    D,
    FakeGateway,
    LifecycleGateway,
    Update,
    ns_of,
    symlink_or_skip,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)
SUB_VAR: ContextVar[str] = ContextVar("SUB_VAR", default="")


def top(bid: str, ask: str, recv_ts_ns: int | None = None) -> Update:
    return Update(
        bids=[(D(bid), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True, recv_ts_ns=recv_ts_ns
    )


def make(tmp_path: Path, gateway: FakeGateway, **kwargs: Any) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), **kwargs)


def quotes(rec: Recorder) -> list[Any]:
    return [r for p in rec.written_paths[PAIR] for r in TapeReader(p)]


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


# 1. the tape is created relative to pinned directory fds, not a re-walked path


def test_dir_swap_after_validation_cannot_redirect_tape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not getattr(writer_mod, "PINNED_OPEN", True):
        pytest.skip("fd-pinned tape creation is not available on this platform")
    outside = tmp_path / "outside"
    outside.mkdir()
    symlink_or_skip(tmp_path / "probe", outside)
    root = tmp_path / "root"
    pair_dir = root / "kraken" / PAIR
    pair_dir.mkdir(parents=True)
    moved = tmp_path / "moved"

    class SwappingTapeWriter(TapeWriter):
        def __enter__(self) -> Any:
            # an attacker swaps the validated pair directory for a symlink before the open
            pair_dir.rename(moved)
            os.symlink(outside, pair_dir, target_is_directory=True)
            return super().__enter__()

    monkeypatch.setattr(writer_mod, "TapeWriter", SwappingTapeWriter)
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    # the tape lands in the moved (pinned) directory, which the published path no longer names:
    # the write fails instead of reporting a pathname that does not identify the tape
    with pytest.raises(OSError, match="no longer names"):
        w.write(
            QuoteRecord(
                venue="kraken",
                trading_pair=PAIR,
                recv_ts_ns=T0,
                seq=1,
                bid_price=D("1"),
                bid_size=D("1"),
                ask_price=D("2"),
                ask_size=D("1"),
            )
        )
    w.close()
    assert w.paths == []
    assert list(outside.iterdir()) == []
    assert len(list(moved.iterdir())) == 1


# 2. ordered, bounded queue of unwritten quotes


def test_two_failed_quotes_are_both_retried_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    rec.on_orderbook(PAIR, top("99", "101"))
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("98", "102"))
        rec.on_orderbook(PAIR, top("97", "103"))
    rec.on_orderbook(PAIR, top("96", "104"))
    rec.close_writers()
    assert [(r.bid_price, r.seq) for r in quotes(rec)] == [
        (D("99"), 1),
        (D("98"), 2),
        (D("97"), 3),
        (D("96"), 4),
    ]
    assert rec.failure is None


def test_same_top_update_keeps_original_quote_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=10))
        # deltas that leave the top unchanged (a fresh snapshot would be a new observation)
        rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("1"))], recv_ts_ns=20))
    rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("1"))], recv_ts_ns=30))  # retries the original
    rec.close_writers()
    assert [(r.bid_price, r.recv_ts_ns) for r in quotes(rec)] == [(D("99"), 10)]
    assert rec.failure is None


def test_quote_queue_overflow_fails_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recorder_mod, "_PENDING_QUOTES_MAX", 2)
    rec = make(tmp_path, FakeGateway(), max_write_failures=100)
    monkeypatch.setattr(TapeWriter, "write", boom)
    for bid in ("99", "98", "97"):
        rec.on_orderbook(PAIR, top(bid, "101"))
    assert rec.failure is not None
    assert "queue full" in rec.failure


# 3. subscription contexts are entered and exited in the run() task


class TaskAffineGateway(LifecycleGateway):
    @asynccontextmanager
    async def _sub(self, name: str) -> AsyncIterator[None]:
        entered = asyncio.current_task()
        token = SUB_VAR.set(name)
        self.events.append(f"sub:{name}")
        try:
            yield
        finally:
            self.events.append(f"same-task:{asyncio.current_task() is entered}")
            SUB_VAR.reset(token)  # raises ValueError in a different Context


async def test_subscriptions_enter_and_exit_in_the_same_task(tmp_path: Path) -> None:
    gw = TaskAffineGateway()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert [e for e in gw.events if e.startswith("same-task")] == ["same-task:True"] * 2


# 4. a subscription's own CancelledError is not a clean stop


class SelfCancellingTrades(FakeGateway):
    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        raise asyncio.CancelledError


async def test_spontaneous_cancel_in_setup_fails_run(tmp_path: Path) -> None:
    gw = SelfCancellingTrades()
    rec = make(tmp_path, gw)
    with pytest.raises(RecorderFailure, match="cancelled"):
        await asyncio.wait_for(rec.run(), 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


async def test_external_cancel_during_setup_propagates(tmp_path: Path) -> None:
    class HangingTrades(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            await asyncio.Event().wait()

    gw = HangingTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# 5. a stop requested before or during setup prevents further acquisition


async def test_stop_before_run_skips_gateway_start(tmp_path: Path) -> None:
    gw = LifecycleGateway()
    rec = make(tmp_path, gw)
    rec.request_stop()
    await asyncio.wait_for(rec.run(), 5)
    assert gw.events == []


async def test_stop_during_start_skips_subscriptions(tmp_path: Path) -> None:
    class StopOnStart(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            rec.request_stop()

    gw = StopOnStart()
    rec = make(tmp_path, gw)
    await asyncio.wait_for(rec.run(), 5)
    assert gw.events == ["start", "stop"]


# 6. cancelling run() while it waits for a child that absorbs cancellation still propagates


async def test_cancel_propagates_when_child_absorbs_cancellation(tmp_path: Path) -> None:
    class AbsorbingWatchdog(Recorder):
        async def _watch_stall(self) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(0.05)  # slow cleanup that swallows a forwarded cancel

    gw = FakeGateway()
    rec = AbsorbingWatchdog(gw, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), stall_timeout_s=60)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert task.cancelled()


# 7. signal.signal fallback for loops without add_signal_handler


async def test_signal_fallback_without_loop_signal_support(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = asyncio.get_running_loop()

    def unsupported(*args: object) -> None:
        raise NotImplementedError

    monkeypatch.setattr(loop, "add_signal_handler", unsupported)
    sigs = (signal.SIGINT, signal.SIGTERM)
    before = {s: signal.getsignal(s) for s in sigs}
    rec = make(tmp_path, FakeGateway())
    task = asyncio.create_task(rec.run(install_signals=True))
    await settle()
    try:
        handler = signal.getsignal(signal.SIGINT)
        assert callable(handler)
        assert handler is not before[signal.SIGINT]
        handler(signal.SIGINT, None)  # what Ctrl-C runs in the main thread
        await asyncio.wait_for(task, 5)
    finally:
        if not task.done():
            rec.request_stop()
            await task
    assert rec.stop_event.is_set()
    assert {s: signal.getsignal(s) for s in sigs} == before
