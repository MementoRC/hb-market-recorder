import asyncio
import os
import signal
import sys
from pathlib import Path
from typing import Any

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader, TapeWriter

from market_recorder import writer as writer_mod
from market_recorder.recorder import Recorder, RecorderFailure
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, LifecycleGateway, Update, ns_of

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def top(bid: str, ask: str) -> Update:
    return Update(bids=[(D(bid), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


def make(tmp_path: Path, gateway: FakeGateway, **kwargs: Any) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), **kwargs)


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


class HangingStart(LifecycleGateway):
    async def start(self) -> None:
        self.events.append("start")
        await asyncio.Event().wait()


class HangingTrades(FakeGateway):
    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        await asyncio.Event().wait()


async def test_stop_during_hung_gateway_start_returns(tmp_path: Path) -> None:
    gw = HangingStart()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop"]


async def test_stop_during_hung_subscription_unwinds_acquired(tmp_path: Path) -> None:
    gw = HangingTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


async def test_cancelling_run_during_watchdog_cancel_propagates(tmp_path: Path) -> None:
    class SlowWatchdog(Recorder):
        async def _watch_stall(self) -> None:
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0.05)  # slow cleanup: run() is cancelled meanwhile

    gw = FakeGateway()
    rec = SlowWatchdog(gw, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), stall_timeout_s=60)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert task.cancelled()


def test_transient_quote_failure_is_retried_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    rec.on_orderbook(PAIR, top("99", "101"))  # Q1 lands

    def boom(self: TapeWriter, record: object) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("98", "102"))  # Q2 fails
    rec.on_orderbook(PAIR, top("99", "101"))  # back to Q1: Q2 must not be lost
    rec.close_writers()
    records = [r for p in rec.written_paths[PAIR] for r in TapeReader(p)]
    assert [(r.bid_price, r.seq) for r in records] == [(D("99"), 1), (D("98"), 2), (D("99"), 3)]
    assert rec.failure is None


async def test_quote_still_unwritten_at_shutdown_fails_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = FakeGateway()
    rec = make(tmp_path, gw)

    def boom(self: TapeWriter, record: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(TapeWriter, "write", boom)
    task = asyncio.create_task(rec.run())
    await settle()
    gw.book_cbs[PAIR](top("99", "101"))
    rec.request_stop()
    with pytest.raises(RecorderFailure, match="quotes not written"):
        await asyncio.wait_for(task, 5)


def symlink_or_skip(link: Path, target: Path) -> None:
    """Create a directory symlink, skipping the test where the host cannot (e.g. no privilege)."""
    try:
        os.symlink(target, link, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"symlinks unavailable: {exc}")


@pytest.mark.parametrize("pinned", [True, False])
@pytest.mark.parametrize("link", ["venue", "pair"])
def test_symlinked_output_component_is_rejected(
    tmp_path: Path, link: str, pinned: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    if pinned and not getattr(writer_mod, "PINNED_OPEN", True):
        pytest.skip("fd-pinned tape creation is not available on this platform")
    monkeypatch.setattr(writer_mod, "PINNED_OPEN", pinned, raising=False)
    root = tmp_path / "root"
    outside = tmp_path / "outside"
    outside.mkdir()
    root.mkdir()
    if link == "venue":
        symlink_or_skip(root / "kraken", outside)
    else:
        (root / "kraken").mkdir()
        symlink_or_skip(root / "kraken" / PAIR, outside)
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    record = QuoteRecord(
        venue="kraken",
        trading_pair=PAIR,
        recv_ts_ns=T0,
        seq=1,
        bid_price=D("1"),
        bid_size=D("1"),
        ask_price=D("2"),
        ask_size=D("1"),
    )
    with pytest.raises(OSError, match="symlink"):
        w.write(record)
    assert list(outside.iterdir()) == []


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
async def test_run_leaves_host_signal_handlers_alone_by_default(tmp_path: Path) -> None:
    loop = asyncio.get_running_loop()
    called: list[str] = []
    loop.add_signal_handler(signal.SIGTERM, called.append, "host")
    gw = FakeGateway()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    try:
        assert loop.remove_signal_handler(signal.SIGTERM)  # the host's handler is still there
        loop.add_signal_handler(signal.SIGTERM, called.append, "host")
        rec.request_stop()
        await asyncio.wait_for(task, 5)
        assert loop.remove_signal_handler(signal.SIGTERM)  # and survives run() returning
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


async def test_failed_run_still_raises_after_stop_race(tmp_path: Path) -> None:
    rec = make(tmp_path, FakeGateway())
    rec._fail("boom")  # noqa: SLF001
    with pytest.raises(RecorderFailure, match="boom"):
        await asyncio.wait_for(rec.run(), 5)
