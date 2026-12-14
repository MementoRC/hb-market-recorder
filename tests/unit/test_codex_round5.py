from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
from typing import TYPE_CHECKING, Any

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader, TapeWriter

from market_recorder import cli as cli_mod
from market_recorder import writer as writer_mod
from market_recorder.cli import FactoryError
from market_recorder.recorder import Recorder
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, LifecycleGateway, Update, ns_of

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def top(bid: str, ask: str, recv_ts_ns: int | None = None) -> Update:
    return Update(
        bids=[(D(bid), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True, recv_ts_ns=recv_ts_ns
    )


def make(tmp_path: Path, gateway: FakeGateway, **kwargs: Any) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), **kwargs)


def quotes(rec: Recorder) -> list[Any]:
    return [r for p in rec.written_paths[PAIR] for r in TapeReader(p)]


def quote_record() -> QuoteRecord:
    return QuoteRecord(
        venue="kraken",
        trading_pair=PAIR,
        recv_ts_ns=T0,
        seq=1,
        bid_price=D("1"),
        bid_size=D("1"),
        ask_price=D("2"),
        ask_size=D("1"),
    )


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


# 4. a gateway re-raising a bare CancelledError while a stop interrupts it: still a clean stop


async def test_bare_cancelled_error_from_gateway_during_stop_is_clean_stop(
    tmp_path: Path,
) -> None:
    class BareCancelTrades(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise asyncio.CancelledError() from None  # the stop's message is lost
            return await super().subscribe_trades(trading_pair, callback)

    gw = BareCancelTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)  # no RecorderFailure
    assert rec.failure is None
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# N4. a gateway that uncancel()s cannot erase a caller cancellation of run()


async def test_gateway_uncancel_cannot_swallow_caller_cancellation(tmp_path: Path) -> None:
    class UncancellingTrades(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                current = asyncio.current_task()
                assert current is not None
                current.uncancel()
            return await super().subscribe_trades(trading_pair, callback)

    gw = UncancellingTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert task.cancelled()
    # round 6: the subscription it returned is entered and released, nothing after it
    assert gw.events == [
        "sub:book:BTC-USD",
        "sub:trades:BTC-USD",
        "unsub:trades:BTC-USD",
        "unsub:book:BTC-USD",
    ]


# recorder.py:611. a stop during failed-start cleanup neither interrupts it nor hides the error


async def test_stop_during_failed_start_cleanup_keeps_start_error(tmp_path: Path) -> None:
    release = asyncio.Event()

    class FailingStartSlowStop(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            raise RuntimeError("start boom")

        async def stop(self) -> None:
            self.events.append("stop")
            await release.wait()
            self.events.append("stopped")

    gw = FailingStartSlowStop()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.events == ["start", "stop"]
    rec.request_stop()
    await settle()
    release.set()
    with pytest.raises(RuntimeError, match="start boom"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop", "stopped"]


# N1 / writer.py:183. the tape is identified by its open descriptor, not a second lookup


def test_entry_replaced_after_open_is_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not getattr(writer_mod, "PINNED_OPEN", True):
        pytest.skip("fd-pinned tape creation is not available on this platform")
    root = tmp_path / "root"
    pair_dir = root / "kraken" / PAIR
    pair_dir.mkdir(parents=True)

    class ReplacingTapeWriter(TapeWriter):
        def __enter__(self) -> Any:
            entered = super().__enter__()
            # the published name now points at a different file than the one being written
            decoy = pair_dir / "decoy"
            decoy.write_text("not the tape\n")
            os.replace(decoy, pair_dir / self._path.name)
            return entered

    monkeypatch.setattr(writer_mod, "TapeWriter", ReplacingTapeWriter)
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    with pytest.raises(OSError, match="no longer names"):
        w.write(quote_record())
    w.close()
    assert w.paths == []


# N6. restoring signal handling re-installs a prior loop.add_signal_handler callback


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
async def test_restore_reinstalls_prior_loop_signal_handler(tmp_path: Path) -> None:
    loop = asyncio.get_running_loop()
    saved = signal.getsignal(signal.SIGTERM)
    called: list[str] = []
    loop.add_signal_handler(signal.SIGTERM, called.append, "host")
    try:
        rec = make(tmp_path, FakeGateway())
        task = asyncio.create_task(rec.run(install_signals=True))
        await settle()
        rec.request_stop()
        await asyncio.wait_for(task, 5)
        os.kill(os.getpid(), signal.SIGTERM)
        for _ in range(100):
            if called:
                break
            await asyncio.sleep(0.01)
        assert called == ["host"]
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, saved)


# recorder.py:292. every reset that needs a fresh quote starts a new dedup generation


def test_equal_top_after_empty_side_is_a_new_quote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=10))
        rec.on_orderbook(PAIR, Update(asks=[(D("101"), D("0"))], recv_ts_ns=15))  # ask side empty
        rec.on_orderbook(PAIR, Update(asks=[(D("101"), D("1"))], recv_ts_ns=20))
    rec.close_writers()
    assert [(r.bid_price, r.recv_ts_ns, r.seq) for r in quotes(rec)] == [
        (D("99"), 10, 1),
        (D("99"), 20, 2),
    ]
    assert rec.failure is None


def test_equal_top_after_plain_snapshot_is_a_new_quote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=10))
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=20))  # fresh snapshot, no gap
    rec.close_writers()
    assert [(r.bid_price, r.recv_ts_ns, r.seq) for r in quotes(rec)] == [
        (D("99"), 10, 1),
        (D("99"), 20, 2),
    ]
    assert rec.failure is None


# cli.py:141. only a signal-owned stop exits 0; caller cancellation and factory failures survive


def _cli_args(tmp_path: Path) -> argparse.Namespace:
    return argparse.Namespace(
        venue="kraken",
        out_dir=tmp_path / "tapes",
        gzip=False,
        max_bytes=None,
        rotate_interval=0,
        stall_timeout=0,
    )


def _capture_signal_callback(monkeypatch: pytest.MonkeyPatch) -> list[Callable[[], None]]:
    captured: list[Callable[[], None]] = []

    def fake_install(loop: object, on_signal: Callable[[], None]) -> Callable[[], None]:
        captured.append(on_signal)
        return lambda: None

    monkeypatch.setattr(cli_mod, "install_stop_signals", fake_install)
    return captured


async def test_cli_caller_cancel_racing_signal_propagates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)

    async def factory() -> Any:
        await asyncio.Event().wait()

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    await settle()
    captured[0]()  # SIGTERM ...
    task.cancel()  # ... racing a cancellation by the caller
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert task.cancelled()


async def test_cli_factory_failure_racing_signal_is_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)
    fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

    async def factory() -> Any:
        return await fut

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    await settle()
    fut.set_exception(RuntimeError("factory boom"))  # the factory fails on its own ...
    captured[0]()  # ... while a signal lands
    with pytest.raises(FactoryError, match="factory boom"):
        await asyncio.wait_for(task, 5)


# writer.py:120. a junction inside the output root is refused (Windows only)


@pytest.mark.skipif(sys.platform != "win32", reason="NTFS junctions are Windows-only")
def test_junction_inside_root_is_rejected(tmp_path: Path) -> None:
    winapi = pytest.importorskip("_winapi")
    create_junction = getattr(winapi, "CreateJunction", None)
    if create_junction is None:
        pytest.skip("_winapi.CreateJunction is unavailable")
    root = tmp_path / "root"
    other = root / "kraken" / "ETH-USD"
    other.mkdir(parents=True)
    create_junction(str(other), str(root / "kraken" / PAIR))  # stays inside the root
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    with pytest.raises(OSError, match="junction"):
        w.write(quote_record())
    assert list(other.iterdir()) == []
