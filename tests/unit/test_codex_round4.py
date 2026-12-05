from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
import textwrap
from typing import TYPE_CHECKING, Any

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader, TapeWriter

from market_recorder import recorder as recorder_mod
from market_recorder import writer as writer_mod
from market_recorder.cli import main
from market_recorder.recorder import Recorder, RecorderFailure
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, LifecycleGateway, Update, ns_of

if TYPE_CHECKING:
    from pathlib import Path
    from types import FrameType

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def top(bid: str, ask: str, recv_ts_ns: int | None = None, *, gap: bool = False) -> Update:
    return Update(
        bids=[(D(bid), D("1"))],
        asks=[(D(ask), D("1"))],
        is_snapshot=True,
        gap_before=gap,
        recv_ts_ns=recv_ts_ns,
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


# A. an independent cancellation that ties with a stop is not a clean stop (round 6: only a
# cancellation sent by run() for the stop is one; this one reached the lifecycle task first)


class IndependentlyCancelledTrades(FakeGateway):
    fut: asyncio.Future[None] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.fut = asyncio.get_running_loop().create_future()
        await self.fut
        return await super().subscribe_trades(trading_pair, callback)


async def test_independent_cancel_racing_stop_fails_run(tmp_path: Path) -> None:
    gw = IndependentlyCancelledTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    rec.request_stop()
    gw.fut.cancel()  # an unrelated cancellation lands in the same loop iteration
    with pytest.raises(RecorderFailure, match="cancelled other than by a stop"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# B. a stop requested by a subscribe call stops further subscriptions; the context it returned
# is still entered and exited (round 6: entering is the only way to release an eager one)


@pytest.mark.parametrize("kind", ["book", "trades"])
async def test_stop_inside_subscribe_skips_later_subscriptions(tmp_path: Path, kind: str) -> None:
    class StopInsideSubscribe(FakeGateway):
        async def subscribe_orderbook(self, trading_pair: str, callback: Any) -> Any:
            cm = await super().subscribe_orderbook(trading_pair, callback)
            if kind == "book":
                rec.request_stop()
            return cm

        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            cm = await super().subscribe_trades(trading_pair, callback)
            if kind == "trades":
                rec.request_stop()
            return cm

    gw = StopInsideSubscribe()
    rec = make(tmp_path, gw)
    await asyncio.wait_for(rec.run(), 5)
    book = ["sub:book:BTC-USD", "unsub:book:BTC-USD"]
    trades = [
        "sub:book:BTC-USD",
        "sub:trades:BTC-USD",
        "unsub:trades:BTC-USD",
        "unsub:book:BTC-USD",
    ]
    assert gw.events == (book if kind == "book" else trades)


# C. junctions are rejected like symlinks (Windows only)


@pytest.mark.skipif(sys.platform != "win32", reason="NTFS junctions are Windows-only")
@pytest.mark.parametrize("link", ["venue", "pair"])
def test_junctioned_output_component_is_rejected(tmp_path: Path, link: str) -> None:
    winapi = pytest.importorskip("_winapi")
    create_junction = getattr(winapi, "CreateJunction", None)
    if create_junction is None:
        pytest.skip("_winapi.CreateJunction is unavailable")
    root = tmp_path / "root"
    outside = tmp_path / "outside"
    outside.mkdir()
    root.mkdir()
    if link == "venue":
        create_junction(str(outside), str(root / "kraken"))
    else:
        (root / "kraken").mkdir()
        create_junction(str(outside), str(root / "kraken" / PAIR))
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    with pytest.raises(OSError):  # noqa: PT011 - any refusal is fine, landing outside is not
        w.write(quote_record())
    assert list(outside.iterdir()) == []


# D. a pair directory renamed during tape creation is not reported under its old pathname


def test_renamed_pair_dir_fails_instead_of_reporting_stale_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not getattr(writer_mod, "PINNED_OPEN", True):
        pytest.skip("fd-pinned tape creation is not available on this platform")
    root = tmp_path / "root"
    pair_dir = root / "kraken" / PAIR
    pair_dir.mkdir(parents=True)
    moved = tmp_path / "moved"

    class RenamingTapeWriter(TapeWriter):
        def __enter__(self) -> Any:
            pair_dir.rename(moved)
            pair_dir.mkdir()  # a fresh, unrelated directory now holds the published name
            return super().__enter__()

    monkeypatch.setattr(writer_mod, "TapeWriter", RenamingTapeWriter)
    w = RotatingTapeWriter(root, "kraken", PAIR, clock_ns=Clock(T0))
    with pytest.raises(OSError, match="no longer names"):
        w.write(quote_record())
    w.close()
    assert w.paths == []
    assert list(pair_dir.iterdir()) == []
    assert len(list(moved.iterdir())) == 1


# E. a full quote queue is drained before a new quote is declared lost


def test_full_quote_queue_retries_before_overflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(recorder_mod, "_PENDING_QUOTES_MAX", 2)
    rec = make(tmp_path, FakeGateway(), max_write_failures=100)
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("99", "101"))
        rec.on_orderbook(PAIR, top("98", "102"))
    rec.on_orderbook(PAIR, top("97", "103"))  # writes recovered: the queue drains first
    rec.close_writers()
    assert [(r.bid_price, r.seq) for r in quotes(rec)] == [
        (D("99"), 1),
        (D("98"), 2),
        (D("97"), 3),
    ]
    assert rec.failure is None


# F. same-top dedup does not cross a book generation (gap)


def test_post_gap_quote_is_not_deduped_against_pre_gap_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=10))
        rec.on_orderbook(PAIR, top("99", "101", recv_ts_ns=20, gap=True))
    rec.close_writers()
    assert [(r.bid_price, r.recv_ts_ns, r.seq) for r in quotes(rec)] == [
        (D("99"), 10, 1),
        (D("99"), 20, 2),
    ]
    assert rec.failure is None


# G. a caller cancellation absorbed by gateway setup still cancels run()


async def test_caller_cancel_absorbed_by_setup_propagates(tmp_path: Path) -> None:
    class AbsorbingTrades(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            return await super().subscribe_trades(trading_pair, callback)

    gw = AbsorbingTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert task.cancelled()
    # round 6: the late result is entered and released by the lifecycle task, nothing after it
    assert gw.events == [
        "sub:book:BTC-USD",
        "sub:trades:BTC-USD",
        "unsub:trades:BTC-USD",
        "unsub:book:BTC-USD",
    ]


# H. a failing gateway stop after a stop-cancelled start fails the run


async def test_failed_stop_after_cancelled_start_fails_run(tmp_path: Path) -> None:
    class HangingStartFailingStop(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            await asyncio.Event().wait()

        async def stop(self) -> None:
            self.events.append("stop")
            raise RuntimeError("stop failed")

    gw = HangingStartFailingStop()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    with pytest.raises(RecorderFailure, match="gateway stop"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop"]


# I. the POSIX signal path restores the previous dispositions


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
async def test_signal_restore_keeps_previous_dispositions(tmp_path: Path) -> None:
    def host_handler(signum: int, frame: FrameType | None) -> None:
        pass

    saved = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, host_handler)
    try:
        rec = make(tmp_path, FakeGateway())
        task = asyncio.create_task(rec.run(install_signals=True))
        await settle()
        rec.request_stop()
        await asyncio.wait_for(task, 5)
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_IGN
        assert signal.getsignal(signal.SIGINT) is host_handler
    finally:
        for sig, handler in saved.items():
            signal.signal(sig, handler)


# J. Ctrl-C while an awaitable gateway factory runs stops the CLI cleanly

FACTORY_SRC = textwrap.dedent(
    """
    import asyncio
    import os
    import signal


    async def make_interrupted():
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.Event().wait()
    """
)


@pytest.mark.skipif(sys.platform == "win32", reason="the factory sends itself SIGINT")
def test_ctrl_c_during_async_gateway_factory_exits_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    name = "round4_interrupted_factory_mod"
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / f"{name}.py").write_text(FACTORY_SRC)
    monkeypatch.syspath_prepend(str(src_dir))
    before = signal.getsignal(signal.SIGINT)
    out = tmp_path / "tapes"
    try:
        rc = main(
            ["record", "--gateway-factory", f"{name}:make_interrupted", "--out-dir", str(out)]
        )
    except KeyboardInterrupt:
        pytest.fail("Ctrl-C during the gateway factory escaped as KeyboardInterrupt")
    finally:
        sys.modules.pop(name, None)
    assert rc == 0
    assert signal.getsignal(signal.SIGINT) is before
    assert not out.exists()
