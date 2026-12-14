import asyncio
import logging
from dataclasses import replace
from pathlib import Path

import pytest
from data_type_primitives.tape import QuoteRecord, TapeReader, TapeWriter

from market_recorder.book import L1Book
from market_recorder.cli import parse_pairs
from market_recorder.recorder import Recorder, RecorderFailure
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, Update, ns_of

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def rec_of(seq: int) -> QuoteRecord:
    return QuoteRecord(
        venue="kraken",
        trading_pair=PAIR,
        recv_ts_ns=T0,
        seq=seq,
        bid_price=D("1"),
        bid_size=D("1"),
        ask_price=D("2"),
        ask_size=D("1"),
    )


def snap(ask: str = "101") -> Update:
    return Update(bids=[(D("99"), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


def make_writer(tmp_path: Path, clock: Clock, **kw: object) -> RotatingTapeWriter:
    return RotatingTapeWriter(tmp_path, "kraken", PAIR, clock_ns=clock, monotonic_ns=clock, **kw)  # type: ignore[arg-type]


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


async def wait_subscribed(gw: FakeGateway, count: int) -> None:
    for _ in range(1000):
        if sum(e.startswith("sub:") for e in gw.events) >= count:
            return
        await asyncio.sleep(0.001)
    raise AssertionError("not subscribed")


def test_writer_failure_closes_file_and_next_write_opens_fresh_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    w = make_writer(tmp_path, Clock(T0))
    assert w.write(rec_of(1))
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        with pytest.raises(OSError, match="disk full"):
            w.write(rec_of(2))
    assert w.write(rec_of(2))
    w.close()
    assert len(w.paths) == 2
    assert [r.seq for r in TapeReader(w.paths[1])] == [2]


def test_close_error_during_failure_is_logged_and_original_error_raised(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    w = make_writer(tmp_path, Clock(T0))
    w.write(rec_of(1))
    orig_close = TapeWriter.close

    def bad_close(self: TapeWriter) -> None:
        orig_close(self)
        raise RuntimeError("close broke")

    monkeypatch.setattr(TapeWriter, "write", boom)
    monkeypatch.setattr(TapeWriter, "close", bad_close)
    with caplog.at_level(logging.ERROR), pytest.raises(OSError, match="disk full"):
        w.write(rec_of(2))
    assert "closing failed tape" in caplog.text


def test_write_after_final_close_is_dropped(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    w = make_writer(tmp_path, Clock(T0))
    w.write(rec_of(1))
    w.close()
    with caplog.at_level(logging.DEBUG):
        assert w.write(rec_of(2)) is False
    assert len(w.paths) == 1
    assert "dropping record" in caplog.text
    w.close()  # idempotent


def test_rotate_interval(tmp_path: Path) -> None:
    clock = Clock(T0)
    w = make_writer(tmp_path, clock, rotate_interval_s=60)
    w.write(rec_of(1))
    clock.advance_s(59)
    w.write(rec_of(2))
    assert len(w.paths) == 1
    clock.advance_s(1)
    w.write(rec_of(3))
    assert len(w.paths) == 2
    w.close()


def test_rotate_interval_zero_disables(tmp_path: Path) -> None:
    clock = Clock(T0)
    w = make_writer(tmp_path, clock, rotate_interval_s=0)
    w.write(rec_of(1))
    clock.advance_s(5000)
    w.write(rec_of(2))
    assert len(w.paths) == 1
    w.close()


def test_book_reset_and_emptied_side_forget_last_emitted() -> None:
    book = L1Book()
    assert book.apply(snap()) is not None
    assert book.apply(Update(bids=[(D("99"), D("1"))])) is None  # unchanged
    # a reset forgets the last emitted top: the first quote after it is always emitted
    assert book.apply(snap()) is not None
    book2 = L1Book()
    book2.apply(snap())
    again = Update(
        bids=[(D("99"), D("1"))], asks=[(D("101"), D("1"))], gap_before=True, is_snapshot=True
    )
    assert book2.apply(again) is not None
    book3 = L1Book()
    book3.apply(snap())
    assert book3.apply(Update(asks=[(D("101"), D("0"))])) is None
    assert book3.apply(Update(asks=[(D("101"), D("1"))])) is not None


def test_book_candidate_repeats_until_marked_emitted() -> None:
    book = L1Book()
    top = book.candidate(snap())
    assert top is not None
    assert book.candidate(Update()) == top
    book.mark_emitted(top)
    assert book.candidate(Update()) is None


def test_parse_pairs_dedupes_in_order() -> None:
    assert parse_pairs("BTC-USD, ETH-USD,BTC-USD,,ETH-USD") == ["BTC-USD", "ETH-USD"]


async def test_recorder_subscribes_once_per_distinct_pair(tmp_path: Path) -> None:
    gw = FakeGateway()
    rec = Recorder(gw, "kraken", [PAIR, PAIR, "ETH-USD", PAIR], tmp_path)
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 4)
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    subs = [e for e in gw.events if e.startswith("sub:")]
    assert sorted(subs) == sorted(
        ["sub:book:BTC-USD", "sub:trades:BTC-USD", "sub:book:ETH-USD", "sub:trades:ETH-USD"]
    )
    assert list(rec.written_paths) == [PAIR, "ETH-USD"]


def test_failed_write_does_not_consume_seq_or_suppress_next_quote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(PAIR, snap())
    # same top via a delta (a fresh snapshot would be a new observation): the queued first
    # quote is emitted because it never landed
    rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("1"))]))
    rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("1"))]))  # now suppressed
    rec.close_writers()
    records = [r for p in rec.written_paths[PAIR] for r in TapeReader(p)]
    assert [r.seq for r in records] == [1]


async def test_consecutive_write_failures_stop_run_with_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = FakeGateway()
    rec = Recorder(gw, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), max_write_failures=2)
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 2)
    monkeypatch.setattr(TapeWriter, "write", boom)
    gw.book_cbs[PAIR](snap("101"))
    assert not rec.stop_event.is_set()
    gw.book_cbs[PAIR](snap("102"))
    with pytest.raises(RecorderFailure, match="2 consecutive"):
        await asyncio.wait_for(task, 5)
    assert gw.events[-2:] == ["unsub:trades:BTC-USD", "unsub:book:BTC-USD"]


async def test_success_resets_failure_counter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(
        FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), max_write_failures=2
    )
    for ask in ("101", "102", "103"):
        with monkeypatch.context() as m:
            m.setattr(TapeWriter, "write", boom)
            rec.on_orderbook(PAIR, snap(ask))
        rec.on_orderbook(PAIR, snap(ask))  # succeeds, resets
    assert rec.failure is None
    assert not rec.stop_event.is_set()
    rec.close_writers()


def test_close_writers_closes_all_then_records_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    rec = Recorder(FakeGateway(), "kraken", ["BTC-USD", "ETH-USD"], tmp_path, clock_ns=Clock(T0))
    rec.on_orderbook("BTC-USD", snap())
    rec.on_orderbook("ETH-USD", replace(snap(), trading_pair="ETH-USD"))
    orig_close = TapeWriter.close
    calls: list[int] = []

    def bad_close(self: TapeWriter) -> None:
        orig_close(self)
        calls.append(1)
        raise RuntimeError(f"close {len(calls)}")

    monkeypatch.setattr(TapeWriter, "close", bad_close)
    with caplog.at_level(logging.ERROR):
        rec.close_writers()  # does not propagate the raw close exception
    assert len(calls) == 2
    assert rec.failure is not None
    assert "tape close failed" in rec.failure
    assert any(r.exc_info for r in caplog.records)


async def test_stall_stops_run_with_failure(tmp_path: Path) -> None:
    gw = FakeGateway()
    clock = Clock(T0)
    rec = Recorder(
        gw,
        "kraken",
        [PAIR],
        tmp_path,
        clock_ns=clock,
        monotonic_ns=clock,
        stall_timeout_s=10,
        stall_check_interval_s=0.01,
    )
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 2)
    clock.advance_s(5)
    gw.book_cbs[PAIR](snap())  # activity resets the timer
    clock.advance_s(9)
    await asyncio.sleep(0.05)
    assert not rec.stop_event.is_set()
    clock.advance_s(2)
    with pytest.raises(RecorderFailure, match="stall"):
        await asyncio.wait_for(task, 5)


class RejectingGateway(FakeGateway):
    async def subscribe_orderbook(self, trading_pair: str, callback: object) -> object:
        if trading_pair == "ETH-USD":
            raise ConnectionError("subscription rejected")
        return await super().subscribe_orderbook(trading_pair, callback)  # type: ignore[arg-type]


async def test_subscribe_failure_unwinds_and_closes_writers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = RejectingGateway()
    rec = Recorder(gw, "kraken", [PAIR, "ETH-USD"], tmp_path, clock_ns=Clock(T0))
    closed: list[int] = []
    orig_close = RotatingTapeWriter.close

    def spy_close(self: RotatingTapeWriter) -> None:
        closed.append(1)
        orig_close(self)

    monkeypatch.setattr(RotatingTapeWriter, "close", spy_close)
    with pytest.raises(ConnectionError, match="rejected"):
        await rec.run()
    assert gw.events == [
        "sub:book:BTC-USD",
        "sub:trades:BTC-USD",
        "unsub:trades:BTC-USD",
        "unsub:book:BTC-USD",
    ]
    assert len(closed) == 2


def test_cli_subscribe_failure_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from market_recorder import cli

    monkeypatch.setattr(cli, "resolve_factory", lambda _spec: RejectingGateway)
    pairs = "BTC-USD,ETH-USD"
    rc = cli.main(
        ["record", "--gateway-factory", "x:y", "--pairs", pairs, "--out-dir", str(tmp_path)]
    )
    assert rc == 1
    assert "rejected" in capsys.readouterr().err


async def test_stall_disabled(tmp_path: Path) -> None:
    gw = FakeGateway()
    clock = Clock(T0)
    rec = Recorder(gw, "kraken", [PAIR], tmp_path, clock_ns=clock, stall_timeout_s=0)
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 2)
    clock.advance_s(100000)
    await asyncio.sleep(0.05)
    assert not rec.stop_event.is_set()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
