import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

import pytest
from data_type_primitives import TradeType
from data_type_primitives.tape import QuoteRecord, TapeReader, TradeRecord

from market_recorder.recorder import Recorder
from market_recorder.writer import RECORDER_ID, sanitize
from tests.unit.fakes import (
    Clock,
    D,
    FakeGateway,
    LifecycleGateway,
    Side,
    Trade,
    Update,
    ns_of,
)

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 23, 59, 50)


def make(
    tmp_path: Path,
    clock: Clock | None = None,
    *,
    gateway: FakeGateway | None = None,
    pairs: list[str] | None = None,
    **kwargs: object,
) -> Recorder:
    return Recorder(
        gateway or FakeGateway(),
        "kraken",
        pairs or [PAIR],
        tmp_path,
        clock_ns=clock or Clock(T0),
        **kwargs,  # type: ignore[arg-type]
    )


def read_all(rec: Recorder, pair: str = PAIR) -> list[object]:
    out: list[object] = []
    rec.close_writers()
    for path in rec.written_paths[pair]:
        out.extend(TapeReader(path))
    return out


def quote(bid: str, ask: str, **kw: object) -> Update:
    """A snapshot update with a single level per side."""
    return Update(bids=[(D(bid), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True, **kw)  # type: ignore[arg-type]


def test_quote_emission_and_no_change_suppression(tmp_path: Path) -> None:
    rec = make(tmp_path)
    rec.on_orderbook(PAIR, quote("99", "101", exch_ts_ns=5, venue_seq=None))
    rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("1"))]))  # unchanged
    rec.on_orderbook(PAIR, quote("99", "102"))
    records = read_all(rec)
    assert [type(r) for r in records] == [QuoteRecord, QuoteRecord]
    first, second = records
    assert isinstance(first, QuoteRecord)
    assert (first.venue, first.trading_pair, first.exch_ts_ns) == ("kraken", PAIR, 5)
    assert first.recv_ts_ns == T0
    assert isinstance(second, QuoteRecord)
    assert second.ask_price == D("102")


def test_recv_ts_uses_update_value_else_clock(tmp_path: Path) -> None:
    rec = make(tmp_path)
    rec.on_orderbook(PAIR, quote("99", "101", recv_ts_ns=42, venue_seq=7))
    rec.on_orderbook(PAIR, quote("98", "101"))
    a, b = read_all(rec)
    assert isinstance(a, QuoteRecord)
    assert isinstance(b, QuoteRecord)
    assert (a.recv_ts_ns, a.venue_seq) == (42, 7)
    assert b.recv_ts_ns == T0


def test_delete_and_snapshot_reset_flow(tmp_path: Path) -> None:
    rec = make(tmp_path)
    rec.on_orderbook(
        PAIR, Update(bids=[(D("99"), D("1")), (D("98"), D("2"))], asks=[(D("101"), D("1"))])
    )
    rec.on_orderbook(PAIR, Update(bids=[(D("99"), D("0"))]))
    rec.on_orderbook(
        PAIR, Update(bids=[(D("50"), D("1"))], asks=[(D("60"), D("1"))], is_snapshot=True)
    )
    rec.on_orderbook(
        PAIR, Update(bids=[(D("40"), D("1"))], asks=[(D("45"), D("1"))], gap_before=True)
    )  # gap on a bare delta: no partial-book quote
    rec.on_orderbook(PAIR, Update(bids=[(D("41"), D("1"))]))  # dropped while awaiting snapshot
    rec.on_orderbook(
        PAIR, Update(bids=[(D("30"), D("1"))], asks=[(D("35"), D("1"))], is_snapshot=True)
    )
    prices = [(r.bid_price, r.ask_price) for r in read_all(rec) if isinstance(r, QuoteRecord)]
    assert prices == [
        (D("99"), D("101")),
        (D("98"), D("101")),
        (D("50"), D("60")),
        (D("30"), D("35")),
    ]


def test_trade_mapping_and_skip(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    rec = make(tmp_path)
    with caplog.at_level(logging.WARNING):
        rec.on_trade(PAIR, Trade(exchange_trade_id="a", side=Side.BUY, amount=D("2")))
        rec.on_trade(PAIR, Trade(exchange_trade_id="b", side=Side.OTHER))
        rec.on_trade(PAIR, Trade(exchange_trade_id="c", side=Side.SELL, price=D("101.5")))
    records = read_all(rec)
    assert all(isinstance(r, TradeRecord) for r in records)
    a, c = records
    assert isinstance(a, TradeRecord)
    assert isinstance(c, TradeRecord)
    assert (a.trade_id, a.side, a.size, a.price) == ("a", TradeType.BUY, D("2"), D("100"))
    assert (c.trade_id, c.side, c.price) == ("c", TradeType.SELL, D("101.5"))
    assert (a.seq, c.seq) == (1, 2)
    assert "skipping trade b" in caplog.text


def test_trade_exch_ts_fallback(tmp_path: Path) -> None:
    rec = make(tmp_path)
    rec.on_trade(PAIR, Trade(exchange_trade_id="a", exch_ts_ns=9, timestamp=1700000000.5))
    rec.on_trade(PAIR, Trade(exchange_trade_id="b", timestamp=1700000000.5, recv_ts_ns=3))
    rec.on_trade(PAIR, Trade(exchange_trade_id="c", timestamp=0.0))
    a, b, c = read_all(rec)
    assert isinstance(a, TradeRecord)
    assert isinstance(b, TradeRecord)
    assert isinstance(c, TradeRecord)
    assert a.exch_ts_ns == 9
    assert b.exch_ts_ns == 1_700_000_000_500_000_000
    assert b.recv_ts_ns == 3
    assert c.exch_ts_ns is None
    assert c.recv_ts_ns == T0


def test_rotation_by_day(tmp_path: Path) -> None:
    clock = Clock(T0)
    rec = make(tmp_path, clock)
    rec.on_orderbook(PAIR, quote("99", "101"))
    clock.advance_s(20)  # crosses UTC midnight
    rec.on_orderbook(PAIR, quote("98", "101"))
    paths = rec.written_paths[PAIR]
    assert [p.name for p in paths] == ["20240101T235950Z-0.jsonl.gz", "20240102T000010Z-1.jsonl.gz"]
    assert paths[0].parent == tmp_path / "kraken" / PAIR
    seqs = [r.seq for r in read_all(rec) if isinstance(r, QuoteRecord)]
    assert seqs == [1, 2]


def test_rotation_by_size_unique_names_and_monotonic_seq(tmp_path: Path) -> None:
    rec = make(tmp_path, gzip_enabled=False, max_bytes=1)
    for ask in ("101", "102", "103"):
        rec.on_orderbook(PAIR, quote("99", ask))
    paths = rec.written_paths[PAIR]
    assert len(paths) == 3
    assert len({p.name for p in paths}) == 3
    assert all(p.name.endswith(".jsonl") for p in paths)
    assert [r.seq for r in read_all(rec) if isinstance(r, QuoteRecord)] == [1, 2, 3]


def test_no_rotation_below_max_bytes(tmp_path: Path) -> None:
    rec = make(tmp_path, max_bytes=10_000_000)
    rec.on_orderbook(PAIR, quote("99", "101"))
    rec.on_orderbook(PAIR, quote("99", "102"))
    assert len(rec.written_paths[PAIR]) == 1


def test_existing_file_is_never_reused(tmp_path: Path) -> None:
    clock = Clock(T0)
    taken = tmp_path / "kraken" / PAIR / "20240101T235950Z-0.jsonl.gz"
    taken.parent.mkdir(parents=True)
    taken.write_bytes(b"precious")
    rec = make(tmp_path, clock)
    rec.on_orderbook(PAIR, quote("99", "101"))
    assert taken.read_bytes() == b"precious"
    assert rec.written_paths[PAIR][0].name == "20240101T235950Z-1.jsonl.gz"


def test_gzip_and_plain_files_with_header(tmp_path: Path) -> None:
    gz = make(tmp_path / "gz")
    plain = make(tmp_path / "plain", gzip_enabled=False)
    for rec in (gz, plain):
        rec.on_orderbook(PAIR, quote("99", "101"))
        rec.close_writers()
    gz_path = gz.written_paths[PAIR][0]
    plain_path = plain.written_paths[PAIR][0]
    assert gz_path.suffixes == [".jsonl", ".gz"]
    assert plain_path.suffix == ".jsonl"
    assert gz_path.read_bytes()[:2] == b"\x1f\x8b"
    assert plain_path.read_text().startswith('{"kind":"header"')
    header = TapeReader(gz_path).header
    assert (header.venue, header.trading_pair) == ("kraken", PAIR)
    assert header.recorder == RECORDER_ID
    assert header.created_ts_ns == T0


def test_sanitize() -> None:
    assert sanitize("BTC/USD") == "BTC-USD"
    assert sanitize("..") == "_"
    assert sanitize("") == "_"


def test_callback_exceptions_are_logged_not_raised(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class Bad:
        @property
        def is_snapshot(self) -> bool:
            raise RuntimeError("boom")

    rec = make(tmp_path)
    with caplog.at_level(logging.ERROR):
        rec.on_orderbook(PAIR, Bad())  # type: ignore[arg-type]
        rec.on_trade(PAIR, Bad())  # type: ignore[arg-type]
    assert "order book callback failed" in caplog.text
    assert "trade callback failed" in caplog.text


async def wait_subscribed(gw: FakeGateway, count: int) -> None:
    for _ in range(1000):
        if sum(e.startswith("sub:") for e in gw.events) >= count:
            return
        await asyncio.sleep(0.001)
    raise AssertionError("not subscribed")


async def test_run_stops_on_event_and_closes_writers(tmp_path: Path) -> None:
    gw = LifecycleGateway()
    rec = make(tmp_path, gateway=gw, pairs=["BTC-USD", "ETH-USD"])
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 4)
    gw.book_cbs["BTC-USD"](quote("99", "101"))
    gw.trade_cbs["ETH-USD"](Trade(trading_pair="ETH-USD"))
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert gw.events[0] == "start"
    assert gw.events[-1] == "stop"
    assert sum(e.startswith("unsub:") for e in gw.events) == 4
    # writers are closed: files are complete and readable
    btc = rec.written_paths["BTC-USD"][0]
    eth = rec.written_paths["ETH-USD"][0]
    assert len(list(TapeReader(btc))) == 1
    assert len(list(TapeReader(eth))) == 1


@pytest.mark.skipif(sys.platform == "win32", reason="os.kill(SIGTERM) terminates the process")
async def test_run_sigterm_handler_stops(tmp_path: Path) -> None:
    gw = FakeGateway()
    rec = make(tmp_path, gateway=gw)
    task = asyncio.create_task(rec.run(install_signals=True))
    await wait_subscribed(gw, 2)
    gw.book_cbs[PAIR](quote("99", "101"))
    os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.wait_for(task, 5)
    assert rec.stop_event.is_set()
    assert len(list(TapeReader(rec.written_paths[PAIR][0]))) == 1


async def test_run_closes_writers_on_subscription_error(tmp_path: Path) -> None:
    class Failing(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: object) -> object:
            raise ConnectionError("down")

    gw = Failing()
    rec = make(tmp_path, gateway=gw)
    with pytest.raises(ConnectionError):
        await rec.run()
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]
