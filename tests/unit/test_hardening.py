import logging
from dataclasses import replace
from pathlib import Path

import pytest
from data_type_primitives.tape import TapeReader, TapeWriter

from market_recorder.book import L1Book
from market_recorder.cli import main
from market_recorder.recorder import Recorder
from market_recorder.writer import RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, Trade, Update, ns_of
from tests.unit.test_resilience import rec_of

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def snap(ask: str = "101") -> Update:
    return Update(bids=[(D("99"), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


class Unorderable:
    """A size whose comparison fails, i.e. a malformed level."""

    def __eq__(self, other: object) -> bool:
        raise TypeError("malformed size")

    __hash__ = None  # type: ignore[assignment]


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


def trades_of(rec: Recorder) -> list[object]:
    rec.close_writers()
    return [r for p in rec.written_paths[PAIR] for r in TapeReader(p) if r.kind == "trade"]  # type: ignore[attr-defined]


def test_colliding_pairs_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="same tape directory"):
        Recorder(FakeGateway(), "kraken", ["BTC-USDT", "BTC/USDT"], tmp_path)


def test_distinct_pairs_are_accepted(tmp_path: Path) -> None:
    rec = Recorder(FakeGateway(), "kraken", ["BTC-USDT", "ETH-USDT"], tmp_path)
    assert list(rec.written_paths) == ["BTC-USDT", "ETH-USDT"]


def test_interval_rotation_survives_wall_clock_rollback(tmp_path: Path) -> None:
    wall, mono = Clock(T0), Clock(1_000)
    w = RotatingTapeWriter(
        tmp_path, "kraken", PAIR, rotate_interval_s=60, clock_ns=wall, monotonic_ns=mono
    )
    w.write(rec_of(1))
    wall.ns -= 3_600 * 1_000_000_000  # clock stepped back an hour (same UTC day)
    mono.advance_s(61)
    w.write(rec_of(2))
    assert len(w.paths) == 2
    w.close()


def test_failed_snapshot_leaves_book_untouched() -> None:
    book = L1Book()
    top = book.apply(snap())
    assert top is not None
    bad = Update(bids=[(D("98"), D("1")), (D("97"), Unorderable())], is_snapshot=True)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        book.candidate(bad)
    assert book.candidate(Update()) is None  # still the emitted top, nothing cleared
    assert book.candidate(Update(asks=[(D("101"), D("0"))])) is None  # ask side intact: removed


def test_failed_delta_applies_nothing() -> None:
    book = L1Book()
    book.apply(snap())
    bad = Update(bids=[(D("100"), D("5")), (D("97"), Unorderable())])  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        book.candidate(bad)
    assert book.candidate(Update()) is None  # the 100 bid was not applied


def test_event_for_other_pair_is_skipped(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with caplog.at_level(logging.WARNING):
        rec.on_orderbook(PAIR, replace(snap(), trading_pair="ETH-USD"))
        rec.on_trade(PAIR, Trade(trading_pair="ETH-USD"))
    assert caplog.text.count("skipping event for ETH-USD") == 2
    rec.on_trade(PAIR, Trade(trading_pair=""))  # empty pair is accepted
    assert len(trades_of(rec)) == 1


def test_failed_trade_is_retried_in_order_before_next_trade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_trade(PAIR, Trade(exchange_trade_id="a"))
        rec.on_trade(PAIR, Trade(exchange_trade_id="b"))
    rec.on_trade(PAIR, Trade(exchange_trade_id="c"))
    recs = trades_of(rec)
    assert [(r.trade_id, r.seq) for r in recs] == [("a", 1), ("b", 2), ("c", 3)]  # type: ignore[attr-defined]


def test_pending_trade_not_marked_seen_until_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_trade(PAIR, Trade(exchange_trade_id="a"))
        rec.on_trade(PAIR, Trade(exchange_trade_id="a"))  # redelivery of a pending trade
    assert len(rec._states[PAIR].pending) == 1
    assert "a" not in rec._states[PAIR].seen_trades
    assert len(trades_of(rec)) == 1  # flushed on close, exactly once


@pytest.mark.parametrize("value", ["0", "-1"])
def test_cli_rejects_non_positive_max_bytes(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["record", "--gateway-factory", "x:y", "--max-bytes", value])
    assert exc.value.code == 2
    assert "--max-bytes must be > 0" in capsys.readouterr().err
