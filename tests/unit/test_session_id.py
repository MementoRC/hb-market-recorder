from pathlib import Path

import pytest
from data_type_primitives.tape import TapeReader

from market_recorder.recorder import Recorder
from market_recorder.writer import SESSION_ID_KEY, RotatingTapeWriter
from tests.unit.fakes import Clock, D, FakeGateway, Update, ns_of

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12, 0, 0)


def make(tmp_path: Path, clock: Clock | None = None, **kwargs: object) -> Recorder:
    return Recorder(
        FakeGateway(),
        "kraken",
        [PAIR],
        tmp_path,
        clock_ns=clock or Clock(T0),
        **kwargs,  # type: ignore[arg-type]
    )


def quote(bid: str, ask: str) -> Update:
    return Update(bids=[(D(bid), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


def test_header_carries_session_id(tmp_path: Path) -> None:
    rec = make(tmp_path)
    rec.on_orderbook(PAIR, quote("99", "101"))
    rec.close_writers()
    (path,) = rec.written_paths[PAIR]
    assert TapeReader(path).header.extra[SESSION_ID_KEY] == rec.session_id
    assert rec.session_id


def test_session_id_stable_across_rotation(tmp_path: Path) -> None:
    clock = Clock(T0)
    rec = make(tmp_path, clock, max_bytes=1)
    for i in range(3):
        clock.advance_s(1)
        rec.on_orderbook(PAIR, quote(str(90 + i), "101"))
    rec.close_writers()
    paths = rec.written_paths[PAIR]
    assert len(paths) >= 2
    assert {TapeReader(p).header.extra[SESSION_ID_KEY] for p in paths} == {rec.session_id}


def test_recorders_get_distinct_ids(tmp_path: Path) -> None:
    assert make(tmp_path).session_id != make(tmp_path).session_id


def test_injected_session_id_used_verbatim(tmp_path: Path) -> None:
    assert make(tmp_path, session_id="abc-123").session_id == "abc-123"


@pytest.mark.parametrize("bad", ["", "a b", "a\nb", "a\tb", "a\x00b"])
def test_invalid_session_id_rejected(tmp_path: Path, bad: str) -> None:
    with pytest.raises(ValueError, match="session_id"):
        make(tmp_path, session_id=bad)


def test_writer_without_session_id_still_works(tmp_path: Path) -> None:
    writer = RotatingTapeWriter(tmp_path / "plain", "kraken", PAIR, clock_ns=Clock(T0))
    other = make(tmp_path / "other")
    other.on_orderbook(PAIR, quote("99", "101"))
    other.close_writers()
    # drive the bare writer with a record taken from a recorder tape
    record = next(iter(TapeReader(other.written_paths[PAIR][0])))
    assert writer.write(record)
    writer.close()
    (path,) = writer.paths
    assert SESSION_ID_KEY not in TapeReader(path).header.extra
