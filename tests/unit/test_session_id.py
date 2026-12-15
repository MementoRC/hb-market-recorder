import re
import uuid
from pathlib import Path
from typing import Any

import pytest
from data_type_primitives.tape import TapeReader

from market_recorder import writer as writer_mod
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


def test_generated_id_is_uuid4_hex(tmp_path: Path) -> None:
    sid = make(tmp_path).session_id
    assert re.fullmatch(r"[0-9a-f]{32}", sid)
    assert uuid.UUID(hex=sid).version == 4


def test_injected_session_id_used_verbatim(tmp_path: Path) -> None:
    assert make(tmp_path, session_id="abc-123").session_id == "abc-123"


def test_injected_id_round_trips_through_header(tmp_path: Path) -> None:
    rec = make(tmp_path, session_id="Run_01-x")
    rec.on_orderbook(PAIR, quote("99", "101"))
    rec.close_writers()
    (path,) = rec.written_paths[PAIR]
    assert TapeReader(path).header.extra[SESSION_ID_KEY] == "Run_01-x"


@pytest.mark.parametrize("pinned", [True, False])
def test_header_session_id_on_both_open_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned: bool
) -> None:
    if pinned and not writer_mod.PINNED_OPEN:
        pytest.skip("pinned directory open unsupported on this platform")
    monkeypatch.setattr(writer_mod, "PINNED_OPEN", pinned)
    calls: list[str] = []
    for method in ("_open_pinned", "_fresh_path"):
        original = getattr(RotatingTapeWriter, method)

        def spy(self: RotatingTapeWriter, *a: object, _o: Any = original, _m: str = method) -> Any:
            calls.append(_m)
            return _o(self, *a)

        monkeypatch.setattr(RotatingTapeWriter, method, spy)
    rec = make(tmp_path, session_id="sid-open-path")
    rec.on_orderbook(PAIR, quote("99", "101"))
    rec.close_writers()
    assert calls == ["_open_pinned" if pinned else "_fresh_path"]
    (path,) = rec.written_paths[PAIR]
    assert TapeReader(path).header.extra[SESSION_ID_KEY] == "sid-open-path"


def test_separate_out_dirs_persist_different_ids(tmp_path: Path) -> None:
    ids = []
    for name in ("a", "b"):
        rec = make(tmp_path / name)
        rec.on_orderbook(PAIR, quote("99", "101"))
        rec.close_writers()
        (path,) = rec.written_paths[PAIR]
        header_id = TapeReader(path).header.extra[SESSION_ID_KEY]
        assert header_id == rec.session_id
        ids.append(header_id)
    assert ids[0] != ids[1]


@pytest.mark.parametrize("bad", ["", " ", "\ud800", "a" * 65])
def test_writer_rejects_invalid_session_id(tmp_path: Path, bad: str) -> None:
    with pytest.raises(ValueError, match="session_id"):
        RotatingTapeWriter(tmp_path, "kraken", PAIR, clock_ns=Clock(T0), session_id=bad)


class _StrSub(str):
    __slots__ = ()


def test_max_length_session_id_accepted(tmp_path: Path) -> None:
    assert make(tmp_path, session_id="a" * 64).session_id == "a" * 64


@pytest.mark.parametrize(
    "bad",
    ["", "a b", "a\nb", "a\tb", "a\x00b", _StrSub("abc"), "a" * 65, "\ud800", "é", "a\n"],
)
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
