import asyncio
from dataclasses import replace
from pathlib import Path

import pytest
from data_type_primitives.tape import TapeReader, TapeWriter
from data_type_primitives.tape.reader import TapeGap

from market_recorder.cli import FactoryError, _build_gateway, main
from market_recorder.recorder import Recorder, RecorderFailure
from tests.unit.fakes import Clock, D, FakeGateway, Side, Trade, Update, ns_of

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def snap(ask: str = "101") -> Update:
    return Update(bids=[(D("99"), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


def records(rec: Recorder, pair: str = PAIR) -> list[object]:
    rec.close_writers()
    return [r for p in rec.written_paths[pair] for r in TapeReader(p)]


def test_seq_is_contiguous_per_kind_across_rotation(tmp_path: Path) -> None:
    clock = Clock(T0)
    rec = Recorder(
        FakeGateway(),
        "kraken",
        [PAIR],
        tmp_path,
        clock_ns=clock,
        monotonic_ns=clock,
        rotate_interval_s=60,
    )
    for i in range(6):
        rec.on_orderbook(PAIR, snap(str(101 + i)))
        rec.on_trade(PAIR, Trade(exchange_trade_id=f"t{i}"))
        rec.on_trade(PAIR, Trade(exchange_trade_id=f"t{i}"))  # redelivery: must not eat a seq
        if i == 2:
            clock.advance_s(61)  # rotate mid-stream
    rec.close_writers()
    paths = rec.written_paths[PAIR]
    assert len(paths) == 2
    items = [r for p in paths for r in TapeReader(p).read(emit_gaps=True)]
    assert not [r for r in items if isinstance(r, TapeGap)], items
    quotes = [r.seq for r in items if type(r).__name__ == "QuoteRecord"]
    trades = [r.seq for r in items if type(r).__name__ == "TradeRecord"]
    assert quotes == [1, 2, 3, 4, 5, 6]
    assert trades == [1, 2, 3, 4, 5, 6]


def test_redelivered_trade_is_written_once_and_venue_seq_kept(tmp_path: Path) -> None:
    class SeqTrade(Trade):
        venue_seq = 9

    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    rec.on_trade(PAIR, SeqTrade(exchange_trade_id="a"))
    rec.on_trade(PAIR, SeqTrade(exchange_trade_id="a"))
    rec.on_trade(PAIR, Trade(exchange_trade_id="b", side=Side.SELL))
    out = records(rec)
    assert [r.trade_id for r in out] == ["a", "b"]  # type: ignore[attr-defined]
    assert out[0].venue_seq == 9  # type: ignore[attr-defined]


def test_trade_dedupe_window_is_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("market_recorder.recorder._TRADE_DEDUPE_WINDOW", 2)
    rec = Recorder(FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    for tid in ("a", "b", "c", "a"):  # "a" aged out of the window, so it is written again
        rec.on_trade(PAIR, Trade(exchange_trade_id=tid))
    assert [r.trade_id for r in records(rec)] == ["a", "b", "c", "a"]  # type: ignore[attr-defined]


def test_failures_are_counted_per_pair(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rec = Recorder(
        FakeGateway(),
        "kraken",
        [PAIR, "ETH-USD"],
        tmp_path,
        clock_ns=Clock(T0),
        max_write_failures=2,
    )
    orig = TapeWriter.write

    def selective(self: TapeWriter, record: object) -> None:
        if getattr(record, "trading_pair", "") == PAIR:
            raise OSError("disk full")
        orig(self, record)  # type: ignore[arg-type]

    monkeypatch.setattr(TapeWriter, "write", selective)
    for i in range(3):
        rec.on_orderbook(PAIR, snap(str(101 + i)))
        eth = replace(snap(str(101 + i)), trading_pair="ETH-USD")
        rec.on_orderbook("ETH-USD", eth)  # healthy pair must not reset the count
        if i == 0:
            assert rec._states[PAIR].failures == 1
        assert rec._states["ETH-USD"].failures == 0
    assert rec.failure is not None
    assert PAIR in rec.failure
    rec.close_writers()
    assert len(rec.written_paths["ETH-USD"]) == 1  # the ETH writes reached the writer


async def test_failed_gateway_start_is_stopped(tmp_path: Path) -> None:
    class BadStart(FakeGateway):
        async def start(self) -> None:
            raise RuntimeError("half started")

        async def stop(self) -> None:
            self.events.append("stop")

    gw = BadStart()
    rec = Recorder(gw, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with pytest.raises(RuntimeError, match="half started"):
        await rec.run()
    assert gw.events == ["stop"]


async def test_failed_gateway_start_and_failed_stop_still_raises_start_error(
    tmp_path: Path,
) -> None:
    class Worse(FakeGateway):
        async def start(self) -> None:
            raise RuntimeError("half started")

        async def stop(self) -> None:
            raise ValueError("stop broke")

    rec = Recorder(Worse(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))
    with pytest.raises(RuntimeError, match="half started"):
        await rec.run()


async def test_malformed_callbacks_do_not_feed_the_watchdog(tmp_path: Path) -> None:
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
    for _ in range(1000):
        if len(gw.book_cbs) and len(gw.trade_cbs):
            break
        await asyncio.sleep(0.001)
    clock.advance_s(9)
    gw.book_cbs[PAIR](object())  # malformed: raises inside the callback, is swallowed
    clock.advance_s(2)
    with pytest.raises(RecorderFailure, match="stall"):
        await asyncio.wait_for(task, 5)


async def test_build_gateway_rejects_object_without_api() -> None:
    with pytest.raises(FactoryError, match="subscribe_orderbook"):
        await _build_gateway(object)


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (["--pairs", " , ,"], "at least one trading pair"),
        (["--stall-timeout", "-1"], "--stall-timeout must be >= 0"),
        (["--rotate-interval", "-5"], "--rotate-interval must be >= 0"),
    ],
)
def test_cli_rejects_invalid_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str], message: str
) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["record", "--gateway-factory", "x:y", "--out-dir", str(tmp_path), *extra])
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
