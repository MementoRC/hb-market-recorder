import asyncio
import logging
from pathlib import Path

import pytest
from data_type_primitives.tape import TapeWriter

from market_recorder.book import L1Book
from market_recorder.cli import main
from market_recorder.recorder import Recorder, RecorderFailure
from tests.unit.fakes import Clock, D, FakeGateway, LifecycleGateway, Trade, Update, ns_of
from tests.unit.test_resilience import wait_subscribed

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)


def snap(ask: str = "101") -> Update:
    return Update(bids=[(D("99"), D("1"))], asks=[(D(ask), D("1"))], is_snapshot=True)


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


class FailingClose:
    """Wraps an ExitStack: closes it for real (no leaked handle), then raises."""

    def __init__(self, stack: object) -> None:
        self._stack = stack

    def close(self) -> None:
        self._stack.close()  # type: ignore[attr-defined]
        raise OSError("ENOSPC on flush")


def test_rotation_close_failure_is_sticky_across_later_success(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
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
    state = rec._states[PAIR]
    rec.on_orderbook(PAIR, snap("101"))
    state.writer._stack = FailingClose(state.writer._stack)  # type: ignore[assignment]
    clock.advance_s(61)
    with caplog.at_level(logging.ERROR):
        rec.on_orderbook(PAIR, snap("102"))  # rotation close fails
    assert state.writer.close_failures == 1
    assert "closing tape" in caplog.text
    rec.on_orderbook(PAIR, snap("103"))  # fresh file: success resets the failure count...
    assert state.failures == 0
    rec.close_writers()  # ...but not the close failure
    assert rec.failure is not None
    assert "close failures" in rec.failure


async def test_pending_trades_at_shutdown_fail_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    gw = FakeGateway()
    rec = Recorder(gw, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), max_write_failures=10)
    monkeypatch.setattr(TapeWriter, "write", boom)
    task = asyncio.create_task(rec.run())
    await wait_subscribed(gw, 2)
    gw.trade_cbs[PAIR](Trade())
    rec.request_stop()
    with caplog.at_level(logging.ERROR), pytest.raises(RecorderFailure, match="not written"):
        await asyncio.wait_for(task, 5)
    assert "1 trades" in caplog.text


def test_evicted_pending_trades_fail_the_run_even_after_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = Recorder(
        FakeGateway(), "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), max_write_failures=10_000
    )
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        for i in range(257):  # buffer holds 256: the oldest is evicted
            rec.on_trade(PAIR, Trade(exchange_trade_id=f"t{i}"))
    rec.on_trade(PAIR, Trade(exchange_trade_id="recovered"))  # writes recover, buffer drains
    assert not rec._states[PAIR].pending
    assert rec.failure is None
    rec.close_writers()
    assert rec.failure is not None
    assert "evicted" in rec.failure


async def test_slow_gateway_stop_is_not_a_stall(tmp_path: Path) -> None:
    clock = Clock(T0)

    class SlowStop(LifecycleGateway):
        async def stop(self) -> None:
            clock.advance_s(100)  # teardown "takes" far longer than the stall timeout
            await asyncio.sleep(0.05)

    gw = SlowStop()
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
    rec.request_stop()
    await asyncio.wait_for(task, 5)  # must not raise RecorderFailure("stall")
    assert rec.failure is None


class Unorderable:
    def __eq__(self, other: object) -> bool:
        raise TypeError("malformed size")

    __hash__ = None  # type: ignore[assignment]


def test_malformed_gap_snapshot_clears_stale_levels() -> None:
    book = L1Book()
    assert book.apply(snap()) is not None
    bad = Update(
        bids=[(D("98"), Unorderable())],  # type: ignore[arg-type]
        is_snapshot=True,
        gap_before=True,
    )
    with pytest.raises(TypeError):
        book.candidate(bad)
    assert not book._bids
    assert not book._asks
    assert book._awaiting_snapshot
    assert book.candidate(Update(bids=[(D("99"), D("2"))])) is None  # deltas dropped until snapshot


@pytest.mark.parametrize("flag", ["--stall-timeout", "--rotate-interval"])
@pytest.mark.parametrize("value", ["nan", "inf"])
def test_non_finite_intervals_are_rejected_before_factory(
    flag: str, value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["record", "--gateway-factory", "no_such_module_xyz:make", "--pairs", PAIR, flag, value]
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert "must be >= 0" in capsys.readouterr().err


@pytest.mark.parametrize("flag", ["--stall-timeout", "--rotate-interval"])
@pytest.mark.parametrize("value", ["1e300", "86401"])
def test_huge_intervals_are_rejected_before_factory(
    flag: str, value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["record", "--gateway-factory", "no_such_module_xyz:make", "--pairs", PAIR, flag, value]
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert "<= 86400" in capsys.readouterr().err
