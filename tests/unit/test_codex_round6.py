from __future__ import annotations

import argparse
import asyncio
import contextvars
import gc
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import pytest
from data_type_primitives.tape import TapeReader, TapeWriter

from market_recorder import cli as cli_mod
from market_recorder.cli import FactoryError
from market_recorder.recorder import Recorder, RecorderFailure
from tests.unit.fakes import Clock, D, FakeGateway, LifecycleGateway, Update, ns_of

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)
START_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("start_var")


def make(tmp_path: Path, gateway: FakeGateway, **kwargs: Any) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), **kwargs)


def quotes(rec: Recorder) -> list[Any]:
    return [r for p in rec.written_paths[PAIR] for r in TapeReader(p)]


def boom(self: TapeWriter, record: object) -> None:
    raise OSError("disk full")


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


class FutureTrades(FakeGateway):
    """subscribe_trades waits on a future the test resolves."""

    fut: asyncio.Future[None] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.fut = asyncio.get_running_loop().create_future()
        await self.fut
        return await super().subscribe_trades(trading_pair, callback)


# MEDIUM recorder.py:74. a setup failure that ties with a stop is a failure, not a clean stop


async def test_setup_failure_tying_with_stop_is_a_failure(tmp_path: Path) -> None:
    gw = FutureTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    gw.fut.set_exception(RuntimeError("subscribe boom"))  # the failure lands first ...
    rec.request_stop()  # ... and a stop in the same loop iteration
    with pytest.raises(RuntimeError, match="subscribe boom"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# MEDIUM recorder.py:658. start() and stop() run in the same task


class ContextVarGateway(LifecycleGateway):
    token: contextvars.Token[str] | None = None

    async def start(self) -> None:
        self.events.append("start")
        self.token = START_VAR.set("started")

    async def stop(self) -> None:
        assert self.token is not None
        START_VAR.reset(self.token)  # ValueError when run in another task's Context
        self.events.append("stop")


async def test_gateway_start_and_stop_run_in_the_same_task(tmp_path: Path) -> None:
    gw = ContextVarGateway()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert rec.failure is None
    assert gw.events[0] == "start"
    assert gw.events[-1] == "stop"


# MEDIUM recorder.py:540. a subscription that completes as a stop arrives is released


class EagerTrades(FakeGateway):
    """subscribe_trades acquires the subscription itself; exiting the context releases it."""

    fut: asyncio.Future[None] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.fut = asyncio.get_running_loop().create_future()
        await self.fut
        self.events.append("acquire:trades")
        return self._release()

    @asynccontextmanager
    async def _release(self) -> AsyncIterator[None]:
        try:
            yield
        finally:
            self.events.append("release:trades")


async def test_subscription_completing_with_stop_is_released(tmp_path: Path) -> None:
    gw = EagerTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    gw.fut.set_result(None)  # the subscription is acquired ...
    rec.request_stop()  # ... just as a stop arrives
    await asyncio.wait_for(task, 5)
    assert rec.failure is None
    assert gw.events == [
        "sub:book:BTC-USD",
        "acquire:trades",
        "release:trades",
        "unsub:book:BTC-USD",
    ]


# a gateway that re-raises a bare CancelledError while a stop interrupts it: a clean stop


async def test_bare_cancelled_error_during_stop_is_clean_stop(tmp_path: Path) -> None:
    class BareCancelStart(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise asyncio.CancelledError from None  # the stop's cancellation is replaced

    gw = BareCancelStart()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await asyncio.wait_for(task, 5)
    assert rec.failure is None
    assert gw.events == ["start", "stop"]


# a CancelledError raised inside the lifecycle without a stop request fails the run


async def test_internal_cancel_without_stop_fails_run(tmp_path: Path) -> None:
    class IndependentlyCancelledStart(LifecycleGateway):
        fut: asyncio.Future[None] | None = None

        async def start(self) -> None:
            self.events.append("start")
            self.fut = asyncio.get_running_loop().create_future()
            await self.fut

    gw = IndependentlyCancelledStart()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    gw.fut.cancel()
    with pytest.raises(RecorderFailure, match="cancelled"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop"]


# LOW recorder.py:90. caller cancellation propagates and the lifecycle outcome is retrieved


async def test_caller_cancel_retrieves_lifecycle_exception(tmp_path: Path) -> None:
    class FailingOnCancel(FakeGateway):
        async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise RuntimeError("cleanup boom") from None
            return await super().subscribe_trades(trading_pair, callback)

    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        gw = FailingOnCancel()
        rec = make(tmp_path, gw)
        task = asyncio.create_task(rec.run())
        await settle()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert task.cancelled()
        del task, rec
        await settle()
        gc.collect()
        await settle()
    finally:
        loop.set_exception_handler(previous)
    assert [c.get("message") for c in reported] == []
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# M4 cli.py:148. one CLI task owns the factory, the recording and the gateway shutdown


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


async def test_cli_independently_cancelled_factory_exits_nonzero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)
    fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

    async def factory() -> Any:
        return await fut

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    await settle()
    fut.cancel()  # the factory's await is cancelled by someone else ...
    captured[0]()  # ... while a signal lands
    with pytest.raises(FactoryError, match="cancelled"):
        await asyncio.wait_for(task, 5)


async def test_cli_signal_during_factory_exits_0(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)

    async def factory() -> Any:
        await asyncio.Event().wait()

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    await settle()
    captured[0]()
    assert await asyncio.wait_for(task, 5) == 0
    assert not (tmp_path / "tapes").exists()


async def test_cli_gateway_built_as_signal_lands_is_shut_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)
    gw = LifecycleGateway()

    async def factory() -> Any:
        captured[0]()  # the signal lands while the factory finishes building the gateway
        return gw

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    assert await asyncio.wait_for(task, 5) == 0
    assert gw.events == ["stop"]


# LOW recorder.py:361. a top-less update retries the queued quotes


def test_topless_update_drains_queued_quotes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rec = make(tmp_path, FakeGateway())
    with monkeypatch.context() as m:
        m.setattr(TapeWriter, "write", boom)
        rec.on_orderbook(
            PAIR,
            Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("1"))], recv_ts_ns=10),
        )
        rec.on_orderbook(PAIR, Update(asks=[(D("101"), D("0"))], recv_ts_ns=15))  # ask empty
    rec.on_orderbook(PAIR, Update(bids=[(D("98"), D("1"))], recv_ts_ns=20))  # still top-less
    assert not rec._states[PAIR].pending_quotes  # writes recovered: the queue drained
    # the drained quote is from an older book generation: it must not suppress an equal top now
    rec.on_orderbook(PAIR, Update(asks=[(D("101"), D("1"))], recv_ts_ns=30))
    rec.close_writers()
    assert [(r.bid_price, r.recv_ts_ns, r.seq) for r in quotes(rec)] == [
        (D("99"), 10, 1),
        (D("99"), 30, 2),
    ]
    assert rec.failure is None
