"""Codex round 7: stop classified at acquisition boundaries, factory lifecycle kept in one task.

Same-step races are built deterministically: one loop callback requests the stop and, ``hops``
loop iterations later (``loop.call_soon`` chains), completes the Future the lifecycle awaits.
``hops=2`` lands after the stop waiter woke run() but before the lifecycle resumes, i.e. while a
stop cancel would replace the Future's outcome.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import gc
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import pytest

from market_recorder import cli as cli_mod
from market_recorder import recorder as recorder_mod
from market_recorder.recorder import Recorder, RecorderFailure
from tests.unit.fakes import Clock, FakeGateway, LifecycleGateway, ns_of

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)
FACTORY_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("factory_var")
HOPS = [0, 1, 2]


def make(tmp_path: Path, gateway: FakeGateway, **kwargs: Any) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0), **kwargs)


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


def after_hops(hops: int, action: Callable[[], None]) -> None:
    if hops == 0:
        action()
    else:
        asyncio.get_running_loop().call_soon(after_hops, hops - 1, action)


def race_stop(rec: Recorder, hops: int, action: Callable[[], None]) -> None:
    """In one callback: request the stop, then run ``action`` ``hops`` iterations later."""

    def go() -> None:
        rec.request_stop()
        after_hops(hops, action)

    asyncio.get_running_loop().call_soon(go)


class FutureTrades(FakeGateway):
    """subscribe_trades returns whatever the Future it awaits is resolved with."""

    fut: asyncio.Future[Any] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.fut = asyncio.get_running_loop().create_future()
        return await self.fut

    @asynccontextmanager
    async def eager(self) -> AsyncIterator[None]:
        try:
            yield
        finally:
            self.events.append("release:trades")


# MEDIUM-a. a setup Future that fails in the same step as the stop is a failure


@pytest.mark.parametrize("hops", HOPS)
async def test_setup_future_failing_with_stop_is_failure(tmp_path: Path, hops: int) -> None:
    gw = FutureTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    fut = gw.fut
    race_stop(rec, hops, lambda: fut.set_exception(RuntimeError("subscribe boom")))
    with pytest.raises(RuntimeError, match="subscribe boom"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# MEDIUM-c. an eager subscription returned through a Future completing with the stop is released


@pytest.mark.parametrize("hops", HOPS)
async def test_eager_subscription_completing_with_stop_is_released(
    tmp_path: Path, hops: int
) -> None:
    gw = FutureTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    fut = gw.fut

    def acquire() -> None:
        gw.events.append("acquire:trades")  # the producer acquired before resolving
        fut.set_result(gw.eager())

    race_stop(rec, hops, acquire)
    await asyncio.wait_for(task, 5)
    assert rec.failure is None
    assert gw.events == [
        "sub:book:BTC-USD",
        "acquire:trades",
        "release:trades",
        "unsub:book:BTC-USD",
    ]


# #4. an independent cancel of a subscribe Future in the same step as the stop is a failure


@pytest.mark.parametrize("hops", HOPS)
async def test_independent_cancel_with_stop_is_failure(tmp_path: Path, hops: int) -> None:
    gw = FutureTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.fut is not None
    race_stop(rec, hops, gw.fut.cancel)
    with pytest.raises(RecorderFailure, match="cancelled"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "unsub:book:BTC-USD"]


# recorder.py:563. gateway.stop raising CancelledError on its own after a stop is a failure


async def test_gateway_stop_own_cancel_after_stop_is_failure(tmp_path: Path) -> None:
    class HangingStartCancelledStop(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            await asyncio.Event().wait()

        async def stop(self) -> None:
            self.events.append("stop")
            raise asyncio.CancelledError  # not caused by any stop: failed cleanup

    gw = HangingStartCancelledStop()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    with pytest.raises(RecorderFailure, match="gateway stop cancelled"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop"]


async def test_subscription_release_own_cancel_is_failure(tmp_path: Path) -> None:
    class CancelledUnsubscribe(FakeGateway):
        @asynccontextmanager
        async def _sub(self, name: str) -> AsyncIterator[None]:
            self.events.append(f"sub:{name}")
            yield
            raise asyncio.CancelledError  # the release is cancelled on its own

    gw = CancelledUnsubscribe()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    with pytest.raises(RecorderFailure, match="subscription release cancelled"):
        await asyncio.wait_for(task, 5)


@pytest.mark.parametrize("both", [True, False])
def test_recorder_needs_exactly_one_gateway_source(tmp_path: Path, both: bool) -> None:
    async def factory() -> Any:
        return FakeGateway()

    with pytest.raises(ValueError, match="exactly one"):
        Recorder(
            FakeGateway() if both else None,
            "kraken",
            [PAIR],
            tmp_path,
            gateway_factory=factory if both else None,
        )


# 1. recorder.py:579. a caller cancel during teardown after a stop does not interrupt it


async def test_caller_cancel_during_teardown_lets_gateway_stop_finish(tmp_path: Path) -> None:
    release = asyncio.Event()

    class SlowStop(LifecycleGateway):
        async def stop(self) -> None:
            self.events.append("stop")
            await release.wait()
            self.events.append("stopped")

    gw = SlowStop()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await settle()
    assert gw.events[-1] == "stop"
    task.cancel()
    await settle()
    assert not task.done()  # teardown is still running, undisturbed
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert task.cancelled()
    assert gw.events[-2:] == ["stop", "stopped"]


# 3. LOW-b. a caller cancel while run() reaps its stop waiter still retrieves the lifecycle error


def fail_then_cancel(fut: asyncio.Future[Any], task: asyncio.Task[None], hops: int) -> None:
    fut.set_exception(RuntimeError("subscribe boom"))
    after_hops(hops, task.cancel)


@pytest.mark.parametrize("hops", range(8))
async def test_caller_cancel_during_stop_waiter_join_retrieves_error(
    tmp_path: Path, hops: int
) -> None:
    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        gw = FutureTrades()
        rec = make(tmp_path, gw)
        task = asyncio.create_task(rec.run())
        await settle()
        assert gw.fut is not None
        loop.call_soon(fail_then_cancel, gw.fut, task, hops)
        with pytest.raises((asyncio.CancelledError, RuntimeError)):
            await asyncio.wait_for(task, 5)
        del task, rec
        gw.fut = None
        await settle()
        gc.collect()
        await settle()
    finally:
        loop.set_exception_handler(previous)
    assert [c.get("message") for c in reported] == []


# 2. cli.py:151. the factory, gateway start, recording and gateway stop share one task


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


class FactoryContextGateway(LifecycleGateway):
    token: contextvars.Token[str] | None = None

    async def stop(self) -> None:
        assert self.token is not None
        FACTORY_VAR.reset(self.token)  # ValueError in another task's Context
        self.events.append("stop")


async def test_cli_factory_and_gateway_stop_share_one_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)
    gw = FactoryContextGateway()

    async def factory() -> Any:
        gw.token = FACTORY_VAR.set("built")  # e.g. a task-scoped session opened by the factory
        return gw

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    await settle()
    assert "start" in gw.events
    captured[0]()
    assert await asyncio.wait_for(task, 5) == 0
    assert gw.events[-1] == "stop"


# cli.py:157. a signal between the factory returning and recording still stops the gateway


async def test_cli_signal_after_factory_before_recording_stops_gateway(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured = _capture_signal_callback(monkeypatch)
    gw = LifecycleGateway()

    def factory() -> Any:
        # the signal is delivered in the next loop iteration: after the factory returned
        asyncio.get_running_loop().call_soon(lambda: captured[0]())
        return gw

    task = asyncio.create_task(cli_mod._record(_cli_args(tmp_path), factory, [PAIR]))
    assert await asyncio.wait_for(task, 5) == 0
    assert gw.events
    assert gw.events[-1] == "stop"


# fail safe: a stop that interrupts startup on an uninspectable Task is a failure


async def test_unverifiable_stop_interrupting_startup_fails_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        recorder_mod, "_inspect_waiters", lambda task: recorder_mod._Waiters.UNKNOWN
    )

    class HangingStart(LifecycleGateway):
        async def start(self) -> None:
            self.events.append("start")
            await asyncio.Event().wait()

    gw = HangingStart()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    with pytest.raises(RecorderFailure, match="could not be verified"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["start", "stop"]
