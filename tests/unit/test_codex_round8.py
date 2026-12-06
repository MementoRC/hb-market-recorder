"""Codex round 8: absorbed stop cancels, cancelling children, opaque waiters, cancel reasons.

Same-step races are built deterministically as in round 7: one loop callback requests the stop
and, ``hops`` loop iterations later (``loop.call_soon`` chains), completes the leaf Future.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import pytest

from market_recorder import recorder as recorder_mod
from market_recorder.recorder import Recorder, RecorderFailure
from tests.unit.fakes import Clock, FakeGateway, ns_of

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Coroutine
    from pathlib import Path

PAIR = "BTC-USD"
T0 = ns_of(2024, 1, 1, 12)
HOPS = [0, 1, 2]
PY_TASK: Any = getattr(asyncio.tasks, "_PyTask", None)


def make(tmp_path: Path, gateway: FakeGateway) -> Recorder:
    return Recorder(gateway, "kraken", [PAIR], tmp_path, clock_ns=Clock(T0))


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


# 1. recorder.py:641. subscribe absorbs the stop cancel and returns a context manager


class AbsorbingTrades(FakeGateway):
    """subscribe_trades swallows the stop cancel, then returns a CM that awaits on entry."""

    enter_fut: asyncio.Future[None] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        try:
            await asyncio.get_running_loop().create_future()
        except asyncio.CancelledError:
            self.events.append("absorbed")
        return self._trades()

    @asynccontextmanager
    async def _trades(self) -> AsyncIterator[None]:
        self.enter_fut = asyncio.get_running_loop().create_future()
        await self.enter_fut
        self.events.append("sub:trades")
        try:
            yield
        finally:
            self.events.append("unsub:trades")


async def _absorb_stop(tmp_path: Path) -> tuple[AbsorbingTrades, Recorder, asyncio.Task[None]]:
    gw = AbsorbingTrades()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    rec.request_stop()
    await settle()
    assert gw.events[-1] == "absorbed"
    assert gw.enter_fut is not None
    return gw, rec, task


async def test_absorbed_stop_then_independent_enter_cancel_is_failure(tmp_path: Path) -> None:
    gw, _rec, task = await _absorb_stop(tmp_path)
    assert gw.enter_fut is not None
    gw.enter_fut.cancel()  # not caused by the stop: the stop was already absorbed
    with pytest.raises(RecorderFailure, match="cancelled"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "absorbed", "unsub:book:BTC-USD"]


async def test_absorbed_stop_then_clean_enter_is_released(tmp_path: Path) -> None:
    gw, rec, task = await _absorb_stop(tmp_path)
    assert gw.enter_fut is not None
    gw.enter_fut.set_result(None)
    await asyncio.wait_for(task, 5)
    assert rec.failure is None
    assert gw.events == [
        "sub:book:BTC-USD",
        "absorbed",
        "sub:trades",
        "unsub:trades",
        "unsub:book:BTC-USD",
    ]


# 2. recorder.py:84. a child Task cancelled independently is not re-cancelled by the stop


class CancellingChild(FakeGateway):
    """subscribe_trades awaits a child Task whose cancellation cleanup takes a while."""

    child: asyncio.Task[Any] | None = None
    release: asyncio.Event | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.release = asyncio.Event()
        self.child = asyncio.create_task(self._child(self.release))
        return await self.child

    async def _child(self, release: asyncio.Event) -> Any:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.events.append("cleanup")
            await release.wait()  # a second cancel would interrupt this
            self.events.append("cleaned")
            raise


async def test_stop_spares_cancelling_child_and_fails(tmp_path: Path) -> None:
    gw = CancellingChild()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    assert gw.child is not None
    assert gw.release is not None
    gw.child.cancel()  # independent of any stop
    await settle()
    assert gw.events[-1] == "cleanup"
    rec.request_stop()
    await settle()
    assert not gw.child.done()  # its cleanup was not interrupted
    assert gw.child.cancelling() == 1  # no stop cancel was forwarded into it
    assert not task.done()
    gw.release.set()
    with pytest.raises(RecorderFailure, match="cancelled"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "cleanup", "cleaned", "unsub:book:BTC-USD"]


# 3. recorder.py:81. truncated or mixed Task chains fail safe instead of hiding an error


class ChainedTrades(FakeGateway):
    """subscribe_trades awaits a chain of ``depth`` Tasks whose leaf awaits ``fut``."""

    def __init__(self, depth: int, spawn: Callable[[Coroutine[Any, Any, Any]], Any]) -> None:
        super().__init__()
        self.depth = depth
        self.spawn = spawn
        self.fut: asyncio.Future[Any] | None = None

    async def subscribe_trades(self, trading_pair: str, callback: Any) -> Any:
        self.fut = asyncio.get_running_loop().create_future()
        return await self._level(self.depth, self.fut)

    async def _level(self, depth: int, fut: asyncio.Future[Any]) -> Any:
        if depth == 0:
            self.events.append("leaf")
            return await fut
        return await self.spawn(self._level(depth - 1, fut))


async def _race_failing_leaf(tmp_path: Path, gw: ChainedTrades, hops: int) -> asyncio.Task[None]:
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    for _ in range(4 * gw.depth + 20):  # each nested Task starts one loop iteration later
        await asyncio.sleep(0)
    assert gw.events[-1] == "leaf"  # the whole chain is suspended on ``fut``
    fut = gw.fut
    assert fut is not None
    race_stop(rec, hops, lambda: fut.set_exception(RuntimeError("leaf boom")))
    return task


@pytest.mark.parametrize("hops", HOPS)
async def test_chain_deeper_than_scan_limit_with_failed_leaf_fails(
    tmp_path: Path, hops: int
) -> None:
    gw = ChainedTrades(recorder_mod._MAX_WAITER_DEPTH + 16, asyncio.ensure_future)
    task = await _race_failing_leaf(tmp_path, gw, hops)
    with pytest.raises(RecorderFailure, match="could not be verified"):
        await asyncio.wait_for(task, 5)
    assert gw.events[-1] == "unsub:book:BTC-USD"
    assert gw.fut is not None
    assert isinstance(gw.fut.exception(), RuntimeError)  # retrieved: the stop replaced it


@pytest.mark.skipif(PY_TASK is None, reason="no pure-Python asyncio Task")
@pytest.mark.parametrize("hops", HOPS)
async def test_python_task_under_c_task_surfaces_failure(tmp_path: Path, hops: int) -> None:
    if type(asyncio.current_task()) is PY_TASK:
        pytest.skip("the loop already runs pure-Python Tasks")

    def spawn(coro: Coroutine[Any, Any, Any]) -> Any:
        return PY_TASK(coro, loop=asyncio.get_running_loop())

    gw = ChainedTrades(1, spawn)
    task = await _race_failing_leaf(tmp_path, gw, hops)
    with pytest.raises(RuntimeError, match="leaf boom"):
        await asyncio.wait_for(task, 5)
    assert gw.events == ["sub:book:BTC-USD", "leaf", "unsub:book:BTC-USD"]


def test_opaque_waiter_is_unknown() -> None:
    class Opaque:
        _fut_waiter = object()  # not a Future: the chain cannot be followed

    assert recorder_mod._inspect_waiters(Opaque()) is recorder_mod._Waiters.UNKNOWN  # type: ignore[arg-type]


# 4. recorder.py:777. caller cancellation keeps the reason given to Task.cancel


async def test_caller_cancel_reason_is_propagated(tmp_path: Path) -> None:
    gw = FakeGateway()
    rec = make(tmp_path, gw)
    task = asyncio.create_task(rec.run())
    await settle()
    task.cancel("why")
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    assert caught.value.args == ("why",)
