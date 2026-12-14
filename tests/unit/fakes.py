"""Test doubles: a fake gateway implementing the structural protocols, and an injected clock."""

from __future__ import annotations

import errno
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Sequence
    from pathlib import Path

D = Decimal

# errors meaning "this host cannot create symlinks", not "the test setup is broken"
_NO_SYMLINK_ERRNOS = {errno.EPERM, errno.EACCES, errno.ENOTSUP, errno.EOPNOTSUPP}
_ERROR_PRIVILEGE_NOT_HELD = 1314  # Windows: symlink creation needs a privilege


def symlink_or_skip(link: Path, target: Path) -> None:
    """Create a directory symlink; skip only when the host lacks the capability or privilege."""
    try:
        os.symlink(target, link, target_is_directory=True)
    except NotImplementedError as exc:
        pytest.skip(f"symlinks unavailable: {exc}")
    except OSError as exc:
        if (
            exc.errno in _NO_SYMLINK_ERRNOS
            or getattr(exc, "winerror", None) == _ERROR_PRIVILEGE_NOT_HELD
        ):
            pytest.skip(f"symlinks unavailable: {exc}")
        raise


class Side(Enum):
    BUY = 1
    SELL = 2
    OTHER = 3


@dataclass(frozen=True)
class Update:
    bids: Sequence[tuple[Decimal, Decimal]] = ()
    asks: Sequence[tuple[Decimal, Decimal]] = ()
    trading_pair: str = "BTC-USD"
    update_id: int = 0
    recv_ts_ns: int | None = None
    exch_ts_ns: int | None = None
    venue_seq: int | None = None
    is_snapshot: bool = False
    gap_before: bool = False


@dataclass(frozen=True)
class Trade:
    exchange_trade_id: str = "t1"
    trading_pair: str = "BTC-USD"
    price: Decimal = D("100")
    amount: Decimal = D("1")
    side: Side = Side.BUY
    timestamp: float = 0.0
    recv_ts_ns: int | None = None
    exch_ts_ns: int | None = None


def ns_of(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0) -> int:
    dt = datetime(year, month, day, hour, minute, second, tzinfo=UTC)
    return int(dt.timestamp()) * 1_000_000_000


class Clock:
    def __init__(self, ns: int) -> None:
        self.ns = ns

    def __call__(self) -> int:
        return self.ns

    def advance_s(self, seconds: int) -> None:
        self.ns += seconds * 1_000_000_000


@dataclass
class FakeGateway:
    book_cbs: dict[str, Callable[[Any], None]] = field(default_factory=dict)
    trade_cbs: dict[str, Callable[[Any], None]] = field(default_factory=dict)
    events: list[str] = field(default_factory=list)

    @asynccontextmanager
    async def _sub(self, name: str) -> AsyncIterator[None]:
        self.events.append(f"sub:{name}")
        try:
            yield
        finally:
            self.events.append(f"unsub:{name}")

    async def subscribe_orderbook(self, trading_pair: str, callback: Callable[[Any], None]) -> Any:
        self.book_cbs[trading_pair] = callback
        return self._sub(f"book:{trading_pair}")

    async def subscribe_trades(self, trading_pair: str, callback: Callable[[Any], None]) -> Any:
        self.trade_cbs[trading_pair] = callback
        return self._sub(f"trades:{trading_pair}")


class LifecycleGateway(FakeGateway):
    async def start(self) -> None:
        self.events.append("start")

    async def stop(self) -> None:
        self.events.append("stop")
