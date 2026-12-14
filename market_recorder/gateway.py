"""Structural protocols for the injected market-data gateway.

These mirror the shapes of ``hb-market-connector`` (order book updates, trade events and the
``MarketDataGateway`` subscribe API) WITHOUT importing it: the recorder is composed with a real
gateway at L3. All members are read-only so frozen dataclasses and enums satisfy them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from contextlib import AbstractAsyncContextManager
    from decimal import Decimal


@runtime_checkable
class OrderBookUpdateLike(Protocol):
    """One order book update. Sizes are ABSOLUTE per level; 0 deletes the level."""

    @property
    def trading_pair(self) -> str: ...

    @property
    def bids(self) -> Sequence[tuple[Decimal, Decimal]]: ...

    @property
    def asks(self) -> Sequence[tuple[Decimal, Decimal]]: ...

    @property
    def update_id(self) -> int: ...

    @property
    def recv_ts_ns(self) -> int | None: ...

    @property
    def exch_ts_ns(self) -> int | None: ...

    @property
    def venue_seq(self) -> int | None: ...

    @property
    def is_snapshot(self) -> bool: ...

    @property
    def gap_before(self) -> bool: ...


@runtime_checkable
class TradeSideLike(Protocol):
    """Structural trade side: any enum whose member ``name`` is ``BUY`` or ``SELL``."""

    @property
    def name(self) -> str: ...


@runtime_checkable
class TradeEventLike(Protocol):
    """One public trade."""

    @property
    def exchange_trade_id(self) -> str: ...

    @property
    def trading_pair(self) -> str: ...

    @property
    def price(self) -> Decimal: ...

    @property
    def amount(self) -> Decimal: ...

    @property
    def side(self) -> TradeSideLike: ...

    @property
    def timestamp(self) -> float:
        """Legacy exchange timestamp in seconds."""
        ...

    @property
    def recv_ts_ns(self) -> int | None: ...

    @property
    def exch_ts_ns(self) -> int | None: ...


@runtime_checkable
class MarketDataGatewayLike(Protocol):
    """Subscribe API. Exiting the returned async context manager unsubscribes.

    A gateway may additionally expose ``async start()`` / ``async stop()``; the recorder calls
    them when present.
    """

    async def subscribe_orderbook(
        self, trading_pair: str, callback: Callable[[OrderBookUpdateLike], None]
    ) -> AbstractAsyncContextManager[Any]: ...

    async def subscribe_trades(
        self, trading_pair: str, callback: Callable[[TradeEventLike], None]
    ) -> AbstractAsyncContextManager[Any]: ...
