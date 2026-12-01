"""Local order book that tracks top-of-book (L1) changes."""

from __future__ import annotations

from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from decimal import Decimal

    from market_recorder.gateway import OrderBookUpdateLike


class TopOfBook(NamedTuple):
    """Best bid and ask (price, size)."""

    bid_price: Decimal
    bid_size: Decimal
    ask_price: Decimal
    ask_size: Decimal


class L1Book:
    """Keeps both book sides from absolute-size updates and reports best bid/ask changes."""

    def __init__(self) -> None:
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self._last: TopOfBook | None = None

    @staticmethod
    def _apply_side(side: dict[Decimal, Decimal], levels: list[tuple[Decimal, Decimal]]) -> None:
        for price, size in levels:
            if size == 0:
                side.pop(price, None)
            else:
                side[price] = size

    def candidate(self, update: OrderBookUpdateLike) -> TopOfBook | None:
        """Apply an update; return the top of book if it differs from the last EMITTED one.

        The caller must call ``mark_emitted`` once the quote was durably written. A reset
        (snapshot / gap) or an empty side forgets the last emitted top, so the first quote after
        either is always emitted.
        """
        if update.is_snapshot or update.gap_before:
            self._bids.clear()
            self._asks.clear()
            self._last = None
        self._apply_side(self._bids, list(update.bids))
        self._apply_side(self._asks, list(update.asks))
        if not self._bids or not self._asks:
            self._last = None
            return None
        bid = max(self._bids)
        ask = min(self._asks)
        top = TopOfBook(bid, self._bids[bid], ask, self._asks[ask])
        return None if top == self._last else top

    def mark_emitted(self, top: TopOfBook) -> None:
        """Record that ``top`` was written."""
        self._last = top

    def apply(self, update: OrderBookUpdateLike) -> TopOfBook | None:
        """``candidate`` + ``mark_emitted`` in one step (for callers that cannot fail to emit)."""
        top = self.candidate(update)
        if top is not None:
            self.mark_emitted(top)
        return top
