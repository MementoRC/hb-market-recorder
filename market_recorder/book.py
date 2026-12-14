"""Local order book that tracks top-of-book (L1) changes."""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Sequence

    from market_recorder.gateway import OrderBookUpdateLike

logger = logging.getLogger(__name__)

_ORDER_PROBE = Decimal(0)


class TopOfBook(NamedTuple):
    """Best bid and ask (price, size)."""

    bid_price: Decimal
    bid_size: Decimal
    ask_price: Decimal
    ask_size: Decimal


class L1Book:
    """Keeps both book sides from absolute-size updates and reports best bid/ask changes."""

    def __init__(self, name: str = "") -> None:
        self._name = name
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self._last: TopOfBook | None = None
        self._awaiting_snapshot = False
        self._dropped = 0
        # bumped on every reset that needs a fresh quote (snapshot, gap, a side going empty):
        # tops from different generations are never the same quote
        self.generation = 0

    @staticmethod
    def _parse_side(
        levels: Sequence[tuple[Decimal, Decimal]],
    ) -> list[tuple[Decimal, Decimal, bool]]:
        """Validate every level up front: (price, size, is_delete). Raises before any mutation."""
        parsed = []
        for price, size in levels:
            hash(price)
            # best bid/ask use max()/min(): reject prices that cannot be ordered against Decimals
            # (and NaN, whose comparison raises) before they can corrupt the book
            price < _ORDER_PROBE  # noqa: B015 - the comparison itself is the validation
            parsed.append((price, size, bool(size == 0)))
        return parsed

    @staticmethod
    def _apply_side(
        side: dict[Decimal, Decimal], levels: list[tuple[Decimal, Decimal, bool]]
    ) -> None:
        for price, size, delete in levels:
            if delete:
                side.pop(price, None)
            else:
                side[price] = size

    def candidate(self, update: OrderBookUpdateLike) -> TopOfBook | None:
        """Apply an update; return the top of book if it differs from the last EMITTED one.

        The caller must call ``mark_emitted`` once the quote was durably written. A reset
        (snapshot / gap) or an empty side forgets the last emitted top, so the first quote after
        either is always emitted.

        A gap carried by a bare delta (``gap_before`` without ``is_snapshot``) empties the book and
        pauses quoting: deltas are dropped until the next snapshot rebuilds the book. Every gap
        starts a new ``generation``, as does every applied snapshot and every update that leaves a
        side empty.
        """
        if update.is_snapshot:
            # parse first: a malformed snapshot must leave the book exactly as it was
            try:
                bids = self._parse_side(update.bids)
                asks = self._parse_side(update.asks)
            except Exception:
                if update.gap_before:  # the pre-gap levels are stale and must not stay live
                    self._clear()
                    self._awaiting_snapshot = True
                raise
            if self._awaiting_snapshot:
                logger.info(
                    "%s: snapshot received, resuming quotes (%d deltas dropped)",
                    self._name,
                    self._dropped,
                )
                self._awaiting_snapshot = False
                self._dropped = 0
            self._clear()
        elif update.gap_before:
            self._clear()
            if not self._awaiting_snapshot:
                logger.warning(
                    "%s: venue gap without snapshot, pausing quotes until the next snapshot",
                    self._name,
                )
                self._awaiting_snapshot = True
                self._dropped = 0
            self._dropped += 1
            return None
        elif self._awaiting_snapshot:
            self._dropped += 1
            return None
        else:
            bids = self._parse_side(update.bids)
            asks = self._parse_side(update.asks)
        self._apply_side(self._bids, bids)
        self._apply_side(self._asks, asks)
        if not self._bids or not self._asks:
            self._last = None
            self.generation += 1
            return None
        bid = max(self._bids)
        ask = min(self._asks)
        top = TopOfBook(bid, self._bids[bid], ask, self._asks[ask])
        return None if top == self._last else top

    def _clear(self) -> None:
        """Reset the book (snapshot or gap); the next top is a new observation."""
        self._bids.clear()
        self._asks.clear()
        self._last = None
        self.generation += 1

    def mark_emitted(self, top: TopOfBook) -> None:
        """Record that ``top`` was written."""
        self._last = top

    def forget_emitted(self) -> None:
        """Forget the last emitted top (its successor failed to land), so the next quote emits."""
        self._last = None

    def apply(self, update: OrderBookUpdateLike) -> TopOfBook | None:
        """``candidate`` + ``mark_emitted`` in one step (for callers that cannot fail to emit)."""
        top = self.candidate(update)
        if top is not None:
            self.mark_emitted(top)
        return top
