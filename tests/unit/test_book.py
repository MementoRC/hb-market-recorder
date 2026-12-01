import logging

import pytest

from market_recorder.book import L1Book, TopOfBook
from market_recorder.gateway import (
    MarketDataGatewayLike,
    OrderBookUpdateLike,
    TradeEventLike,
)
from tests.unit.fakes import D, FakeGateway, Trade, Update


def test_fakes_satisfy_protocols() -> None:
    assert isinstance(Update(), OrderBookUpdateLike)
    assert isinstance(Trade(), TradeEventLike)
    assert isinstance(FakeGateway(), MarketDataGatewayLike)


def test_emits_only_when_both_sides_present() -> None:
    book = L1Book()
    assert book.apply(Update(bids=[(D("99"), D("1"))])) is None
    top = book.apply(Update(asks=[(D("101"), D("2"))]))
    assert top == TopOfBook(D("99"), D("1"), D("101"), D("2"))


def test_suppresses_unchanged_top() -> None:
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("2"))]))
    # deeper levels do not change the top
    assert book.apply(Update(bids=[(D("98"), D("5"))], asks=[(D("102"), D("5"))])) is None
    # same size again: no change
    assert book.apply(Update(bids=[(D("99"), D("1"))])) is None
    # size change at the top is a change
    top = book.apply(Update(bids=[(D("99"), D("3"))]))
    assert top is not None
    assert top.bid_size == D("3")


def test_zero_size_deletes_level_and_promotes_next() -> None:
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1")), (D("98"), D("4"))], asks=[(D("101"), D("2"))]))
    top = book.apply(Update(bids=[(D("99"), D("0"))]))
    assert top == TopOfBook(D("98"), D("4"), D("101"), D("2"))
    # deleting a level that is not there is harmless
    assert book.apply(Update(bids=[(D("50"), D("0"))])) is None


def test_emptied_side_emits_nothing() -> None:
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("2"))]))
    assert book.apply(Update(asks=[(D("101"), D("0"))])) is None


def test_snapshot_resets_sides() -> None:
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1")), (D("98"), D("1"))], asks=[(D("101"), D("2"))]))
    top = book.apply(Update(bids=[(D("97"), D("1"))], asks=[(D("103"), D("1"))], is_snapshot=True))
    assert top == TopOfBook(D("97"), D("1"), D("103"), D("1"))


def test_gap_with_snapshot_resets_sides() -> None:
    """Kraken-style reconnect: gap_before + is_snapshot rebuilds and quotes immediately."""
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("2"))]))
    top = book.apply(
        Update(
            bids=[(D("90"), D("1"))],
            asks=[(D("95"), D("1"))],
            gap_before=True,
            is_snapshot=True,
        )
    )
    assert top == TopOfBook(D("90"), D("1"), D("95"), D("1"))


def test_gap_on_bare_delta_pauses_until_snapshot(caplog: pytest.LogCaptureFixture) -> None:
    book = L1Book("BTC-USD")
    book.apply(Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("2"))]))
    with caplog.at_level(logging.INFO):
        # gap carried by a bare delta: no quote from the partial update
        partial = Update(bids=[(D("98"), D("1"))], asks=[(D("97"), D("1"))], gap_before=True)
        assert book.apply(partial) is None
        # a second gap while waiting does not log again
        assert book.apply(Update(bids=[(D("98"), D("1"))], gap_before=True)) is None
        # following deltas are dropped
        assert book.apply(Update(bids=[(D("99"), D("5"))], asks=[(D("101"), D("5"))])) is None
        assert book.apply(Update(bids=[(D("99"), D("6"))])) is None
        resync = Update(bids=[(D("100"), D("1"))], asks=[(D("102"), D("3"))], is_snapshot=True)
        top = book.apply(resync)
    assert top == TopOfBook(D("100"), D("1"), D("102"), D("3"))
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "BTC-USD" in warnings[0].getMessage()
    infos = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert infos == ["BTC-USD: snapshot received, resuming quotes (4 deltas dropped)"]
    # normal operation resumed
    assert book.apply(Update(bids=[(D("100"), D("2"))])) is not None
