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


def test_gap_before_resets_sides() -> None:
    book = L1Book()
    book.apply(Update(bids=[(D("99"), D("1"))], asks=[(D("101"), D("2"))]))
    top = book.apply(Update(bids=[(D("90"), D("1"))], asks=[(D("95"), D("1"))], gap_before=True))
    assert top == TopOfBook(D("90"), D("1"), D("95"), D("1"))
