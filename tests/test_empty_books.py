"""What counts as priced 40-50%, as a wide book and as one in which nobody bids."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("empty_books", ROOT / "scripts/empty_books.py")
empty_books = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(empty_books)


def seen(match, bid, ask):
    book = empty_books.Book("t")
    book.load([{"price": bid, "size": "5"}] if bid else [], [{"price": ask, "size": "5"}] if ask else [])
    return match, 6.0, book


def test_an_empty_side_counts_as_nothing_or_a_dollar():
    found = empty_books.count(
        [
            seen("a", None, "0.97"),  # 48.5%, 97 cents wide, nobody bids
            seen("a", "0.10", "0.80"),  # 45%, 70 cents wide
            seen("a", "0.42", "0.52"),  # 47%, 10 cents wide: not wider than that
            seen("b", "0.40", "0.40"),  # 40%: from there ...
            seen("b", "0.49", "0.51"),  # 50%: ... up to here
            seen("b", None, "0.30"),  # 15%
            seen("b", "0.02", None),  # 51%
            seen("c", None, None),  # no price at all
        ]
    )
    assert found == {
        "matches": 3,
        "markets": 8,
        "priced_40_to_50": 4,
        "of_those_wider_than_10_cents": 2,
        "of_those_nobody_bids": 1,
    }


def test_nothing_listed_is_nothing_counted():
    assert set(empty_books.count([]).values()) == {0}
