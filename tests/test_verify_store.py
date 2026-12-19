"""The store check: identities, fingerprints and the comparison."""

from __future__ import annotations

from pmrt.verify_store import IDENTITY, IDENTITY_SQL, MASK, Expected, compare, fingerprint


def test_every_table_has_an_identity_on_both_sides():
    assert set(IDENTITY) == set(IDENTITY_SQL)


def test_identities_match_how_clickhouse_stores_missing_values():
    # A null in a non-nullable column is stored as its default (0 or ""), so the
    # identity on the Python side must use the same defaults.
    row = {"asset_id": "a", "ts": None, "epoch": None, "seq": None}
    assert IDENTITY["pm.tob"](row) == "a|0||0"
    assert IDENTITY["pm.tob"]({"asset_id": "a", "ts": 5, "epoch": "e", "seq": 7}) == "a|5|e|7"


def test_fingerprints_count_each_row_once_and_wrap_at_64_bits():
    expected = Expected()
    tob = {"asset_id": "a", "ts": 1, "epoch": "e", "seq": 1, "market": "m"}
    expected("tob", tob)
    expected("tob", dict(tob))  # the same row again: a late rewrite or a replay
    expected("tob", {**tob, "seq": 2})
    tables = expected.tables()
    assert tables["pm.tob"]["rows"] == 2
    assert tables["pm.tob"]["fingerprint"] == (fingerprint("a|1|e|1") + fingerprint("a|1|e|2")) & MASK
    assert tables["pm.trades"] == {"rows": 0, "fingerprint": 0}


def test_compare_flags_a_missing_row_and_a_swapped_one():
    want = {"pm.tob": {"rows": 2, "fingerprint": 10}}
    same = {t: {"rows": 0, "fingerprint": 0} for t in IDENTITY_SQL} | {
        "pm.tob": {"rows": 2, "fingerprint": 10}
    }
    assert compare(want, same)["ok"]
    missing = same | {"pm.tob": {"rows": 1, "fingerprint": 4}}
    assert compare(want, missing)["tables"]["pm.tob"]["missing_or_extra"] == -1
    swapped = same | {"pm.tob": {"rows": 2, "fingerprint": 11}}  # same count, a different row
    assert not compare(want, swapped)["ok"]
