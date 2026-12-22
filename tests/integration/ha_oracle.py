"""Comparison used by test_ha_recovery.py: standard library only, so that tests/unit can show
it rejects a missing, changed or duplicated row without a stack."""
from collections import Counter


def differences(name, expected, actual, key):
    """Problems (empty list = none) between the `expected` rows and the `actual` rows of `name`.

    Rows are tuples; their first `key` fields identify a row and may appear only once in
    `actual`. A changed row is reported as missing (the right one) and unexpected (the wrong one).
    """
    if not expected:
        return [f"{name}: nothing to compare with, Kafka returned no message"]
    expected, actual = set(expected), Counter(actual)
    identities = Counter()
    for row, count in actual.items():
        identities[row[:key]] += count
    found = {
        "missing": expected - set(actual),
        "unexpected": set(actual) - expected,
        "duplicated": {identity for identity, count in identities.items() if count > 1},
    }
    return [f"{name}: {len(rows)} {kind}, e.g. {sorted(rows, key=str)[:3]}"
            for kind, rows in found.items() if rows]
