"""Match conflicting Bronze records to record numbers of their staged CSV (BAT-09, option A).

Pure Python. A conflicting record is identified by (source_file, ride_id, values).
Identical values are interchangeable, so they take the lowest unused numbers.
Any record that cannot be matched one-to-one fails the job: nothing is guessed.
"""
from collections import defaultdict
from typing import Dict, Hashable, List, Sequence, Tuple


class RowNumberError(ValueError):
    """A conflicting record does not match exactly one record of its staged CSV."""


Key = Tuple[str, str]  # (source_file, ride_id)


def assign_row_numbers(
    conflicts: Sequence[Tuple[Hashable, str, str, tuple]],
    located: Dict[Key, List[Tuple[int, tuple]]],
) -> Dict[Hashable, int]:
    """conflicts: (row_id, source_file, ride_id, values) for every conflicting Bronze record.
    located: (source_file, ride_id) -> [(record_number, values)] from the staged CSV.
    Returns row_id -> record_number.
    """
    pools: Dict[Key, Dict[tuple, List[int]]] = {}
    for key, records in located.items():
        pool: Dict[tuple, List[int]] = defaultdict(list)
        for number, values in records:
            pool[values].append(number)
        for numbers in pool.values():
            numbers.sort()
        pools[key] = pool

    result: Dict[Hashable, int] = {}
    for row_id, source_file, ride_id, values in conflicts:
        numbers = pools.get((source_file, ride_id), {}).get(values)
        if not numbers:
            raise RowNumberError(
                f"{source_file}: no record of ride_id {ride_id!r} matches the Bronze values; "
                f"the staged CSV differs from Bronze (rerun Bronze)"
            )
        result[row_id] = numbers.pop(0)

    unmatched = [
        (key, values, numbers)
        for key, pool in pools.items()
        for values, numbers in pool.items()
        if numbers
    ]
    if unmatched:
        key, values, numbers = unmatched[0]
        raise RowNumberError(
            f"{key[0]}: staged record {numbers} of ride_id {key[1]!r} has no Bronze row "
            f"(total unmatched: {len(unmatched)})"
        )
    return result
