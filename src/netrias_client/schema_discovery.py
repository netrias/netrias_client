"""Input-file preparation for schema discovery."""
from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from ._tabular import read_tabular



@dataclass(frozen=True)
class InputColumnDescriptor:
    key: str
    name: str
    index: int
    data_type: str
    nonempty_count: int
    missing_count: int
    distinct_count: int
    sample_values: tuple[str, ...]
    sample_value_counts: tuple[int, ...]



@dataclass(frozen=True)
class InputDescriptor:
    filename: str
    source: str
    row_count: int
    columns: tuple[InputColumnDescriptor, ...]
    descriptor_version: int = 2



def non_null_values(values: Sequence[object]) -> list[str]:
    """Normalize cells; preserve reporting states such as Unknown/Not Reported."""
    return [str(value).strip() for value in values if _non_null(value)]



def _non_null(value: object) -> bool:
    if value is None:
        return False
    if isinstance(value, float) and not math.isfinite(value):
        return False
    return str(value).strip().lower() not in {"", "null", "nan", "nat"}



def _iso_date(value: str) -> bool:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:[T ].+)?", value):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True



def infer_input_type(values: Sequence[str]) -> str:
    """Conservative inference over all non-null cells; ISO dates/timestamps only."""
    if not values:
        return "string"
    if all(_iso_date(value) for value in values):
        return "date"
    if all(re.fullmatch(r"[+-]?\d+", value) for value in values):
        return "int"
    return _number_type(values)



def _number_type(values: Sequence[str]) -> str:
    try:
        numbers = [float(value) for value in values]
    except ValueError:
        return "string"
    return "float" if all(math.isfinite(value) for value in numbers) else "string"



def build_input_descriptor(path: Path, *, sample_limit: int = 12) -> InputDescriptor:
    """Profile every i/p col by position; retain frequent distinct sample values.

Null cells, blanks, and textual null/NaN/NaT markers count as missing. Reporting
states such as Unknown and Not Reported remain values. No purpose is invented.
"""
    if sample_limit < 1:
        raise ValueError("sample_limit must be positive")
    dataset = read_tabular(path)
    columns = []
    for col in dataset.columns:
        values = non_null_values([row[col.index] for row in dataset.rows])
        counts = Counter(values)
        columns.append(InputColumnDescriptor(
            col.key, col.header, col.index, infer_input_type(values), len(values),
            len(dataset.rows) - len(values), len(counts),
            tuple(value for value, _ in counts.most_common(sample_limit)),
            tuple(count for _, count in counts.most_common(sample_limit)),
        ))
    return InputDescriptor(path.name, str(path), len(dataset.rows), tuple(columns))


