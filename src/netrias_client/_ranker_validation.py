"""Validate complete per-schema ranks and finite confidence scores."""
from __future__ import annotations

import math


def validate(out: dict, labels: dict) -> list[str]:
    if not isinstance(out, dict) or set(out) != {'assessments'}:
        return ['Output must contain exactly assessments']
    assessments = out['assessments']
    if not isinstance(assessments, dict) or set(assessments) != set(labels):
        return ['assessments must contain every supplied model key exactly once']
    return _validate_entries(assessments, len(labels))


def _validate_entries(assessments, count):
    problems = [error for label, row in assessments.items() for error in _row_problems(label, row, count)]
    if problems:
        return problems
    ranks = [row['rank'] for row in assessments.values()]
    if set(ranks) != set(range(1, count + 1)):
        return ['Ranks must cover 1 through the model count exactly once']
    return []


def _row_problems(label, row, count):
    if not isinstance(row, dict) or set(row) != {'rank', 'confidence'}:
        return [f'{label}: return exactly rank and confidence']
    errors = []
    if type(row['rank']) is not int or not 1 <= row['rank'] <= count:
        errors.append(f'{label}: rank must be an integer from 1 to {count}')
    if not _confidence(row['confidence']):
        errors.append(f'{label}: confidence must be a finite number from 0 to 1')
    return errors


def _confidence(value):
    return type(value) in (int, float) and math.isfinite(value) and 0 <= value <= 1
