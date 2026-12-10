"""Validate canonical labels and explicit column references in file profiles."""
from __future__ import annotations

from ._profile_contract import category_names, validate_phrases


def validate_file_evidence(result: dict, columns: list[str] | None = None) -> None:
    contents = result['contents']
    if not isinstance(contents, dict) or set(contents) != {'levels', 'data_types'}:
        raise ValueError('contents must contain levels and data_types')
    grouped = {key: _validate_entries(contents[key], 'category', columns, choices=names)
               for key, names in category_names().items()}
    other = _validate_entries(result['other'], 'description', columns)
    _validate_entries(result['specific_concepts'], 'concept', columns, limit=20)
    _check_assignment(grouped, other, columns)


def _validate_entries(entries: list, label: str, columns: list[str] | None, *, choices: list | None = None,
                      limit: int | None = None) -> list[str]:
    if not isinstance(entries, list):
        raise ValueError(f'{label} entries must be an array')
    for entry in entries:
        _validate_entry(entry, label, columns, choices)
    validate_phrases([entry[label] for entry in entries], label, limit=limit)
    return [name for entry in entries for name in entry['evidence_columns']]


def _validate_entry(entry: dict, label: str, columns: list[str] | None, choices: list | None) -> None:
    if not isinstance(entry, dict) or set(entry) != {label, 'evidence_columns'}:
        raise ValueError(f'Each {label} entry must contain {label} and evidence_columns')
    if choices is not None and entry[label] not in choices:
        raise ValueError('Category names must match the shared vocabulary exactly')
    names = entry['evidence_columns']
    _validate_column_names(names, columns)


def _check_assignment(grouped: dict, other: list[str], columns: list[str] | None) -> None:
    _unique_assignments([grouped['levels'], grouped['data_types'], other])
    if set(grouped['levels']) & set(other):
        raise ValueError('other columns cannot also have a level assignment')
    covered = set(grouped['levels']) | set(other)
    if columns is not None and covered != set(columns):
        raise ValueError('Every supplied column must be assigned to a level or other')


def _unique_assignments(groups: list[list[str]]) -> None:
    if any(len(set(names)) != len(names) for names in groups):
        raise ValueError('A column can have only one level, at most one data type, and one other assignment')


def _validate_column_names(names: list, columns: list[str] | None) -> None:
    if not isinstance(names, list) or not names or any(not isinstance(name, str) for name in names):
        raise ValueError('evidence_columns must be a nonempty list of exact supplied column names')
    if len(set(names)) != len(names) or (columns is not None and not set(names) <= set(columns)):
        raise ValueError('evidence_columns must cite unique exact supplied column names')
