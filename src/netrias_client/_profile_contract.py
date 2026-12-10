"""Canonical descriptor contracts shared by generation and ranking."""
from __future__ import annotations

from .classify import DATA_TYPES, LEVELS

VOCABULARY_VERSION = '1.1.0'
SCHEMA_PROFILE_VERSION = '6.2.0'
INPUT_PROFILE_VERSION = '10.0.0'


def object_schema(properties: dict) -> dict:
    return {'type': 'object', 'properties': properties, 'required': list(properties), 'additionalProperties': False}


def strings(enum: list[str] | None = None) -> dict:
    item = {'type': 'string'}
    if enum is not None:
        item['enum'] = enum
    return {'type': 'array', 'items': item}


def category_names() -> dict[str, list[str]]:
    return {'levels': [row[0] for row in LEVELS.values()], 'data_types': [row[0] for row in DATA_TYPES.values()]}


def _evidenced(label: str, choices: list[str] | None = None) -> dict:
    term = {'type': 'string'} if choices is None else {'type': 'string', 'enum': choices}
    evidence = strings()
    evidence['minItems'] = 1
    return {'type': 'array', 'items': object_schema({label: term, 'evidence_columns': evidence})}


def profile_schema(kind: str, *, expected_contents: dict | None = None) -> dict:
    if kind == 'input':
        concepts = _evidenced('concept')
        concepts['maxItems'] = 20
        return object_schema({'contents': object_schema({key: _evidenced('category', names)
                                                       for key, names in category_names().items()}),
                              'other': _evidenced('description'), 'specific_concepts': concepts,
                              'summary': {'type': 'string'}})
    concepts = strings()
    concepts['maxItems'] = 20
    return object_schema({'contents': object_schema(_schema_category_arrays(expected_contents)),
                          'distinctive_concepts': concepts, 'summary': {'type': 'string'}})


def _schema_category_arrays(expected: dict | None) -> dict:
    arrays = {key: strings(values) for key, values in category_names().items()}
    if expected is not None:
        for key, values in expected.items():
            arrays[key] = strings(values or category_names()[key])
            arrays[key].update(minItems=len(values), maxItems=len(values))
    return arrays


def validate_profile(result: dict, kind: str, *, expected_contents: dict | None = None,
                     columns: list[str] | None = None) -> None:
    expected = profile_schema(kind)['required']
    if not isinstance(result, dict) or set(result) != set(expected):
        raise ValueError(f'{kind} profile must contain exactly {expected}')
    if kind == 'input':
        from ._file_evidence import validate_file_evidence
        validate_file_evidence(result, columns)
    else:
        _validate_schema_contents(result['contents'], expected_contents)
        validate_phrases(result['distinctive_concepts'], 'concepts', limit=20)
    if not isinstance(result['summary'], str) or not result['summary'].strip():
        raise ValueError('Profile summary must be nonempty')


def _validate_schema_contents(contents: dict, expected: dict | None) -> None:
    if not isinstance(contents, dict) or set(contents) != {'levels', 'data_types'}:
        raise ValueError('contents must contain levels and data_types')
    for key, names in category_names().items():
        _validate_categories(contents[key], names)
    if expected is not None and any(set(contents[key]) != set(expected[key]) for key in expected):
        raise ValueError('Schema contents must copy exactly the prepared category sets')


def _validate_categories(values: list, allowed: list) -> None:
    validate_phrases(values, 'categories')
    if any(value not in allowed for value in values):
        raise ValueError('Category names must match the shared vocabulary exactly')


def validate_phrases(values: list, label: str, *, limit: int | None = None) -> None:
    if not isinstance(values, list) or any(not isinstance(value, str) or not value.strip() for value in values):
        raise ValueError(f'{label} must be an array of nonempty strings')
    if len(set(values)) != len(values) or (limit is not None and len(values) > limit):
        raise ValueError(f'{label} must be unique and within the configured limit')


def input_categories(profile: dict) -> dict[str, list[str]]:
    return {key: [item['category'] for item in values] for key, values in profile['contents'].items()}


def input_concepts(profile: dict) -> list[str]:
    return [item['concept'] for item in profile['specific_concepts']]
