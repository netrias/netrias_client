"""Exclusive model assignments, converted into the ranker's grouped file profile."""
from __future__ import annotations

from ._profile_contract import category_names, object_schema, profile_schema


def assignment_schema(columns: list[str]) -> dict:
    if len(set(columns)) != len(columns):
        raise ValueError('Input column headers must be unique for column assignments')
    names = category_names()
    dtype = {'type': ['string', 'null'], 'enum': names['data_types'] + [None]}
    assigned = object_schema({'level': {'type': 'string', 'enum': names['levels']},
                              'data_type': dtype, 'other_description': {'type': 'null'}})
    other = object_schema({'level': {'type': 'null'}, 'data_type': dtype,
                           'other_description': {'type': 'string', 'minLength': 1}})
    concepts = profile_schema('input')['properties']['specific_concepts']
    if columns:
        concepts['items']['properties']['evidence_columns']['items'] = {'$ref': '#/$defs/column_name'}
    schema = object_schema({
        'column_assignments': object_schema({name: {'$ref': '#/$defs/assignment'} for name in columns}),
        'specific_concepts': concepts, 'summary': {'type': 'string'},
    })
    schema['$defs'] = {'assignment': {'anyOf': [assigned, other]},
                       'column_name': {'type': 'string', **({'enum': columns} if columns else {})}}
    return schema


def grouped_profile(result: dict, columns: list[str]) -> dict:
    if not isinstance(result, dict) or set(result) != {'column_assignments', 'specific_concepts', 'summary'}:
        raise ValueError('Input generation must contain column_assignments, specific_concepts and summary')
    assignments = result['column_assignments']
    if not isinstance(assignments, dict) or set(assignments) != set(columns):
        raise ValueError('column_assignments must contain every exact supplied column name once')
    contents, other = {'levels': {}, 'data_types': {}}, {}
    for column in columns:
        entry = assignments[column]
        _validate_assignment(entry)
        _group_assignment(column, entry, contents, other)
    return {'contents': {key: [{'category': name, 'evidence_columns': refs} for name, refs in groups.items()]
                          for key, groups in contents.items()},
            'other': [{'description': name, 'evidence_columns': refs} for name, refs in other.items()],
            'specific_concepts': result['specific_concepts'], 'summary': result['summary']}


def _validate_assignment(entry: dict) -> None:
    if not isinstance(entry, dict) or set(entry) != {'level', 'data_type', 'other_description'}:
        raise ValueError('Each column needs single level, data_type and other_description fields')
    names = category_names()
    if entry['level'] not in names['levels'] + [None] or entry['data_type'] not in names['data_types'] + [None]:
        raise ValueError('Column level and data_type must be single canonical category names or null')
    _validate_other(entry)


def _validate_other(entry: dict) -> None:
    other = entry['other_description']
    if entry['level'] is None:
        if not isinstance(other, str) or not other.strip():
            raise ValueError('An unclassified column needs a nonempty other_description')
    elif other is not None:
        raise ValueError('A column with a level must have null other_description')


def _group_assignment(column: str, entry: dict, contents: dict, other: dict) -> None:
    if entry['level'] is None:
        other.setdefault(entry['other_description'], []).append(column)
    else:
        contents['levels'].setdefault(entry['level'], []).append(column)
    if entry['data_type'] is not None:
        contents['data_types'].setdefault(entry['data_type'], []).append(column)
