"""Current file prompt, column grounding, and exclusive assignments."""
import copy
import json

import pytest

from netrias_client.classify import prompt_categories_match, validate
from netrias_client.file_profiles import file_payload, file_prompt
from netrias_client.descriptor_generation import build_descriptor_messages, descriptor_prompt_version, parse_descriptor_response


def source():
    return {'filename': 'study.csv', 'row_count': 10, 'columns': [
        {'name': 'diagnosis', 'data_type': 'string', 'sample_values': ['Adenocarcinoma']},
        {'name': 'site', 'data_type': 'string', 'sample_values': ['Lung']},
        {'name': 'id', 'data_type': 'int', 'sample_values': ['1', '2']}]}


def output():
    return {'contents': {'levels': [
        {'category': 'Diagnosis, staging and pathology', 'evidence_columns': ['diagnosis']},
        {'category': 'Biospecimens', 'evidence_columns': ['site']}], 'data_types': []},
        'other': [{'description': 'Identifier of unspecified role', 'evidence_columns': ['id']}],
        'specific_concepts': [{'concept': 'Reported diagnostic classification', 'evidence_columns': ['diagnosis']},
                              {'concept': 'Anatomical site', 'evidence_columns': ['site']}],
        'summary': 'Reported diagnostic classifications and anatomical sites, with identifiers of unspecified role.'}


def parse(result):
    from netrias_client._profile_contract import validate_profile
    validate_profile(result, 'input', columns=[c['name'] for c in source()['columns']])
    return result


def model_output(profile=None):  # noqa: C901 - translate grouped fixtures into model assignments
    profile = profile or output()
    assignments = {}
    for entry in profile['contents']['levels']:
        for column in entry['evidence_columns']:
            assignments[column] = {'level': entry['category'], 'data_type': None, 'other_description': None}
    for entry in profile['other']:
        for column in entry['evidence_columns']:
            assignments[column] = {'level': None, 'data_type': None, 'other_description': entry['description']}
    for entry in profile['contents']['data_types']:
        for column in entry['evidence_columns']:
            assignments[column]['data_type'] = entry['category']
    return {'column_assignments': assignments, 'specific_concepts': profile['specific_concepts'], 'summary': profile['summary']}


def test_column_assignments_convert_without_changing_evidence_or_source():
    generated = model_output()
    original = copy.deepcopy(generated)
    assert parse_descriptor_response(json.dumps(generated), source(), 'input') == output()
    assert generated == original


def test_assignment_contract_requires_each_actual_column_and_exclusive_branches():
    from netrias_client._column_assignments import assignment_schema
    columns = [c['name'] for c in source()['columns']]
    schema = assignment_schema(columns)
    assignments = schema['properties']['column_assignments']
    assert assignments['required'] == columns and assignments['additionalProperties'] is False
    assigned, other = schema['$defs']['assignment']['anyOf']
    assert assigned['properties']['other_description'] == {'type': 'null'}
    assert other['properties']['level'] == {'type': 'null'}
    assert 'array' not in assigned['properties']['data_type']['type']
    with pytest.raises(ValueError, match='unique'):
        assignment_schema(['same', 'same'])


@pytest.mark.parametrize('defect', ['missing_column', 'invented_column', 'multiple_levels', 'multiple_types', 'level_and_other'])
def test_exclusive_assignments_reject_invalid_model_output(defect):  # noqa: C901 - explicit malformed assignments
    generated = model_output()
    assignments = generated['column_assignments']
    if defect == 'missing_column':
        assignments.pop('site')
    elif defect == 'invented_column':
        assignments['invented'] = assignments.pop('site')
    elif defect == 'multiple_levels':
        assignments['site']['level'] = ['Biospecimens', 'Assay and experiment metadata']
    elif defect == 'multiple_types':
        assignments['site']['data_type'] = ['Proteomics', 'Transcriptomics']
    else:
        assignments['site']['other_description'] = 'Also unclassified'
    with pytest.raises(ValueError):
        parse_descriptor_response(json.dumps(generated), source(), 'input')


def test_compact_payload_caps_unique_nonempty_values_without_mutation():
    data = source()
    data['columns'][0].update(sample_values=[None, '', 'nan', 'a', 'a', 'b', 'c', 'd', 'e', 'f', 'g'], counts=[99])
    original = copy.deepcopy(data)
    payload = file_payload(data)
    assert set(payload) == {'filename', 'columns'}
    assert payload['columns'][0] == {'name': 'diagnosis', 'data_type': 'string', 'sample_values': list('abcdef')}
    assert data == original


@pytest.mark.parametrize(('samples', 'expected'), [(['1', '2'], 'int'), (['1.2', '3'], 'float'),
                                                 (['2026-01-01'], 'date'), (['Unknown'], 'string')])
def test_missing_types_are_inferred(samples, expected):
    data = {'filename': 'x.csv', 'columns': [{'name': 'x', 'sample_values': samples}]}
    assert file_payload(data)['columns'][0]['data_type'] == expected


def test_prompt_is_packaged_supplied_text_with_separate_user_evidence():
    developer, user = build_descriptor_messages(source(), 'input')
    assert prompt_categories_match(developer['content'])
    assert '{file_profile}' not in developer['content']
    assert json.loads(user['content'].removeprefix('FILE PROFILE\n')) == file_payload(source())
    assert 'never combine separate columns' in developer['content']
    assert 'other' in developer['content'] and 'up to 6 independent' in developer['content']
    assert descriptor_prompt_version('input') == '10.0.0'
    assert file_prompt().count('{file_profile}') == 1


def test_valid_evidenced_profile_matches_prompt_exactly():
    result = output()
    assert parse(result) == result
    assert set(result) == {'contents', 'other', 'specific_concepts', 'summary'}


@pytest.mark.parametrize('section', ['levels', 'data_types', 'other', 'specific_concepts'])
def test_every_reference_is_checked_against_actual_columns(section):
    result = output()
    if section == 'data_types':
        result['contents'][section] = [{'category': 'Variants and mutations', 'evidence_columns': ['invented']}]
    elif section == 'levels':
        result['contents'][section][0]['evidence_columns'] = ['invented']
    else:
        result[section][0]['evidence_columns'] = ['invented']
    with pytest.raises(ValueError, match='exact supplied column names'):
        parse(result)


@pytest.mark.parametrize('defect', ['unknown_category', 'duplicate_level', 'duplicate_type', 'missing_column',
                                  'other_overlap', 'empty_evidence', 'extra_field', 'too_many_concepts'])
def test_invalid_assignments_and_contract_rejected(defect):  # noqa: C901 - explicit malformed model outputs
    result = output()
    if defect == 'unknown_category':
        result['contents']['levels'][0]['category'] = 'Clinical data'
    elif defect == 'duplicate_level':
        result['contents']['levels'][1]['evidence_columns'].append('diagnosis')
    elif defect == 'duplicate_type':
        result['contents']['data_types'] = [
            {'category': name, 'evidence_columns': ['diagnosis']} for name in ['Variants and mutations', 'Transcriptomics']]
    elif defect == 'missing_column':
        result['other'] = []
    elif defect == 'other_overlap':
        result['other'][0]['evidence_columns'].append('diagnosis')
    elif defect == 'empty_evidence':
        result['specific_concepts'][0]['evidence_columns'] = []
    elif defect == 'extra_field':
        result['areas'] = []
    else:
        result['specific_concepts'] = [{'concept': str(i), 'evidence_columns': ['diagnosis']} for i in range(21)]
    with pytest.raises(ValueError):
        parse(result)


def test_classifier_checks_every_prompt_and_missing_files(tmp_path):
    from pathlib import Path
    standards = Path(__file__).resolve().parents[3] / 'examples/data/standards_data.json'
    bad = tmp_path / 'bad.txt'
    bad.write_text('wrong vocabulary')
    with pytest.raises(ValueError, match='differs from classify'):
        validate(standards, [bad])
    with pytest.raises(FileNotFoundError):
        validate(standards, [tmp_path / 'missing.txt'])


@pytest.mark.parametrize('text', ['not json', '[]', 'null'])
def test_non_profile_outputs_are_rejected(text):
    with pytest.raises(ValueError):
        parse_descriptor_response(text, source(), 'input')


def test_blank_header_can_be_cited_exactly_under_other():
    data, result = source(), output()
    data['columns'][-1]['name'] = ''
    result['other'][0]['evidence_columns'] = ['']
    assert parse_descriptor_response(json.dumps(model_output(result)), data, 'input') == result
