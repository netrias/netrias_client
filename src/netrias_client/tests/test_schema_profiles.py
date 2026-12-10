"""Contrastive property extraction, canonical profiles, and ranking integration."""
import copy
import json
from pathlib import Path

import httpx
import pytest
from openai import OpenAI

from netrias_client.classify import validate
from netrias_client.schema_profiles import (
    catalog_properties, classify_nodes, prepare_schema, render_schema_input, schema_messages,
)
from netrias_client.descriptor_generation import (
    OpenAIDescriptorModel, build_descriptor_messages, descriptor_output_schema, parse_descriptor_response,
)
from netrias_client._profile_contract import validate_profile


def cde(name, nodes, values=None):
    return {'cde_key': name, 'cde_id': 1, 'values': values or [], 'node_relations': [
        {'node_name': node, 'description': f'{name} in {node}'} for node in nodes]}


def model(key, properties):
    return {'data_model_key': key, 'external_version_number': '1', 'nodes': ['sample', 'diagnosis'], 'cdes': properties}


def preparation():
    first = model('first', [cde('shared', ['sample']), cde('marker', ['sample', 'diagnosis'], list(range(12)))])
    second = model('second', [cde(' SHARED ', ['diagnosis'])])
    return prepare_schema(first, [first, second])


def profile(kind='schema'):
    result = {'contents': {'levels': ['Diagnosis, staging and pathology', 'Biospecimens'], 'data_types': []},
              'distinctive_concepts': ['Tumor marker'], 'summary': 'Diagnostic classification and specimen context.'}
    if kind == 'input':
        result['contents'] = {'levels': [
            {'category': 'Diagnosis, staging and pathology', 'evidence_columns': ['primary_diagnosis']},
            {'category': 'Biospecimens', 'evidence_columns': ['sample_type']},
            {'category': 'Clinical laboratory and molecular test results', 'evidence_columns': ['tumor_marker']}], 'data_types': []}
        result['specific_concepts'] = [{'concept': result.pop('distinctive_concepts')[0], 'evidence_columns': ['tumor_marker']}]
        result['other'] = []
    return result


def test_real_catalog_and_prompt_share_one_complete_vocabulary():
    path = Path(__file__).resolve().parents[3] / 'examples/data/standards_data.json'
    result = validate(path)
    assert result['schemas'] == 14 and result['distinct_nodes'] == 276
    assert result['unused_mappings'] == []


def test_unknown_node_stops_preparation():
    with pytest.raises(ValueError, match='Unmapped nodes'):
        classify_nodes(['new_unmapped_node'])


def test_properties_count_once_per_schema_and_use_full_catalog():
    first = model('a', [cde('shared', ['sample']), cde('shared', ['diagnosis']), cde('unique', ['sample'])])
    second = model('b', [cde(' Shared ', ['sample'])])
    owners = catalog_properties([first, second])
    assert owners['shared'] == {'a', 'b'}
    result = prepare_schema(first, [first, second])
    assert [item['name'] for item in result['distinctive_properties']] == ['unique']


def test_distinctive_property_node_memberships_and_six_values():
    data = preparation()
    assert len(data['distinctive_properties']) == 1
    fact = data['distinctive_properties'][0]
    assert fact['nodes'] == ['diagnosis', 'sample']
    assert fact['values'] == [str(i) for i in range(6)]
    text = render_schema_input(data)
    assert text.count('- marker —') == 1
    assert 'other nodes: sample' in text
    assert '- shared —' not in text
    assert 'No source definition' in text


def test_schema_instructions_and_data_are_separate_and_do_not_mutate_source():
    data = preparation()
    original = copy.deepcopy(data)
    developer, user = schema_messages(data)
    assert developer['role'] == 'developer' and user['role'] == 'user'
    assert '{schema_input}' not in developer['content']
    assert user['content'].startswith('DATA MODEL\nCONTENTS')
    assert data == original
    assert 'OUTPUT' in developer['content']
    assert 'definitions and examples' in developer['content']


def test_yaml_descriptions_and_missing_version_fallback(tmp_path):
    first = model('a', [])
    path = tmp_path / 'model.yml'
    path.write_text('Nodes:\n  sample:\n    Desc: Tissue specimens\n  diagnosis: {}\n')
    data = prepare_schema(first, [first], model_path=path)
    assert data['nodes'][0]['description'] == 'Tissue specimens'
    assert data['nodes'][1]['description'] is None
    assert data['warnings'] and data['version'] == '1'
    path.write_text('Version: 2\nNodes: {}\n')
    with pytest.raises(ValueError, match='differs'):
        prepare_schema(first, [first], model_path=path)
    assert prepare_schema(first, [first], model_path=path, allow_mismatch=True)['warnings']


def test_schema_profile_exact_contents_and_empty_distinctives():
    data = preparation()
    output = {**profile(), 'contents': data['contents']}
    assert parse_descriptor_response(json.dumps(output), data, 'schema') == output
    bad = copy.deepcopy(output)
    bad['contents']['levels'].pop()
    with pytest.raises(ValueError, match='prepared category sets'):
        parse_descriptor_response(json.dumps(bad), data, 'schema')
    data['distinctive_properties'] = []
    with pytest.raises(ValueError, match='must be empty'):
        parse_descriptor_response(json.dumps(output), data, 'schema')
    output['distinctive_concepts'] = []
    parse_descriptor_response(json.dumps(output), data, 'schema')


@pytest.mark.parametrize('change', ['invented_category', 'duplicate', 'extra_field', 'too_many_concepts'])
def test_profile_rejects_invalid_vocabulary_or_shape(change):
    result = profile()
    if change == 'invented_category':
        result['contents']['levels'] = ['Clinical data']
    elif change == 'duplicate':
        result['contents']['levels'] *= 2
    elif change == 'extra_field':
        result['areas'] = []
    else:
        result['distinctive_concepts'] = [str(i) for i in range(21)]
    with pytest.raises(ValueError):
        validate_profile(result, 'schema')


@pytest.mark.parametrize('kind', ['input', 'schema'])
def test_current_generation_sdk_returns_and_validates_profile(kind):
    data = (preparation() if kind == 'schema' else {'filename': 'study.csv', 'columns': [
        {'name': 'primary_diagnosis'}, {'name': 'sample_type'}, {'name': 'tumor_marker'}]})
    output = profile(kind)
    from netrias_client.tests.test_file_profiles import model_output
    generated = model_output(output) if kind == 'input' else output
    def respond(request):
        body = json.loads(request.content)
        contract = body['text']['format']
        assert contract['strict'] is True
        assert set(contract['schema']['required']) == set(generated)
        levels = (contract['schema']['$defs']['assignment']['anyOf'][0]['properties']['level']['enum'] if kind == 'input'
                  else contract['schema']['properties']['contents']['properties']['levels']['items']['enum'])
        assert 'Biospecimens' in levels and 'Clinical data' not in levels
        return httpx.Response(200, json={
            'id': 'resp_generation', 'object': 'response', 'created_at': 1, 'model': 'gpt-5-mini', 'status': 'completed',
            'output': [{'type': 'message', 'id': 'msg_generation', 'role': 'assistant', 'status': 'completed',
                        'content': [{'type': 'output_text', 'text': json.dumps(generated), 'annotations': []}]}],
            'usage': {'input_tokens': 100, 'output_tokens': 20, 'total_tokens': 120}})
    with OpenAI(api_key='test-only', http_client=httpx.Client(transport=httpx.MockTransport(respond))) as client:
        runner = OpenAIDescriptorModel(client=client)
        raw = runner.generate(build_descriptor_messages(data, kind), kind, expected_contents=data.get('contents'),
                              expected_columns=[c['name'] for c in data['columns']] if kind == 'input' else None)
        assert parse_descriptor_response(raw, data, kind) == output


def test_schema_response_contract_limits_labels_and_lengths_to_prepared_contents():
    from netrias_client._profile_contract import profile_schema
    expected = preparation()['contents']
    contract = profile_schema('schema', expected_contents=expected)['properties']['contents']['properties']
    for key, values in expected.items():
        assert contract[key]['minItems'] == contract[key]['maxItems'] == len(values)
        if values:
            assert contract[key]['items']['enum'] == values
    output = {**profile(), 'contents': {key: list(reversed(values)) for key, values in expected.items()}}
    parse_descriptor_response(json.dumps(output), preparation(), 'schema')
