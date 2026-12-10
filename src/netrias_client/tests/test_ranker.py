"""Direct model ranks/confidence, complete keyed outputs, parallel execution and artifacts."""
import copy
import csv
import importlib.util
import json
from pathlib import Path
from threading import Barrier, Lock
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from openai import OpenAI

from netrias_client import ranker
from netrias_client._ranker_api import OpenAIRanker, model_messages, _unique_keys
from netrias_client._comparison_artifacts import latest_input
from netrias_client._profile_contract import INPUT_PROFILE_VERSION, SCHEMA_PROFILE_VERSION


def file_profile():
    return {'contents': {'levels': [{'category': 'Diagnosis, staging and pathology', 'evidence_columns': ['mutation']}],
                         'data_types': [{'category': 'Variants and mutations', 'evidence_columns': ['mutation']}]},
            'specific_concepts': [{'concept': 'Tumor mutation', 'evidence_columns': ['mutation']}],
            'other': [], 'summary': 'Reported tumor mutation results.'}


def schema_profiles():
    return {'best@1': {'contents': {'levels': ['Diagnosis, staging and pathology'], 'data_types': ['Variants and mutations']},
                       'distinctive_concepts': ['Tumor mutation calls'], 'summary': 'Mutation calling results.'},
            'middle@1': {'contents': {'levels': ['Diagnosis, staging and pathology'], 'data_types': ['Variants and mutations']},
                         'distinctive_concepts': [], 'summary': 'Genomic variant reports.'},
            'last@1': {'contents': {'levels': ['Diagnosis, staging and pathology'], 'data_types': ['Proteomics']},
                       'distinctive_concepts': ['Protein abundance'], 'summary': 'Protein measurements with clinical context.'}}


def result_for(labels, best='best@1'):
    order = [best, *[name for name in schema_profiles() if name != best]]
    reverse = {name: label for label, name in labels.items()}
    return {'assessments': {reverse[name]: {'rank': i, 'confidence': round(1 - i * 0.2, 2)}
                            for i, name in enumerate(order, 1)}}


def plans():
    return ranker.build_orders(file_profile(), schema_profiles())


def test_prompt_preserves_data_hides_identifiers_and_separates_evidence():
    source = file_profile()
    source['summary'] = 'Literal {schema_descriptions} data.'
    prompt, labels = ranker.build_prompt(source, schema_profiles(), 1)
    assert set(labels.values()) == set(schema_profiles())
    assert all(name not in prompt for name in schema_profiles())
    assert 'evidence_columns' not in prompt
    assert 'Literal {schema_descriptions} data.' in prompt
    messages = model_messages(prompt)
    assert [m['role'] for m in messages] == ['developer', 'user']
    assert 'Literal {schema_descriptions}' not in messages[0]['content']
    assert 'DATA MODELS' in messages[1]['content']
    assert json.loads(ranker._file_block(source))['summary'] == source['summary']


def test_both_orders_are_distinct_and_reproducible():
    prepared = ranker.build_orders(file_profile(), schema_profiles(), seeds=(1, 1))
    assert prepared[0][1] != prepared[1][1]
    assert prepared == ranker.build_orders(file_profile(), schema_profiles(), seeds=(1, 1))


def test_contract_requires_each_model_with_only_rank_and_confidence():
    labels = plans()[0][1]
    schema = ranker.response_format(labels)['json_schema']['schema']
    assert schema['required'] == ['assessments'] and schema['additionalProperties'] is False
    entries = schema['properties']['assessments']
    assert entries['required'] == list(labels) and entries['additionalProperties'] is False
    for item in entries['properties'].values():
        assert item['required'] == ['rank', 'confidence'] and item['additionalProperties'] is False
        assert item['properties']['rank'] == {'type': 'integer', 'minimum': 1, 'maximum': len(labels)}
        assert item['properties']['confidence'] == {'type': 'number', 'minimum': 0, 'maximum': 1}


def test_model_ranks_and_confidence_are_preserved_without_mutation_or_auto_acceptance():
    responses = [result_for(labels, best='last@1') for _, labels in plans()]
    original = copy.deepcopy(responses)
    callback = Mock(side_effect=responses)
    result = ranker.rank(file_profile(), schema_profiles(), callback)
    assert result['agreement'] == {'same_top': True, 'top_per_run': ['last@1', 'last@1']}
    assert 'decision' not in result and 'not_calibrated' in result['confidence_meaning']
    assert responses == original and callback.call_count == 2
    for run in result['runs']:
        assert run['ranking'][0] == {'schema': 'last@1', 'rank': 1, 'confidence': 0.8}
        assert all(set(row) == {'schema', 'rank', 'confidence'} for row in run['ranking'])


def test_disagreement_is_reported_without_forcing_a_winner():
    first, second = plans()
    callback = Mock(side_effect=[result_for(first[1]), result_for(second[1], best='middle@1')])
    result = ranker.rank(file_profile(), schema_profiles(), callback)
    assert result['agreement'] == {'same_top': False, 'top_per_run': ['best@1', 'middle@1']}


def test_parallel_orders_overlap_and_keep_seed_order():
    barrier = Barrier(2)
    prepared = plans()
    results = {prompt: result_for(labels) for prompt, labels in prepared}
    def callback(prompt, contract):
        barrier.wait(timeout=3)
        return results[prompt]
    out = ranker.rank(file_profile(), schema_profiles(), callback, parallel=True)
    assert [run['label_to_schema'] for run in out['runs']] == [labels for _, labels in prepared]


def test_invalid_output_retries_are_bounded_and_can_recover():
    first, second = plans()
    bad = result_for(first[1])
    bad['assessments'].pop(next(iter(first[1])))
    callback = Mock(side_effect=[bad, result_for(first[1]), result_for(second[1])])
    ranker.rank(file_profile(), schema_profiles(), callback)
    assert callback.call_count == 3
    assert 'VALIDATION CORRECTION' in callback.call_args_list[1].args[0]
    callback = Mock(return_value=bad)
    with pytest.raises(ValueError, match='failed validation'):
        ranker.rank(file_profile(), schema_profiles(), callback)
    assert callback.call_count == 2


@pytest.mark.parametrize('confidence', [-0.1, 1.01, True, None, '0.9', float('nan'), float('inf')])
def test_invalid_confidence_rejected(confidence):
    labels = plans()[0][1]
    result = result_for(labels)
    next(iter(result['assessments'].values()))['confidence'] = confidence
    assert ranker.validate(result, labels)


@pytest.mark.parametrize('value', [0, 4, 1.5, True, '1', None])
def test_invalid_rank_rejected(value):
    labels = plans()[0][1]
    result = result_for(labels)
    next(iter(result['assessments'].values()))['rank'] = value
    assert ranker.validate(result, labels)


@pytest.mark.parametrize('defect', ['missing', 'extra', 'duplicate_rank', 'extra_field', 'old_fit_output'])
def test_incomplete_or_legacy_outputs_rejected(defect):  # noqa: C901 - explicit malformed outputs
    labels = plans()[0][1]
    result = result_for(labels)
    entries = result['assessments']
    if defect == 'missing':
        entries.pop(next(iter(labels)))
    elif defect == 'extra':
        entries['S99'] = {'rank': 4, 'confidence': 0.1}
    elif defect == 'duplicate_rank':
        for row in entries.values():
            row['rank'] = 1
    elif defect == 'extra_field':
        next(iter(entries.values()))['reason'] = 'extra'
    else:
        next(iter(entries.values()))['fit'] = 'strong'
    assert ranker.validate(result, labels)


@pytest.mark.parametrize('raw', [{}, [], None, {'assessments': []}])
def test_malformed_outputs_rejected(raw):
    assert ranker.validate(raw, plans()[0][1])


def test_duplicate_json_keys_are_not_silently_overwritten():
    with pytest.raises(ValueError, match='Duplicate JSON key'):
        json.loads('{"assessments":{"S1":{},"S1":{}}}', object_pairs_hook=_unique_keys)


@pytest.mark.parametrize('value', [0, 1, 0.5])
def test_confidence_boundaries_are_valid(value):
    labels = plans()[0][1]
    result = result_for(labels)
    for row in result['assessments'].values():
        row['confidence'] = value
    assert ranker.validate(result, labels) == []


@pytest.mark.parametrize('outcome', ['completed', 'incomplete', 'refusal'])
def test_api_contract_without_output_archives(tmp_path, outcome):
    prompt, labels = plans()[0]
    out = result_for(labels)
    def respond(request):
        body = json.loads(request.content)
        assert body['model'] == 'gpt-6-astra' and body['store'] is False
        assert body['text']['format']['strict']
        assert body['text']['format']['schema']['properties']['assessments']['required'] == list(labels)
        assert all(name not in json.dumps(body) for name in schema_profiles())
        content = {'type': 'output_text', 'text': json.dumps(out), 'annotations': []}
        if outcome == 'refusal':
            content = {'type': 'refusal', 'refusal': 'Cannot compare'}
        return httpx.Response(200, json={
            'id': 'resp_test', 'object': 'response', 'created_at': 1, 'model': 'gpt-6-astra',
            'status': 'incomplete' if outcome == 'incomplete' else 'completed',
            'incomplete_details': {'reason': 'max_output_tokens'} if outcome == 'incomplete' else None,
            'output': [{'type': 'message', 'id': 'msg_test', 'role': 'assistant', 'status': 'completed', 'content': [content]}],
            'usage': {'input_tokens': 100, 'output_tokens': 20, 'total_tokens': 120}})
    with OpenAI(api_key='test', http_client=httpx.Client(transport=httpx.MockTransport(respond))) as client:
        runner = OpenAIRanker(client=client)
        if outcome == 'completed':
            assert runner(prompt, ranker.response_format(labels)) == out
        else:
            with pytest.raises(ValueError):
                runner(prompt, ranker.response_format(labels))
    assert not list(tmp_path.iterdir())


def comparison_module():
    path = Path(__file__).resolve().parents[3] / 'examples/compare_schema_descriptors.py'
    spec = importlib.util.spec_from_file_location('comparison_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_comparison_cli_and_preview_keep_only_rank_confidence_columns(tmp_path, monkeypatch, capsys):
    from netrias_client._discovery_outputs import save_descriptor

    module = comparison_module()
    source = save_descriptor(tmp_path / 'descriptors/inputs/test.csv.json', file_profile())
    for name, descriptor in schema_profiles().items():
        save_descriptor(tmp_path / 'descriptors/schemas' / f'{name}.json', descriptor)
    assert latest_input(tmp_path) == source
    class FakeRunner:
        def __init__(self, *args, **kwargs):
            self.calls, self.lock = 0, Lock()
        def __call__(self, prompt, contract):
            with self.lock:
                self.calls += 1
            return result_for(dict(plans())[prompt])
    monkeypatch.setattr(module, 'OpenAIRanker', FakeRunner)
    args = SimpleNamespace(input_descriptor=source, schema_directory=None, directory=tmp_path, prompts_only=False,
                           seeds=[1, 2], model='gpt-5-mini', reasoning_effort='low', max_output_tokens=4096, validation_retries=1)
    details = {}
    out = module.run_comparison(args, tmp_path, details)
    assert out['agreement']['same_top'] and details['api_calls'] == 2
    path = Path(out['rankings_path'])
    with path.open() as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == ['file', 'model', 'run', 'rank', 'schema', 'confidence']
        assert len(list(reader)) == 6
    before = {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}
    args.prompts_only = True
    assert module.run_comparison(args, tmp_path, {})['status'] == 'prepared'
    assert 'messages' in capsys.readouterr().out
    assert before == {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}
