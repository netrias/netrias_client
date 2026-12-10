"""Exercise the real SDK through an HTTP mock, without credentials or API calls."""
import json

import httpx
import pytest
from openai import OpenAI

from netrias_client.descriptor_generation import DescriptorOutputLimitError, OpenAIDescriptorModel, build_descriptor_messages


@pytest.mark.parametrize('kind', ['input', 'schema'])
@pytest.mark.parametrize('outcome', ['completed', 'limit', 'refusal'])
def test_openai_descriptor_contract(kind, outcome):  # noqa: C901 - exercise three API outcomes for both contracts
    data = {"filename": "study.csv", "columns": [{"name": "site", "sample_values": ["lung"]}]}
    if kind == "schema":
        from netrias_client.schema_profiles import prepare_schema
        model = {'data_model_key': 'gc', 'external_version_number': '13.0.0', 'nodes': ['sample'], 'cdes': []}
        data = prepare_schema(model, [model])
    messages = build_descriptor_messages(data, kind)

    def respond(request):
        body = json.loads(request.content)
        assert body['model'] == 'gpt-5-mini'
        assert body['input'] == messages
        assert [m['role'] for m in messages] == ['developer', 'user']
        assert messages[1]['content'].startswith('DATA MODEL' if kind == 'schema' else 'FILE PROFILE')
        assert body['store'] is False
        assert body['truncation'] == 'disabled'
        assert body['reasoning'] == {'effort': 'low'}
        assert body['max_output_tokens'] == 4096
        fmt = body['text']['format']
        assert fmt['strict'] is True
        schema = fmt['schema']
        expected = ({'contents', 'distinctive_concepts', 'summary'} if kind == 'schema'
                    else {'column_assignments', 'specific_concepts', 'summary'})
        assert set(schema['required']) == expected
        assert schema['additionalProperties'] is False
        content = {'type': 'output_text', 'text': '{"descriptor":"partial"}', 'annotations': []}
        if outcome == 'refusal':
            content = {'type': 'refusal', 'refusal': 'Cannot summarize this input'}
        return httpx.Response(200, json={
            'id': 'resp_test', 'object': 'response', 'created_at': 1,
            'model': 'gpt-5-mini', 'status': 'incomplete' if outcome == 'limit' else 'completed',
            'incomplete_details': {'reason': 'max_output_tokens'} if outcome == 'limit' else None,
            'output': [{'type': 'message', 'id': 'msg_test', 'role': 'assistant',
                        'status': 'completed', 'content': [content]}],
            'usage': {'input_tokens': 100, 'output_tokens': 20, 'total_tokens': 120},
        })

    with OpenAI(api_key='test-only', http_client=httpx.Client(transport=httpx.MockTransport(respond))) as client:
        runner = OpenAIDescriptorModel(client=client)
        if outcome == 'limit':
            with pytest.raises(DescriptorOutputLimitError) as exc:
                runner.generate(messages, kind)
            assert exc.value.text == '{"descriptor":"partial"}'
        elif outcome == 'refusal':
            with pytest.raises(ValueError, match='refused'):
                runner.generate(messages, kind)
        else:
            assert runner.generate(messages, kind) == '{"descriptor":"partial"}'
        assert runner.last_input_tokens == 100
        assert runner.last_usage['usage']['total_tokens'] == 120
