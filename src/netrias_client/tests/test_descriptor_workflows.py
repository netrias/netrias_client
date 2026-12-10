"""Single-file and single-schema workflows are reusable without example imports."""
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from netrias_client.descriptor_workflows import (
    GenerationOptions, generate_input_descriptor, generate_schema_descriptor, yaml_index,
)


def catalog(tmp_path):
    cde = {'cde_key': 'shared', 'values': [], 'node_relations': [{'node_name': 'sample', 'description': 'Shared concept'}]}
    models = [{'data_model_key': key, 'external_version_number': '1', 'nodes': ['sample'], 'cdes': [cde]}
              for key in ('gc', 'other')]
    path = tmp_path / 'standards.json'
    path.write_text(json.dumps({'models': models}))
    return path


def schema_runner():
    result = {'contents': {'levels': ['Biospecimens'], 'data_types': []},
              'distinctive_concepts': [], 'summary': 'Biospecimens.'}
    return SimpleNamespace(generate=Mock(return_value=json.dumps(result)))


def test_input_workflow_prepares_generates_and_writes_only_profile(tmp_path):
    source = tmp_path / 'specimens.csv'
    source.write_text('sample_type\nTissue\nBlood\n')
    raw = {'column_assignments': {'sample_type': {'level': 'Biospecimens', 'data_type': None, 'other_description': None}},
           'specific_concepts': [], 'summary': 'Biospecimen types.'}
    runner = SimpleNamespace(generate=Mock(return_value=json.dumps(raw)))
    output = tmp_path / 'output'
    result = generate_input_descriptor(source, GenerationOptions(output), runner=runner)
    path = output / 'descriptors/inputs/specimens.json'
    assert result['descriptor_path'] == str(path)
    assert set(json.loads(path.read_text())) == {'contents', 'other', 'specific_concepts', 'summary'}
    assert [p for p in output.rglob('*') if p.is_file()] == [path]
    messages = runner.generate.call_args.args[0]
    assert 'Tissue' in messages[1]['content'] and 'sample_type' in messages[1]['content']
    assert runner.generate.call_args.kwargs['expected_columns'] == ['sample_type']


def test_input_preview_and_failure_leave_existing_profile_unchanged(tmp_path):
    source = tmp_path / 'specimens.csv'
    source.write_text('sample_type\nTissue\n')
    output = tmp_path / 'output'
    preview = generate_input_descriptor(source, GenerationOptions(output, prompts_only=True))
    assert preview['status'] == 'prepared' and not output.exists()
    generate_input_descriptor(source, GenerationOptions(output), runner=SimpleNamespace(generate=Mock(return_value=json.dumps({
        'column_assignments': {'sample_type': {'level': 'Biospecimens', 'data_type': None, 'other_description': None}},
        'specific_concepts': [], 'summary': 'Biospecimens.',
    }))))
    path = output / 'descriptors/inputs/specimens.json'
    before = path.read_bytes()
    with pytest.raises(ValueError):
        generate_input_descriptor(source, GenerationOptions(output), runner=SimpleNamespace(generate=Mock(return_value='{}')))
    assert path.read_bytes() == before


def test_single_schema_uses_gc_yaml_and_full_catalog_then_reuses_cache(tmp_path):
    standards = catalog(tmp_path)
    yaml = tmp_path / 'cds-model.yml'
    yaml.write_text('Version: 1\nNodes:\n  sample:\n    Desc: Biological specimen collected for analysis.\n')
    assert yaml_index(tmp_path)['gc'] == [yaml]
    runner = schema_runner()
    options = GenerationOptions(tmp_path / 'output')
    result = generate_schema_descriptor('gc', standards, tmp_path, options, runner=runner)
    assert result['status'] == 'succeeded' and result['distinctive_property_count'] == 0
    assert 'Biological specimen collected' in runner.generate.call_args.args[0][1]['content']
    assert result['descriptor_path'].endswith('descriptors/schemas/gc@1.json')
    cached = generate_schema_descriptor('gc', standards, tmp_path, options, runner=runner)
    assert cached['status'] == 'cached' and runner.generate.call_count == 1
    forced = generate_schema_descriptor('gc', standards, tmp_path, replace(options, force=True), runner=runner)
    assert forced['status'] == 'succeeded' and runner.generate.call_count == 2


def test_schema_audit_mismatch_ambiguity_and_preview_need_no_model(tmp_path):
    standards = catalog(tmp_path)
    yaml = tmp_path / 'cds-model.yml'
    yaml.write_text('Version: 2\nNodes:\n  sample: {}\n')
    options = GenerationOptions(tmp_path / 'output', prompts_only=True)
    mismatch = generate_schema_descriptor('gc', standards, tmp_path, options)
    assert mismatch['status'] == 'skipped' and 'differs from YAML' in mismatch['reason']
    preview = generate_schema_descriptor('gc', standards, tmp_path, options, allow_mismatch=True)
    assert preview['status'] == 'prepared' and preview['messages'] and not options.output.exists()
    audit = generate_schema_descriptor('gc', standards, tmp_path, options, allow_mismatch=True, audit_only=True)
    assert audit['status'] == 'eligible'
    (tmp_path / 'gc-model.yaml').write_text(yaml.read_text())
    ambiguous = generate_schema_descriptor('gc', standards, tmp_path, options)
    assert ambiguous['reason'] == 'ambiguous_yaml'
    with pytest.raises(ValueError, match='Unknown schema key'):
        generate_schema_descriptor('unknown', standards, tmp_path, options)


def test_missing_yaml_and_descriptionless_yaml_use_node_names(tmp_path):
    from netrias_client import descriptor_workflows as batch
    model = {'data_model_key': 'test', 'external_version_number': '1', 'nodes': ['sample'], 'label': 'Test', 'cdes': []}
    standards = tmp_path / 'standards.json'
    standards.write_text(json.dumps({'models': [model]}))
    row, data = batch.audit_model(model, [], standards, False)
    assert row['status'] == 'eligible' and data['nodes'][0]['description'] is None
    path = tmp_path / 'test-model.yml'
    path.write_text('Handle: test\nVersion: 1\nNodes:\n  sample:\n    Props: [x]\n')
    row, data = batch.audit_model(model, [path], standards, False)
    assert row['status'] == 'eligible' and data['nodes'][0]['description'] is None



def test_cache_validates_profiles_and_uses_schema_version(tmp_path):
    import pytest
    from netrias_client._discovery_outputs import save_descriptor

    from netrias_client import descriptor_workflows as batch
    profile = {'contents': {'levels': ['Biospecimens'], 'data_types': []},
               'distinctive_concepts': [], 'summary': 'Biospecimens.'}
    output = save_descriptor(tmp_path / 'descriptors/schemas/test@1.json', profile)
    assert batch.cached_descriptor(tmp_path, 'test', '1') == output
    assert batch.cached_descriptor(tmp_path, 'test', '2') is None
    output.write_text('{}')
    with pytest.raises(ValueError):
        batch.cached_descriptor(tmp_path, 'test', '1')

