"""The compact layout preserves profiles and only the four latest full rankings."""
import csv
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from netrias_client._discovery_outputs import generate_descriptor, ranking_path, retain_rankings, save_descriptor


def ranked(confidence):
    return {'ranking': [{'rank': 1, 'schema': 'a@1', 'confidence': confidence},
                        {'rank': 2, 'schema': 'b@1', 'confidence': 0.1}]}


def test_rolling_rankings_keep_four_complete_runs_and_separate_models(tmp_path):
    path = ranking_path(tmp_path, 'Cao.csv', 'gpt-5-mini')
    for pair in [(0.51, 0.52), (0.61, 0.62), (0.71, 0.72)]:
        retain_rankings(path, 'Cao.csv', 'gpt-5-mini', [ranked(c) for c in pair])
    rows = list(csv.DictReader(path.open()))
    assert len(rows) == 8
    assert [float(r['confidence']) for r in rows if r['rank'] == '1'] == [0.61, 0.62, 0.71, 0.72]
    assert [r['run'] for r in rows if r['rank'] == '1'] == ['1', '2', '3', '4']
    other = ranking_path(tmp_path, 'Cao.csv', 'gpt-6-astra')
    retain_rankings(other, 'Cao.csv', 'gpt-6-astra', [ranked(0.9)])
    assert len(list(csv.DictReader(path.open()))) == 8
    assert len(list(csv.DictReader(other.open()))) == 2
    assert all(p.suffix == '.csv' for p in tmp_path.rglob('*') if p.is_file())


def test_concurrent_rankings_preserve_both_pairs(tmp_path):
    path = ranking_path(tmp_path, 'test.csv', 'gpt-5-mini')
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(retain_rankings, path, 'test.csv', 'gpt-5-mini',
                               [ranked(value), ranked(value)]) for value in (0.6, 0.8)]
        for future in futures:
            future.result()
    rows = list(csv.DictReader(path.open()))
    assert len(rows) == 8
    assert sorted(float(r['confidence']) for r in rows if r['rank'] == '1') == [0.6, 0.6, 0.8, 0.8]


def test_generation_retries_validation_in_memory_without_archive(tmp_path):
    data = {'contents': {'levels': ['Biospecimens'], 'data_types': []}, 'distinctive_properties': []}
    profile = {'contents': data['contents'], 'distinctive_concepts': [], 'summary': 'Biospecimens.'}
    runner = SimpleNamespace(generate=Mock(side_effect=['{}', json.dumps(profile)]))
    assert generate_descriptor(runner, [], data, 'schema') == profile
    assert runner.generate.call_count == 2
    assert 'Validation rejected' in runner.generate.call_args.args[0][-1]['content']
    assert not list(tmp_path.iterdir())


def test_generation_failure_is_bounded_and_does_not_write(tmp_path):
    runner = SimpleNamespace(generate=Mock(return_value='{}'))
    data = {'contents': {'levels': ['Biospecimens'], 'data_types': []}, 'distinctive_properties': []}
    with pytest.raises(ValueError):
        generate_descriptor(runner, [], data, 'schema')
    assert runner.generate.call_count == 3
    assert not list(tmp_path.iterdir())


def test_failed_descriptor_replacement_leaves_no_temporary_file(tmp_path, monkeypatch):
    from pathlib import Path

    path = tmp_path / 'descriptor.json'
    path.write_text('{"summary": "original"}')
    monkeypatch.setattr(Path, 'replace', Mock(side_effect=OSError('write failed')))
    with pytest.raises(OSError, match='write failed'):
        save_descriptor(path, {'summary': 'new'})
    assert path.read_text() == '{"summary": "original"}'
    assert list(tmp_path.iterdir()) == [path]


def test_failed_ranking_replacement_preserves_history(tmp_path, monkeypatch):
    from pathlib import Path

    path = ranking_path(tmp_path, 'test.csv', 'gpt-5-mini')
    retain_rankings(path, 'test.csv', 'gpt-5-mini', [ranked(0.6), ranked(0.7)])
    before = path.read_bytes()
    monkeypatch.setattr(Path, 'replace', Mock(side_effect=OSError('replace failed')))
    with pytest.raises(OSError, match='replace failed'):
        retain_rankings(path, 'test.csv', 'gpt-5-mini', [ranked(0.8), ranked(0.9)])
    assert path.read_bytes() == before
    assert [p for p in tmp_path.rglob('*') if p.is_file()] == [path]


def test_failed_flush_leaves_existing_output_intact(tmp_path, monkeypatch):
    from netrias_client import _atomic_outputs

    path = tmp_path / 'report.json'
    path.write_text('original')
    monkeypatch.setattr(_atomic_outputs.os, 'fsync', Mock(side_effect=OSError('flush failed')))
    with pytest.raises(OSError, match='flush failed'):
        _atomic_outputs.atomic_write_text(path, 'replacement')
    assert path.read_text() == 'original'
    assert list(tmp_path.iterdir()) == [path]
