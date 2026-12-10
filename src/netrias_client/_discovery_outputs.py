"""Description-only profiles and rolling four-run ranking CSVs."""
from __future__ import annotations

import csv
import io
import json
from pathlib import Path

from ._atomic_outputs import atomic_write_text, output_lock

from .descriptor_generation import parse_descriptor_response


def component(value: str) -> str:
    if not value or value in {'.', '..'} or any(c in value for c in '/\\\x00'):
        raise ValueError(f'Invalid output name: {value!r}')
    return value


def save_descriptor(path: Path, result: dict) -> Path:
    text = json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + '\n'
    atomic_write_text(path, text)
    return path


def generate_descriptor(runner, messages: list[dict], data: dict, kind: str) -> dict:
    for attempt in range(3):
        text = runner.generate(messages, kind, expected_contents=data.get('contents') if kind == 'schema' else None,
                               expected_columns=[col['name'] for col in data['columns']] if kind == 'input' else None)
        try:
            return parse_descriptor_response(text, data, kind)
        except ValueError as exc:
            if attempt == 2:
                raise
            messages = messages + [{'role': 'assistant', 'content': text},
                                   {'role': 'user', 'content': 'Validation rejected this output: ' + str(exc)
                                    + '\nRegenerate the complete JSON using only the original evidence.'}]
    raise RuntimeError('Descriptor generation exhausted')


def ranking_path(directory: Path, filename: str, model: str) -> Path:
    return directory / 'rankings' / f'{component(Path(filename).stem)}__{component(model)}.csv'


def retain_rankings(path: Path, filename: str, model: str, runs: list[dict]) -> None:
    """Append validated runs and keep the most recent four, under a file lock."""
    with output_lock(path):
        previous = _read_rankings(path)
        combined = _run_groups(previous)
        combined.extend(run['ranking'] for run in runs)
        rows = [{'file': filename, 'model': model, 'run': n, 'rank': int(row['rank']),
                 'schema': row['schema'], 'confidence': float(row['confidence'])}
                for n, ranking in enumerate(combined[-4:], 1) for row in ranking]
        output = io.StringIO(newline='')
        writer = csv.DictWriter(output, fieldnames=['file', 'model', 'run', 'rank', 'schema', 'confidence'])
        writer.writeheader()
        writer.writerows(rows)
        atomic_write_text(path, output.getvalue())


def _read_rankings(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline='') as handle:
        return list(csv.DictReader(handle))


def _run_groups(rows: list[dict]) -> list[list[dict]]:
    grouped = {}
    for row in rows:
        grouped.setdefault(int(row['run']), []).append(row)
    return [sorted(grouped[key], key=lambda row: int(row['rank'])) for key in sorted(grouped)]
