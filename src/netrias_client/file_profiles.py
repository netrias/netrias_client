"""Prepare compact input evidence for the supplied file-description prompt."""
from __future__ import annotations

import json
from importlib.resources import files

from .classify import prompt_categories_match
from .schema_discovery import infer_input_type, non_null_values


def file_prompt() -> str:
    text = files('netrias_client').joinpath('file_descriptor_prompt.txt').read_text()
    if not prompt_categories_match(text):
        raise ValueError('File prompt categories differ from netrias_client.classify')
    if text.count('{file_profile}') != 1:
        raise ValueError('File prompt must contain exactly one {file_profile} placeholder')
    return text


def file_payload(data: dict) -> dict:
    return {'filename': data['filename'], 'columns': [_column(col) for col in data['columns']]}


def _column(col: dict) -> dict:
    values = list(dict.fromkeys(non_null_values(col.get('sample_values', []))))[:6]
    dtype = col.get('data_type')
    if dtype not in {'int', 'float', 'string', 'date'}:
        dtype = infer_input_type(values)
    return {'name': col['name'], 'data_type': dtype, 'sample_values': values}


def file_messages(data: dict) -> list[dict]:
    before, after = file_prompt().split('FILE PROFILE\n{file_profile}')
    return [{'role': 'developer', 'content': before + after},
            {'role': 'user', 'content': 'FILE PROFILE\n' + json.dumps(file_payload(data), ensure_ascii=False)}]
