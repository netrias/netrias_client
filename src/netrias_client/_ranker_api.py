"""Responses API adapter for ranker.rank's supplied call_model contract."""
from __future__ import annotations

import json
import re
from threading import Lock
from typing import Any

from .descriptor_generation import _api_response_text

DEFAULT_RANKER_MODEL = 'gpt-6-astra'


def model_messages(prompt: str) -> list[dict]:
    instructions, separator, tail = prompt.partition('\nFILE\n')
    parts = re.split(r'\nOUTPUT(?: \([^\n]*\))?\n', tail, maxsplit=1)
    data, output_separator, output = (parts[0], True, parts[1]) if len(parts) == 2 else ('', False, '')
    if not separator or not output_separator:
        raise ValueError('Ranker prompt must separate FILE data and OUTPUT instructions')
    return [{'role': 'developer', 'content': instructions + '\nOUTPUT\n' + output},
            {'role': 'user', 'content': 'FILE\n' + data}]


def _unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'Duplicate JSON key in ranker output: {key}')
        result[key] = value
    return result


class OpenAIRanker:
    def __init__(self, *, model: str = DEFAULT_RANKER_MODEL, reasoning_effort: str = 'low',
                 max_output_tokens: int = 8192, client: Any = None):
        if max_output_tokens < 1:
            raise ValueError('max_output_tokens must be positive')
        self.model = model
        self.effort, self.limit, self.client = reasoning_effort, max_output_tokens, client
        self.calls = 0
        self._call_lock = Lock()

    def __call__(self, prompt: str, response_format: dict) -> dict:
        from openai import OpenAI
        with self._call_lock:
            self.client = self.client or OpenAI(timeout=120.0)
            self.calls += 1
        messages = model_messages(prompt)
        return self._request(messages, response_format['json_schema'])

    def _request(self, messages: list[dict], contract: dict) -> dict:
        response = self.client.responses.create(
            model=self.model, input=messages, store=False, truncation='disabled', max_output_tokens=self.limit,
            reasoning={'effort': self.effort},
            text={'format': {'type': 'json_schema', **contract}},
        )
        return json.loads(_api_response_text(response), object_pairs_hook=_unique_keys)
