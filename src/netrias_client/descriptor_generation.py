"""Generate current file and schema profiles with strict, shared vocabulary contracts."""
from __future__ import annotations

import importlib
import json
import hashlib
from collections.abc import Mapping
from typing import Any, Literal

from ._profile_contract import INPUT_PROFILE_VERSION, SCHEMA_PROFILE_VERSION, profile_schema, validate_profile
from .file_profiles import file_messages, file_prompt
from .schema_profiles import schema_messages, schema_prompt
from ._column_assignments import assignment_schema, grouped_profile

DEFAULT_DESCRIPTOR_MODEL = "gpt-5-mini"
DescriptorKind = Literal["schema", "input"]


class DescriptorOutputLimitError(ValueError):
    """A truncated completion, retained for inspection rather than accepted."""

    def __init__(self, text: str) -> None:
        super().__init__("Generation reached the output token limit; increase --max-new-tokens")
        self.text = text


def descriptor_prompt_version(kind: DescriptorKind) -> str:
    return SCHEMA_PROFILE_VERSION if kind == 'schema' else INPUT_PROFILE_VERSION


def descriptor_prompt_template(kind: DescriptorKind, version: str | None = None) -> str:
    current = descriptor_prompt_version(kind)
    if version is not None and version != current:
        raise ValueError(f'Unsupported {kind} prompt version {version!r}; current is {current}')
    return schema_prompt() if kind == 'schema' else file_prompt()


def build_descriptor_messages(data: Mapping[str, Any], kind: DescriptorKind, *, prompt_version: str | None = None) -> list[dict]:
    descriptor_prompt_template(kind, prompt_version)
    return schema_messages(dict(data)) if kind == 'schema' else file_messages(dict(data))


def parse_descriptor_response(text: str, data: Mapping[str, Any], kind: DescriptorKind, *,
                              prompt_version: str | None = None) -> dict:
    descriptor_prompt_template(kind, prompt_version)
    result = _response_json(text)
    columns = [col['name'] for col in data['columns']] if kind == 'input' else None
    if kind == 'input':
        result = grouped_profile(result, columns)
    validate_profile(result, kind, expected_contents=data.get('contents') if kind == 'schema' else None, columns=columns)
    if kind == 'schema' and not data['distinctive_properties'] and result['distinctive_concepts']:
        raise ValueError('No distinctive properties supplied; distinctive_concepts must be empty')
    return result


def _response_json(text: str) -> Any:
    cleaned = text.strip()
    if cleaned.startswith('```') and cleaned.endswith('```'):
        cleaned = '\n'.join(cleaned.splitlines()[1:-1])
    return json.loads(cleaned)


def descriptor_output_schema(kind: DescriptorKind, columns: list[str] | None = None) -> dict:
    return assignment_schema(columns or []) if kind == 'input' else profile_schema(kind)


class OpenAIDescriptorModel:
    """One Responses API call per descriptor; no local weights or agent loop."""

    def __init__(
        self, model_name: str = DEFAULT_DESCRIPTOR_MODEL, *,
        max_new_tokens: int = 4096, reasoning_effort: str = "low", client: Any = None,
    ) -> None:
        if max_new_tokens < 1:
            raise ValueError("Output token budget must be positive")
        self.client = client if client is not None else importlib.import_module("openai").OpenAI(timeout=120.0)
        self.model_name = model_name
        self.max_new_tokens = max_new_tokens
        self.reasoning_effort = reasoning_effort
        self.last_input_tokens = 0
        self.last_usage: dict[str, Any] = {}

    def generate(
        self, messages: list[dict[str, str]], kind: DescriptorKind, *, expected_contents: dict | None = None,
        expected_columns: list[str] | None = None,
    ) -> str:
        self.last_input_tokens = 0
        self.last_usage = {}
        contract = (assignment_schema(expected_columns or []) if kind == 'input'
                    else profile_schema(kind, expected_contents=expected_contents))
        response = self.client.responses.create(
            model=self.model_name,
            input=messages,
            text={"format": {"type": "json_schema", "name": f"{kind}_descriptor", "strict": True,
                             "schema": contract}},
            reasoning={"effort": self.reasoning_effort},
            max_output_tokens=self.max_new_tokens,
            truncation="disabled",
            store=False,
        )
        self.last_input_tokens = response.usage.input_tokens if response.usage else 0
        self.last_usage = {
            "response_id": response.id, "response_model": response.model,
            "output_contract_sha256": hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest(),
            "usage": response.usage.model_dump() if response.usage else None,
        }
        return _api_response_text(response)


def _api_response_text(response: Any) -> str:
    text = response.output_text
    if response.status == "incomplete" and getattr(response.incomplete_details, "reason", None) == "max_output_tokens":
        raise DescriptorOutputLimitError(text)
    if response.status != "completed":
        raise ValueError(f"Descriptor response did not complete: {response.status}")
    _reject_refusal(response)
    if not text.strip():
        raise ValueError("Descriptor response contained no output text")
    return text


def _reject_refusal(response: Any) -> None:
    for item in response.output:
        for content in getattr(item, "content", []):
            if content.type == "refusal":
                raise ValueError(f"Descriptor generation refused: {content.refusal}")
