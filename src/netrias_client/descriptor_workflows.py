"""Reusable input-file and single-schema descriptor workflows; no batch generation."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path
from time import perf_counter

from ._comparison_artifacts import read_artifact
from ._discovery_outputs import component, generate_descriptor, save_descriptor
from ._profile_contract import VOCABULARY_VERSION
from .classify import validate as validate_vocabulary
from .descriptor_generation import DEFAULT_DESCRIPTOR_MODEL, OpenAIDescriptorModel, build_descriptor_messages
from .schema_discovery import build_input_descriptor
from .schema_profiles import prepare_schema


@dataclass(frozen=True)
class GenerationOptions:
    output: Path
    model: str = DEFAULT_DESCRIPTOR_MODEL
    reasoning_effort: str = 'low'
    max_new_tokens: int = 8192
    prompts_only: bool = False
    force: bool = False


def load_schema_catalog(path: Path) -> list[dict]:
    validate_vocabulary(path)
    return json.loads(path.read_text())['models']


def yaml_index(directory: Path) -> dict[str, list[Path]]:
    index: dict[str, list[Path]] = {}
    for path in sorted([*directory.glob('*-model.yml'), *directory.glob('*-model.yaml')]):
        key = path.stem.removesuffix('-model')
        index.setdefault('gc' if key == 'cds' else key, []).append(path)
    return index


def audit_model(model: dict, paths: list[Path], standards: Path, allow_mismatch: bool, *, models: list[dict] | None = None):
    row = {'schema_key': model['data_model_key'], 'schema_version': model['external_version_number']}
    if len(paths) > 1:
        return {**row, 'status': 'skipped', 'reason': 'ambiguous_yaml'}, None
    if models is None:
        models = json.loads(standards.read_text())['models']
    try:
        data = prepare_schema(model, models, model_path=paths[0] if paths else None,
                              standards_path=standards, allow_mismatch=allow_mismatch)
    except ValueError as exc:
        return {**row, 'status': 'skipped', 'reason': str(exc)}, None
    row.update(status='eligible', node_count=len(data['nodes']), cde_count=data['source_cde_count'],
               distinctive_property_count=len(data['distinctive_properties']), warnings=data['warnings'],
               described_node_count=sum(bool(n['description']) for n in data['nodes']))
    return row, data


def cached_descriptor(directory: Path, key: str, version: str) -> Path | None:
    path = directory / 'descriptors' / 'schemas' / f'{component(key)}@{component(version)}.json'
    if path.exists():
        read_artifact(path, 'schema')
        return path
    return None


def generate_model(row: dict, data: dict, args: GenerationOptions, runner: OpenAIDescriptorModel | None = None) -> None:
    messages = build_descriptor_messages(data, 'schema')
    if args.prompts_only:
        row.update(status='prepared', messages=messages)
        return
    cached = None if getattr(args, 'force', False) else cached_descriptor(args.output, row['schema_key'], str(row['schema_version']))
    if cached is not None:
        row.update(status='cached', descriptor_path=str(cached))
        return
    started = perf_counter()
    try:
        runner = runner or _runner(args)
        result = generate_descriptor(runner, messages, data, 'schema')
        path = args.output / 'descriptors' / 'schemas' / f"{component(row['schema_key'])}@{component(str(row['schema_version']))}.json"
        output = save_descriptor(path, result)
        row.update(status='succeeded', descriptor_path=str(output))
    except Exception as exc:
        row.update(status='failed', reason=str(exc))
    row['total_generation_seconds'] = round(perf_counter() - started, 3)


def _runner(options: GenerationOptions) -> OpenAIDescriptorModel:
    return OpenAIDescriptorModel(options.model, max_new_tokens=options.max_new_tokens,
                                 reasoning_effort=options.reasoning_effort)


def generate_input_descriptor(path: Path, options: GenerationOptions, *,
                              runner: OpenAIDescriptorModel | None = None) -> dict:
    """Prepare, preview or generate one input profile, saving only validated JSON."""
    data = {**asdict(build_input_descriptor(path, sample_limit=6)), 'vocabulary_version': VOCABULARY_VERSION}
    messages = build_descriptor_messages(data, 'input')
    if options.prompts_only:
        return {'status': 'prepared', 'messages': messages}
    started = perf_counter()
    result = generate_descriptor(runner or _runner(options), messages, data, 'input')
    output = options.output / 'descriptors' / 'inputs' / f'{component(path.stem)}.json'
    save_descriptor(output, result)
    return {'status': 'succeeded', 'descriptor_path': str(output),
            'total_generation_seconds': round(perf_counter() - started, 3)}


def generate_schema_descriptor(schema_key: str, standards: Path, model_directory: Path,
                               options: GenerationOptions, *, allow_mismatch: bool = False,
                               audit_only: bool = False, runner: OpenAIDescriptorModel | None = None) -> dict:
    """Audit and optionally generate one schema, using the full catalog for uniqueness."""
    models = load_schema_catalog(standards)
    model = next((model for model in models if model['data_model_key'] == schema_key), None)
    if model is None:
        raise ValueError(f'Unknown schema key: {schema_key}')
    paths = yaml_index(model_directory).get(schema_key, [])
    row, data = audit_model(model, paths, standards, allow_mismatch, models=models)
    if data is not None and not audit_only:
        generate_model(row, data, options, runner)
    return row
