"""Prepare contrastive schema facts from the full catalog and local node descriptions."""
from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from importlib.resources import files
from pathlib import Path

from .classify import DATA_TYPES, LEVELS, schema_categories_match, mappings
from ._profile_contract import SCHEMA_PROFILE_VERSION, VOCABULARY_VERSION


def schema_prompt() -> str:
    text = files('netrias_client').joinpath('schema_descriptor_prompt.txt').read_text()
    if not schema_categories_match(text):
        raise ValueError('Schema prompt categories differ from netrias_client.classify')
    if text.count('{schema_input}') != 1:
        raise ValueError('Schema prompt must contain exactly one {schema_input} placeholder')
    return text


def catalog_properties(models: list[dict]) -> dict[str, set[str]]:
    owners = defaultdict(set)
    for model in models:
        for cde in model['cdes']:
            owners[_property_key(cde)].add(model['data_model_key'])
    return dict(owners)


def _property_key(cde: dict) -> str:
    return cde['cde_key'].strip().casefold()


def prepare_schema(model: dict, models: list[dict], *, model_path: Path | None = None,
                   allow_mismatch: bool = False, standards_path: Path | None = None) -> dict:
    nodes = list(model['nodes'])
    contents, classified = classify_nodes(nodes)
    descriptions, yaml_version, warnings = _node_descriptions(model, model_path, allow_mismatch)
    distinctive = distinctive_properties(model, catalog_properties(models))
    catalog_hash = hashlib.sha256(json.dumps(models, sort_keys=True).encode()).hexdigest()
    return {'key': model['data_model_key'], 'version': model['external_version_number'],
            'descriptor_version': SCHEMA_PROFILE_VERSION, 'vocabulary_version': VOCABULARY_VERSION,
            'contents': contents, 'classified_nodes': classified, 'distinctive_properties': distinctive,
            'nodes': [{'name': name, 'description': descriptions.get(name)} for name in nodes],
            'source_cde_count': len(model['cdes']), 'catalog_schema_count': len(models), 'catalog_sha256': catalog_hash,
            'standards_source': str(standards_path) if standards_path else None,
            'model_source': str(model_path) if model_path else None, 'model_version': yaml_version, 'warnings': warnings}


def classify_nodes(nodes: list[str]) -> tuple[dict, dict]:
    level_of, dtype_of = mappings()
    missing = sorted(set(nodes) - level_of.keys())
    if missing:
        raise ValueError('Unmapped nodes; update netrias_client.classify: ' + ', '.join(missing))
    levels = _group_categories(nodes, level_of, LEVELS)
    data_types = _group_categories(nodes, dtype_of, DATA_TYPES)
    return {'levels': list(levels), 'data_types': list(data_types)}, {'levels': levels, 'data_types': data_types}


def _group_categories(nodes: list, mapping: dict, definitions: dict) -> dict:
    return {row[0]: [name for name in nodes if mapping.get(name) == key]
            for key, row in definitions.items() if any(mapping.get(name) == key for name in nodes)}


def _node_descriptions(model: dict, path: Path | None, allow_mismatch: bool) -> tuple[dict, str | None, list]:
    if path is None:
        return {}, None, ['Missing model YAML; node names and distinctive properties are supplied']
    import yaml
    raw = yaml.safe_load(path.read_text())
    descriptions = {name: node.get('Desc') for name, node in (raw.get('Nodes') or {}).items() if isinstance(node, dict)}
    version = str(raw['Version']) if raw.get('Version') is not None else None
    warnings = _version_warnings(model, version, allow_mismatch)
    missing = [name for name in model['nodes'] if not descriptions.get(name)]
    if missing:
        warnings.append('Missing node descriptions: ' + ', '.join(missing))
    return descriptions, version, warnings


def _version_warnings(model: dict, version: str | None, allow_mismatch: bool) -> list:
    expected = str(model['external_version_number'])
    if version is None:
        return ['YAML version unspecified; standards define schema identity']
    if expected.removeprefix('v') == version.removeprefix('v'):
        return []
    if not allow_mismatch:
        raise ValueError(f'Standards version {expected} differs from YAML {version}; use --allow-version-mismatch after review')
    return [f'Standards version {expected} uses node descriptions from YAML {version}']


def distinctive_properties(model: dict, owners: dict[str, set[str]]) -> list[dict]:
    """Uniqueness is normalized property-name membership, counted once per schema."""
    grouped = defaultdict(list)
    for cde in model['cdes']:
        if len(owners[_property_key(cde)]) == 1:
            grouped[_property_key(cde)].append(cde)
    return [_property_fact(rows, set(model['nodes'])) for rows in grouped.values()]


def _property_fact(rows: list[dict], nodes: set[str]) -> dict:
    relations = [r for row in rows for r in row['node_relations'] if r['node_name'] in nodes]
    names = sorted({r['node_name'] for r in relations})
    definitions = list(dict.fromkeys(str(r['description']).strip() for r in relations if r.get('description')))
    values = list(dict.fromkeys(str(value) for row in rows for value in row.get('values', []) if value is not None))[:6]
    return {'name': rows[0]['cde_key'], 'definition': '; '.join(definitions), 'values': values, 'nodes': names}


def render_schema_input(data: dict) -> str:
    lines = ['CONTENTS']
    for key, grouped in data['classified_nodes'].items():
        lines.append('Levels of data' if key == 'levels' else 'Data types')
        lines.extend(f"- {category}: {', '.join(nodes)}" for category, nodes in grouped.items())
    lines.extend(['', 'DISTINCTIVE CONCEPTS',
                  f"Property-name uniqueness checked across {data['catalog_schema_count']} supplied schemas."])
    lines.extend(_property_lines(data))
    lines.extend(['', 'NODE DEFINITIONS'])
    lines.extend(f"- {node['name']}: {node.get('description') or 'No source definition; use name and supplied properties only.'}"
                 for node in data['nodes'])
    return '\n'.join(lines)


def _property_lines(data: dict) -> list[str]:
    grouped = defaultdict(list)
    for fact in data['distinctive_properties']:
        if fact['nodes']:
            grouped[fact['nodes'][0]].append(fact)
    lines = []
    for node, facts in grouped.items():
        lines.append(node + ':')
        lines.extend(_property_line(fact) for fact in facts)
    return lines or ['none']


def schema_messages(data: dict) -> list[dict]:
    template = schema_prompt()
    before, after = template.split('DATA MODEL\n{schema_input}')
    return [{'role': 'developer', 'content': before + after},
            {'role': 'user', 'content': 'DATA MODEL\n' + render_schema_input(data)}]


def _property_line(fact: dict) -> str:
    definition = fact['definition'] or 'No source definition'
    values = json.dumps(fact['values'], ensure_ascii=False)
    return f"- {fact['name']} — {definition}; example values: {values}; other nodes: {', '.join(fact['nodes'][1:]) or 'none'}"
