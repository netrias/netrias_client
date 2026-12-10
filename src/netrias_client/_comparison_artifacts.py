"""Load description-only profiles from the compact schema-discovery layout."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from ._profile_contract import validate_profile


def read_artifact(path: Path, kind: str) -> dict[str, Any]:
    data = json.loads(path.read_text())
    validate_profile(data, kind)
    return {'descriptor': data, 'source': {'path': str(path),
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
            'filename': path.stem + '.csv' if kind == 'input' else None}}


def latest_input(directory: Path) -> Path:
    profiles = list((directory / 'descriptors' / 'inputs').glob('*.json'))
    if not profiles:
        raise ValueError('No input descriptors found in descriptors/inputs; generate one or pass --input-descriptor')
    return max(profiles, key=lambda path: (path.stat().st_mtime_ns, path.name))


def schema_artifacts(directory: Path) -> tuple[list[dict], list[dict]]:
    if not directory.is_dir():
        raise ValueError(f'Schema descriptor directory does not exist: {directory}')
    artifacts = []
    for path in sorted(directory.glob('*.json')):
        artifact = read_artifact(path, 'schema')
        artifact['schema_id'] = _schema_identity(path)
        artifacts.append(artifact)
    if not artifacts:
        raise ValueError(f'No schema descriptors found in {directory}')
    return artifacts, []


def _schema_identity(path: Path) -> str:
    key, separator, version = path.stem.partition('@')
    if not separator or not key or not version:
        raise ValueError(f'Schema descriptor must be named schema@version.json: {path}')
    return path.stem
