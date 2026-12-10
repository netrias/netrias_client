"""HTTP transport for harmonization and discovery API calls.

'why': isolate httpx usage to enable centralized timeout, retry, and auth policy changes
"""
from __future__ import annotations

import gzip
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Final
from urllib.parse import quote

import httpx

from ._adapter import MANIFEST_COLUMN_MAPPINGS_KEY, normalize_manifest_mapping
from ._config import API_KEY_HEADER
from ._models import CDE, ColumnMappingRecord, ColumnSamples
from ._tabular import read_tabular

SCHEMA_VERSION: Final[str] = "1.0"
VALUES_COLUMN_NAME: Final[str] = "value"
MAX_COMPRESSED_BYTES: Final[int] = 10 * 1024 * 1024


def build_harmonize_payload(
    source_path: Path,
    manifest: Path | Mapping[str, object] | None,
    data_commons_key: str,
    *,
    external_version_number: str,
    sheet_name: str | None = None,
    use_cache: bool = True,
) -> bytes:
    """Return gzip-compressed harmonization payload for the given tabular source and manifest."""

    validated_external_version_number = _validate_external_version_number(external_version_number)
    dataset = read_tabular(source_path, sheet_name=sheet_name)

    return _encode_harmonize_payload(
        data_commons_key=data_commons_key,
        external_version_number=validated_external_version_number,
        use_cache=use_cache,
        document={
            "name": source_path.name,
            "sheetName": dataset.sheet_name,
            "header": dataset.headers,
            "rows": dataset.rows,
        },
        column_mappings=normalize_manifest_mapping(manifest, column_count=len(dataset.columns)),
    )


def build_harmonize_values_payload(
    values: tuple[str, ...],
    target_cde: CDE,
    target_schema: object,
    external_version_number: str,
    use_cache: object,
) -> bytes:
    """Encode strings as a one-column document for an existing harmonization job."""

    if not isinstance(target_schema, str) or not target_schema.strip():
        raise ValueError("target_schema must be a non-empty string")
    if not isinstance(use_cache, bool):
        raise ValueError("use_cache must be a bool")
    return _encode_harmonize_payload(
        data_commons_key=target_schema.strip(),
        external_version_number=_validate_external_version_number(external_version_number),
        use_cache=use_cache,
        document={
            "name": "values.csv",
            "sheetName": None,
            "header": [VALUES_COLUMN_NAME],
            "rows": [[value] for value in values],
        },
        column_mappings=[
            {
                "column_name": VALUES_COLUMN_NAME,
                "cde_key": target_cde.cde_key,
                "cde_id": target_cde.cde_id,
                "harmonization": "harmonizable",
                "alternatives": [],
            }
        ],
    )


def _encode_harmonize_payload(
    data_commons_key: str,
    external_version_number: str,
    use_cache: bool,
    document: dict[str, object],
    column_mappings: list[ColumnMappingRecord | None],
) -> bytes:
    envelope: dict[str, object] = {
        "schemaVersion": SCHEMA_VERSION,
        "data_commons_key": data_commons_key,
        "external_version_number": external_version_number,
        "use_cache": use_cache,
        "document": document,
    }
    if column_mappings:
        envelope[MANIFEST_COLUMN_MAPPINGS_KEY] = column_mappings

    raw = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    compressed = gzip.compress(raw)
    if len(compressed) > MAX_COMPRESSED_BYTES:
        raise ValueError("compressed harmonization payload exceeds 10 MiB")
    return compressed


def _validate_external_version_number(external_version_number: object) -> str:
    if not isinstance(external_version_number, str):
        raise ValueError("external_version_number must be a non-empty string")
    normalized = external_version_number.strip()
    if not normalized:
        raise ValueError("external_version_number must be a non-empty string")
    if normalized.lower() == "latest":
        raise ValueError("external_version_number must be a concrete external data-model version, not 'latest'")
    return normalized


async def submit_harmonize_job(
    base_url: str,
    api_key: str,
    payload_gz: bytes,
    timeout: float,
    idempotency_key: str | None = None,
) -> httpx.Response:
    """Submit a harmonization job request and return the raw response."""

    url = _build_job_submit_url(base_url)
    headers = {
        API_KEY_HEADER: api_key,
        "Content-Type": "application/octet-stream",
    }
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key

    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.post(url, content=payload_gz, headers=headers)

async def fetch_job_status(
    base_url: str,
    api_key: str,
    job_id: str,
    timeout: float,
) -> httpx.Response:
    """Return the status response for a previously submitted harmonization job."""

    url = _build_job_status_url(base_url, job_id)
    headers = {API_KEY_HEADER: api_key}
    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.get(url, headers=headers)

async def request_mapping_discovery(
    base_url: str,
    api_key: str,
    timeout: float,
    schema: str,
    external_version_number: str,
    columns: list[ColumnSamples],
    top_k: int | None = None,
) -> httpx.Response:
    """Submit column samples for mapping recommendations."""

    url = _build_discovery_url(base_url)
    headers = {
        "Content-Type": "application/json",
        API_KEY_HEADER: api_key,
    }
    body: dict[str, object] = {
        "data_model_key": schema,
        "external_version_number": external_version_number,
        "columns": columns,
    }
    if top_k is not None:
        body["top_k"] = top_k
    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.post(url, headers=headers, json=body)


async def fetch_data_models(
    base_url: str,
    api_key: str,
    timeout: float,
    query: str | None = None,
    include_versions: bool = False,
    include_counts: bool = False,
    limit: int | None = None,
    offset: int = 0,
) -> httpx.Response:
    """Fetch data models from the Data Model Store."""

    url = f"{base_url.rstrip('/')}/data-models"
    headers = {API_KEY_HEADER: api_key}
    params = _build_data_models_params(query, include_versions, include_counts, limit, offset)

    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.get(url, headers=headers, params=params)


def _build_data_models_params(
    query: str | None,
    include_versions: bool,
    include_counts: bool,
    limit: int | None,
    offset: int,
) -> dict[str, str | int]:
    """Build query parameters for data models endpoint."""

    candidates: list[tuple[str, str | int | None]] = [
        ("offset", offset),
        ("q", query),
        ("include_versions", "true" if include_versions else None),
        ("include_counts", "true" if include_counts else None),
        ("limit", limit),
    ]
    return {k: v for k, v in candidates if v is not None}


async def fetch_cdes(
    base_url: str,
    api_key: str,
    timeout: float,
    model_key: str,
    version: str,
    include_description: bool = False,
    query: str | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> httpx.Response:
    """Fetch CDEs for a data model version from the Data Model Store."""

    url = f"{base_url.rstrip('/')}/data-models/{quote(model_key, safe='')}/versions/{quote(version, safe='')}/cdes"
    headers = {API_KEY_HEADER: api_key}
    params: dict[str, str | int] = {"offset": offset}
    if include_description:
        params["include_description"] = "true"
    if query:
        params["q"] = query
    if limit is not None:
        params["limit"] = limit

    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.get(url, headers=headers, params=params)


async def fetch_pvs(
    base_url: str,
    api_key: str,
    timeout: float,
    model_key: str,
    version: str,
    cde_key: str,
    include_inactive: bool = False,
    query: str | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> httpx.Response:
    """Fetch permissible values for a CDE from the Data Model Store."""

    path = (
        f"/data-models/{quote(model_key, safe='')}"
        f"/versions/{quote(version, safe='')}"
        f"/cdes/{quote(cde_key, safe='')}/pvs"
    )
    url = f"{base_url.rstrip('/')}{path}"
    headers = {API_KEY_HEADER: api_key}
    params: dict[str, str | int] = {"offset": offset}
    if include_inactive:
        params["include_inactive"] = "true"
    if query:
        params["q"] = query
    if limit is not None:
        params["limit"] = limit

    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
        return await client.get(url, headers=headers, params=params)

def _build_job_submit_url(base_url: str) -> str:
    base = base_url.rstrip("/")
    return f"{base}/jobs/harmonize"

def _build_job_status_url(base_url: str, job_id: str) -> str:
    base = base_url.rstrip("/")
    return f"{base}/jobs/{quote(job_id, safe='')}"

def _build_discovery_url(base_url: str) -> str:
    base = base_url.rstrip("/")
    return f"{base}/recommend"
