"""Core harmonization workflow functions.

'why': unify sync/async paths via a single async implementation
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import random
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final, TypeAlias, cast

import httpx

from ._errors import HarmonizationInputError, HarmonizationJobError, NetriasAPIUnavailable
from ._http import build_harmonize_payload, build_harmonize_values_payload, fetch_job_status, submit_harmonize_job
from ._io import stream_download_to_file
from ._logging import LOGGER_NAMESPACE
from ._models import CDE, HarmonizationResult, HarmonizedValuesResult, Settings
from ._tabular import TabularFormat, csv_bytes_to_dataset, tabular_format_for_path, write_tabular
from ._validators import next_available_path, validate_manifest_path, validate_output_path, validate_source_path

JSONPrimitive: TypeAlias = str | int | float | bool | None
JSONValue: TypeAlias = JSONPrimitive | Mapping[str, "JSONValue"] | Sequence["JSONValue"]
JOB_POLL_INTERVAL_SECONDS: Final[float] = 3.0
JOB_STATUS_RETRY_MAX_BACKOFF_SECONDS: Final[float] = 30.0
JOB_STATUS_RETRY_JITTER_SECONDS: Final[float] = 1.0
_RETRYABLE_STATUS_CODES: Final[frozenset[int]] = frozenset({429})
_MESSAGE_KEYS: Final[tuple[str, ...]] = (
    "message",
    "detail",
    "error",
    "description",
    "statusMessage",
)


async def harmonize_async(
    settings: Settings,
    source_path: Path,
    manifest: Path | Mapping[str, object],
    data_commons_key: str,
    *,
    external_version_number: str,
    output_path: Path | None = None,
    manifest_output_path: Path | None = None,
    logger: logging.Logger | None = None,
    sheet_name: str | None = None,
    use_cache: bool = True,
) -> HarmonizationResult:
    """Execute harmonization using the asynchronous job API."""

    logger = logger or logging.getLogger(LOGGER_NAMESPACE)
    csv_path = validate_source_path(source_path)
    source_format = tabular_format_for_path(csv_path)
    manifest_input = _resolve_manifest(manifest, manifest_output_path)
    dest = validate_output_path(
        output_path,
        source_name=csv_path.stem,
        allow_versioning=True,
        source_format=source_format,
    )

    started = time.perf_counter()
    status_label = "error"
    job_id: str | None = None
    logger.info("harmonize start: file=%s", csv_path)

    try:
        payload = build_harmonize_payload(
            csv_path,
            manifest_input,
            data_commons_key,
            external_version_number=external_version_number,
            sheet_name=sheet_name,
            use_cache=use_cache,
        )
        source_name = str(csv_path)
        job_id = await _submit_job(settings, payload, source_name, logger)
        final_payload = await _resolve_final_payload(settings, job_id, source_name, logger)
        final_url = _require_final_url(final_payload, source_name, logger)
        manifest_url = _extract_manifest_url(final_payload)
    except HarmonizationJobError as exc:
        status_label = "failed"
        return HarmonizationResult(file_path=dest, status="failed", description=str(exc), job_id=job_id)
    else:
        manifest_path: Path | None = None
        if manifest_url:
            manifest_path = await _download_manifest(manifest_url, dest, settings.timeout, logger)
        result = await _download_final(
            final_url,
            dest,
            settings.timeout,
            csv_path,
            source_format,
            sheet_name,
            logger,
            manifest_path,
            job_id,
        )
        status_label = result.status
        return result
    finally:
        elapsed = time.perf_counter() - started
        logger.info(
            "harmonize finished: file=%s status=%s duration=%.2fs",
            csv_path,
            status_label,
            elapsed,
        )


async def harmonize_values_async(
    settings: Settings,
    values: str | Sequence[str],
    target_cde: CDE,
    target_schema: object,
    external_version_number: str,
    use_cache: bool,
    logger: logging.Logger,
) -> HarmonizedValuesResult:
    """Submit in-memory strings and return a validated value for each input."""

    batch = _normalize_input_values(values)
    target = _validate_target_cde(target_cde)
    if not isinstance(target_schema, str) or not target_schema.strip():
        raise HarmonizationInputError("target_schema must be a non-empty string")
    try:
        payload = build_harmonize_values_payload(
            batch, target, target_schema.strip(), external_version_number, use_cache
        )
    except ValueError as exc:
        raise HarmonizationInputError(str(exc)) from exc

    source_name = "values"
    job_id = await _submit_job(settings, payload, source_name, logger)
    try:
        final_payload = await _resolve_final_payload(settings, job_id, source_name, logger)
        final_url = _require_final_url(final_payload, source_name, logger)
    except HarmonizationJobError as exc:
        raise HarmonizationJobError(f"{exc} (job_id={job_id})") from exc

    output = await _download_harmonized_values(final_url, settings.timeout, job_id, len(batch))
    return HarmonizedValuesResult(values=output, job_id=job_id)


def _normalize_input_values(values: object) -> tuple[str, ...]:
    if isinstance(values, str):
        return (values,)
    if not isinstance(values, Sequence) or isinstance(values, (bytes, bytearray, memoryview)):
        raise HarmonizationInputError("values must be a string or a sequence of strings")
    if not values:
        raise HarmonizationInputError("values must contain at least one string")
    return tuple(_require_string_value(value, index) for index, value in enumerate(values))


def _require_string_value(value: object, index: int) -> str:
    if not isinstance(value, str):
        raise HarmonizationInputError(f"values[{index}] must be a string")
    return value


def _validate_target_cde(cde: object) -> CDE:
    if not isinstance(cde, CDE):
        raise HarmonizationInputError("target_cde must be a CDE")
    key = cast(object, cde.cde_key)
    if not isinstance(key, str) or not key.strip():
        raise HarmonizationInputError("target_cde.cde_key must be a non-empty string")
    if type(cde.cde_id) is not int or cde.cde_id <= 0:
        raise HarmonizationInputError("target_cde.cde_id must be a positive integer")
    return cde


def _resolve_manifest(
    manifest: Path | Mapping[str, object], manifest_output_path: Path | None
) -> Path | Mapping[str, object]:
    if isinstance(manifest, Path):
        return _manifest_from_path(manifest, manifest_output_path)
    return _manifest_from_mapping(manifest, manifest_output_path)


def _manifest_from_path(
    manifest_path: Path, manifest_output_path: Path | None
) -> Path:
    validated = validate_manifest_path(manifest_path)
    if manifest_output_path is None or manifest_output_path == validated:
        return validated
    manifest_output_path.parent.mkdir(parents=True, exist_ok=True)
    _ = manifest_output_path.write_text(
        validated.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    return manifest_output_path


def _manifest_from_mapping(
    manifest: Mapping[str, object], manifest_output_path: Path | None
) -> Path | Mapping[str, object]:
    normalized = _normalize_manifest_mapping(manifest)
    if manifest_output_path is None:
        return normalized
    manifest_output_path.parent.mkdir(parents=True, exist_ok=True)
    _ = manifest_output_path.write_text(
        json.dumps(normalized, indent=2),
        encoding="utf-8",
    )
    return manifest_output_path


def _normalize_manifest_mapping(manifest: Mapping[str, object]) -> dict[str, object]:
    try:
        serialized = json.dumps(manifest)
    except TypeError as exc:  # pragma: no cover - guarded by tests
        raise ValueError("manifest mapping must be JSON-serializable") from exc
    return cast(dict[str, object], json.loads(serialized))


async def _submit_job(
    settings: Settings,
    payload: bytes,
    source_name: str,
    logger: logging.Logger,
) -> str:
    response = await _submit_job_http(
        base_url=settings.harmonization_url,
        api_key=settings.api_key,
        timeout=settings.timeout,
        payload=payload,
        source_name=source_name,
        logger=logger,
    )
    _ensure_submit_success(response, source_name, logger)
    payload_mapping = _json_mapping(response)
    if not payload_mapping:
        logger.error("harmonize submit response was not JSON: source=%s", source_name)
        raise HarmonizationJobError("harmonization job response was not JSON")
    job_id = _string_field(payload_mapping, "job_id")
    if not job_id:
        logger.error("harmonize submit response missing job_id: source=%s body=%s", source_name, payload_mapping)
        raise HarmonizationJobError("harmonization job response missing job_id")
    logger.info("harmonize job queued: source=%s job_id=%s", source_name, job_id)
    return job_id


async def _submit_job_http(
    base_url: str,
    api_key: str,
    timeout: float,
    payload: bytes,
    source_name: str,
    logger: logging.Logger,
) -> httpx.Response:
    try:
        return await submit_harmonize_job(
            base_url=base_url,
            api_key=api_key,
            payload_gz=payload,
            timeout=timeout,
        )
    except httpx.TimeoutException as exc:
        logger.error("harmonize submit timeout: source=%s err=%s", source_name, exc)
        raise HarmonizationJobError("harmonization submit request timed out") from exc
    except httpx.HTTPError as exc:
        logger.error("harmonize submit transport error: source=%s err=%s", source_name, exc)
        raise NetriasAPIUnavailable(f"transport error: {exc}") from exc


def _ensure_submit_success(response: httpx.Response, source_name: str, logger: logging.Logger) -> None:
    if response.status_code < 400:
        return
    message, payload_for_log = _error_description(
        status=response.status_code,
        body_text=response.text,
        default="harmonization submit failed",
    )
    logger.error(
        "harmonize submit failed: source=%s status=%s body=%s",
        source_name,
        response.status_code,
        _formatted_body(payload_for_log),
    )
    raise HarmonizationJobError(message)


async def _resolve_final_payload(
    settings: Settings,
    job_id: str,
    source_name: str,
    logger: logging.Logger,
) -> Mapping[str, JSONValue]:
    timeout = settings.timeout
    started = time.monotonic()
    deadline = started + timeout
    poll_interval = max(1.0, min(JOB_POLL_INTERVAL_SECONDS, timeout / 60 if timeout else JOB_POLL_INTERVAL_SECONDS))
    transient_failures = 0

    while time.monotonic() < deadline:
        elapsed = time.monotonic() - started
        response = await _job_status_response_or_none(
            base_url=settings.harmonization_url,
            api_key=settings.api_key,
            job_id=job_id,
            timeout=timeout,
            source_name=source_name,
            logger=logger,
            elapsed=elapsed,
        )
        if response is None:
            transient_failures += 1
            await _sleep_for_retryable_status_failure(poll_interval, transient_failures, deadline)
            continue

        transient_failures = 0
        payload = _interpret_job_status(response, source_name, logger)
        if payload is None:
            logger.info(
                "harmonize job polling: source=%s job_id=%s status=pending elapsed=%.2fs",
                source_name,
                job_id,
                elapsed,
            )
            await asyncio.sleep(poll_interval)
            continue
        logger.info(
            "harmonize job polling: source=%s job_id=%s status=%s elapsed=%.2fs",
            source_name,
            job_id,
            payload.get("status"),
            elapsed,
        )
        return payload

    total_elapsed = time.monotonic() - started
    logger.error("harmonize job polling timed out: source=%s job_id=%s elapsed=%.2fs", source_name, job_id, total_elapsed)
    raise HarmonizationJobError(f"harmonization job polling timed out for job_id={job_id}")


async def _job_status_response_or_none(
    base_url: str,
    api_key: str,
    job_id: str,
    timeout: float,
    source_name: str,
    logger: logging.Logger,
    elapsed: float,
) -> httpx.Response | None:
    try:
        response = await fetch_job_status(base_url=base_url, api_key=api_key, job_id=job_id, timeout=timeout)
    except (httpx.TimeoutException, httpx.HTTPError) as exc:
        logger.warning(
            "harmonize job status retryable transport failure: source=%s job_id=%s elapsed=%.2fs err=%s",
            source_name,
            job_id,
            elapsed,
            exc,
        )
        return None

    if _is_retryable_status_response(response):
        message, payload_for_log = _error_description(
            status=response.status_code,
            body_text=response.text,
            default="harmonization job status temporarily unavailable",
        )
        logger.warning(
            "harmonize job status retryable response: source=%s job_id=%s status=%s elapsed=%.2fs message=%s body=%s",
            source_name,
            job_id,
            response.status_code,
            elapsed,
            message,
            _formatted_body(payload_for_log),
        )
        return None
    return response


def _is_retryable_status_response(response: httpx.Response) -> bool:
    return response.status_code in _RETRYABLE_STATUS_CODES or 500 <= response.status_code < 600


async def _sleep_for_retryable_status_failure(
    poll_interval: float,
    transient_failures: int,
    deadline: float,
) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return
    delay = _status_retry_delay(poll_interval, transient_failures)
    await asyncio.sleep(min(delay, remaining))


def _status_retry_delay(poll_interval: float, transient_failures: int) -> float:
    exponential_delay = poll_interval * (2.0 ** max(0, transient_failures - 1))
    bounded_delay = min(exponential_delay, JOB_STATUS_RETRY_MAX_BACKOFF_SECONDS)
    jitter = random.uniform(0, JOB_STATUS_RETRY_JITTER_SECONDS)
    return min(bounded_delay + jitter, JOB_STATUS_RETRY_MAX_BACKOFF_SECONDS)


def _interpret_job_status(response: httpx.Response, source_name: str, logger: logging.Logger) -> Mapping[str, JSONValue] | None:
    if response.status_code == 404:
        return None

    payload = _validated_status_payload(response, source_name, logger)
    state = _job_state(payload)
    if state == "FAILED":
        message = _job_failure_message(payload)
        logger.error("harmonize job failed: source=%s message=%s", source_name, message)
        raise HarmonizationJobError(message)
    if state == "SUCCEEDED":
        return payload
    return None


def _validated_status_payload(response: httpx.Response, source_name: str, logger: logging.Logger) -> Mapping[str, JSONValue]:
    if response.status_code >= 400:
        message, payload_for_log = _error_description(
            status=response.status_code,
            body_text=response.text,
            default="harmonization job status failed",
        )
        logger.error(
            "harmonize job status failed: source=%s status=%s body=%s",
            source_name,
            response.status_code,
            _formatted_body(payload_for_log),
        )
        raise HarmonizationJobError(message)

    payload = _json_mapping(response)
    if not payload:
        logger.error("harmonize job status response was not JSON: source=%s", source_name)
        raise HarmonizationJobError("harmonization job status response was not JSON")
    return payload


def _job_state(payload: Mapping[str, JSONValue]) -> str:
    status_value = (_string_field(payload, "status") or "").upper()
    if status_value == "SUCCEEDED":
        return "SUCCEEDED"
    if status_value == "FAILED":
        return "FAILED"
    return "PENDING"


def _require_final_url(
    payload: Mapping[str, JSONValue],
    source_name: str,
    logger: logging.Logger,
) -> str:
    final_url = _string_field(payload, "final_url")
    if final_url:
        return final_url
    logger.error("harmonize job missing final_url: source=%s payload=%s", source_name, payload)
    raise HarmonizationJobError("harmonization job completed without a download URL")


def _extract_manifest_url(payload: Mapping[str, JSONValue]) -> str | None:
    """Returns manifest_url if present, None otherwise (optional download)."""
    return _string_field(payload, "manifest_url")


def _manifest_destination(harmonized_dest: Path) -> Path:
    candidate = harmonized_dest.with_suffix(".manifest.parquet")
    return next_available_path(candidate)


async def _download_manifest(
    manifest_url: str,
    harmonized_dest: Path,
    timeout: float,
    logger: logging.Logger,
) -> Path | None:
    """Download manifest parquet to same directory as CSV output."""
    manifest_dest = _manifest_destination(harmonized_dest)
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
            async with client.stream("GET", manifest_url) as response:
                if 200 <= response.status_code < 300:
                    _ = await stream_download_to_file(response, manifest_dest)
                    logger.info("manifest downloaded: %s", manifest_dest)
                    return manifest_dest
                logger.warning("manifest download failed: status=%s", response.status_code)
                return None
    except (httpx.HTTPError, OSError) as exc:
        logger.warning("manifest download error: %s", exc)
        return None


async def _download_final(
    final_url: str,
    dest: Path,
    timeout: float,
    csv_path: Path,
    source_format: TabularFormat,
    sheet_name: str | None,
    logger: logging.Logger,
    manifest_path: Path | None = None,
    job_id: str | None = None,
) -> HarmonizationResult:
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
            async with client.stream("GET", final_url) as response:
                if 200 <= response.status_code < 300:
                    await _write_successful_download(response, dest, source_format, csv_path, sheet_name)
                    logger.info("harmonize complete: file=%s -> %s", csv_path, dest)
                    return HarmonizationResult(
                        file_path=dest,
                        status="succeeded",
                        description="harmonization succeeded",
                        job_id=job_id,
                        manifest_path=manifest_path,
                    )

                body_bytes = await response.aread()
                description = _download_error_message(response.status_code, body_bytes)
                logger.error(
                    "harmonize download failed: file=%s status=%s body=%s",
                    csv_path,
                    response.status_code,
                    _formatted_body(_payload_for_logging(body_bytes)),
                )
                return HarmonizationResult(
                    file_path=dest,
                    status="failed",
                    description=description,
                    job_id=job_id,
                    manifest_path=manifest_path,
                )
    except httpx.TimeoutException as exc:
        logger.error("harmonize download timeout: file=%s err=%s", csv_path, exc)
        return HarmonizationResult(
            file_path=dest,
            status="timeout",
            description="download timed out",
            job_id=job_id,
            manifest_path=manifest_path,
        )
    except httpx.HTTPError as exc:
        logger.error("harmonize download transport error: file=%s err=%s", csv_path, exc)
        raise NetriasAPIUnavailable(f"transport error: {exc}") from exc


async def _download_harmonized_values(
    url: str, timeout: float, job_id: str, expected_count: int
) -> tuple[str, ...]:
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout)) as client:
            response = await client.get(url)
    except httpx.TimeoutException as exc:
        raise HarmonizationJobError(f"harmonized values download timed out (job_id={job_id})") from exc
    except httpx.HTTPError as exc:
        raise NetriasAPIUnavailable(f"could not download harmonized values (job_id={job_id})") from exc
    if not response.is_success:
        raise HarmonizationJobError(f"harmonized values download failed (HTTP {response.status_code}, job_id={job_id})")
    return _parse_harmonized_values(response.content, expected_count, job_id)


def _parse_harmonized_values(content: bytes, expected_count: int, job_id: str) -> tuple[str, ...]:
    try:
        reader = csv.reader(io.StringIO(content.decode("utf-8-sig"), newline=""), strict=True)
        header = next(reader, None)
        rows = list(reader)
    except (UnicodeDecodeError, csv.Error) as exc:
        raise HarmonizationJobError(f"harmonized values output is invalid CSV (job_id={job_id})") from exc

    if header is None or len(header) != 1 or any(len(row) != 1 for row in rows):
        raise HarmonizationJobError(f"harmonized values output must have one column (job_id={job_id})")
    if len(rows) != expected_count:
        raise HarmonizationJobError(
            f"harmonized values output expected {expected_count} data rows, got {len(rows)} (job_id={job_id})"
        )
    return tuple(value for (value,) in rows)


async def _write_successful_download(
    response: httpx.Response,
    dest: Path,
    source_format: TabularFormat,
    source_path: Path,
    sheet_name: str | None,
) -> None:
    if source_format == TabularFormat.CSV:
        _ = await stream_download_to_file(response, dest)
        return
    body_bytes = await response.aread()
    dataset = csv_bytes_to_dataset(body_bytes, source_format, sheet_name=sheet_name)
    template_path = source_path if source_format == TabularFormat.XLSX else None
    write_tabular(dest, dataset, template_path=template_path)


def _error_description(status: int, body_text: str, default: str) -> tuple[str, JSONValue | str]:
    parsed = _try_parse_json(body_text)
    message = _message_from_mapping(parsed if isinstance(parsed, Mapping) else None)
    if not message:
        hint = _failure_hint(status)
        if hint:
            message = hint
    description = message or default
    payload_for_log: JSONValue | str = parsed if parsed is not None else body_text
    return description, payload_for_log


def _json_mapping(response: httpx.Response) -> Mapping[str, JSONValue]:
    try:
        data = cast(object, response.json())
    except (json.JSONDecodeError, ValueError):
        return {}
    if isinstance(data, Mapping):
        return cast(Mapping[str, JSONValue], data)
    return {}


def _string_field(payload: Mapping[str, JSONValue], key: str) -> str | None:
    value = payload.get(key)
    if isinstance(value, str):
        stripped = value.strip()
        if stripped:
            return stripped
    return None


def _job_failure_message(payload: Mapping[str, JSONValue]) -> str:
    direct = _message_from_mapping(payload)
    if direct:
        return direct
    for key in ("statusReason", "failureReason", "errorMessage"):
        text = _string_field(payload, key)
        if text:
            return text
    return "harmonization job failed"


def _download_error_message(status: int, body: bytes) -> str:
    payload = _payload_for_logging(body)
    message = _message_from_mapping(payload if isinstance(payload, Mapping) else None)
    if message:
        return message
    hint = _failure_hint(status)
    if hint:
        return hint
    return f"harmonization download failed (HTTP {status})"


def _message_from_mapping(payload: Mapping[str, JSONValue] | None) -> str | None:
    direct = _direct_message(payload)
    if direct:
        return direct
    return _message_from_body_field(payload)


def _direct_message(payload: Mapping[str, JSONValue] | None) -> str | None:
    if payload is None:
        return None
    for key in _MESSAGE_KEYS:
        text = _coerce_message(payload.get(key))
        if text:
            return text
    return None


def _message_from_body_field(payload: Mapping[str, JSONValue] | None) -> str | None:
    body_mapping = _body_mapping(payload)
    if body_mapping is None:
        return None
    return _message_from_mapping(body_mapping)


def _coerce_message(value: JSONValue | None) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped:
            return stripped
    return None


def _body_mapping(payload: Mapping[str, JSONValue] | None) -> Mapping[str, JSONValue] | None:
    if payload is None:
        return None
    body = payload.get("body")
    if isinstance(body, str):
        parsed = _try_parse_json(body)
        return parsed if isinstance(parsed, Mapping) else None
    if isinstance(body, Mapping):
        return cast(Mapping[str, JSONValue], body)
    return None


def _payload_for_logging(body: bytes) -> JSONValue | str:
    text = body.decode("utf-8", errors="replace")
    parsed = _try_parse_json(text)
    return parsed if parsed is not None else text


def _failure_hint(status: int) -> str | None:
    if status in {401, 403}:
        return "harmonization request was rejected (check API credentials and permissions)"
    if status == 404:
        return "harmonization endpoint not found (confirm base URL/path)"
    if 500 <= status < 600:
        return "harmonization service encountered an internal error"
    return None


def _formatted_body(payload: JSONValue | str) -> str:
    if isinstance(payload, str):
        return _formatted_string_body(payload)
    if isinstance(payload, (dict, list)):
        return _render_json(payload)
    return _truncate(str(payload))


def _formatted_string_body(raw: str) -> str:
    parsed = _try_parse_json(raw)
    if isinstance(parsed, (dict, list)):
        return _render_json(parsed)
    return _truncate(raw)


def _try_parse_json(raw: str) -> JSONValue | None:
    try:
        return cast(JSONValue, json.loads(raw))
    except (json.JSONDecodeError, ValueError):
        return None


def _render_json(data: Mapping[str, JSONValue] | Sequence[JSONValue]) -> str:
    return _truncate(json.dumps(data, indent=2, sort_keys=True))


def _truncate(text: str, limit: int = 2000) -> str:
    if len(text) <= limit:
        return text
    return f"{text[: limit - 1]}…"
