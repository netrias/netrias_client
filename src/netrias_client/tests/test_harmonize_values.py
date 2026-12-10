"""Exercise direct value harmonization through the public SDK."""

from __future__ import annotations

import gzip
import json
from collections.abc import Sequence
from pathlib import Path
from typing import cast

import httpx
import pytest

from netrias_client import CDE, HarmonizationInputError, HarmonizationJobError, NetriasClient

from ._utils import EXTERNAL_VERSION_NUMBER, MockTransportCapture, install_mock_transport, job_success

_TARGET_CDE = CDE(cde_key="tissue_or_organ_of_origin", cde_id=445, cde_version_id=919)


def test_harmonize_one_string(
    configured_client: NetriasClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Given a successful job and an empty working directory
    configured_client.configure(base_url="https://data-chord.example")
    capture = job_success(chunks=(b"value\nLung\n",), manifest_url="https://mock.netrias/manifest")
    install_mock_transport(monkeypatch, capture)
    monkeypatch.chdir(tmp_path)

    # When the caller harmonizes a single string
    result = configured_client.harmonize_values(
        "lung", target_cde=_TARGET_CDE, target_schema="gc", external_version_number=EXTERNAL_VERSION_NUMBER
    )

    # Then the SDK submits exactly one value and returns its output and job ID in memory
    assert result.values == ("Lung",)
    assert result.job_id == "job-123"
    assert [(request.method, str(request.url)) for request in capture.requests] == [
        ("POST", "https://data-chord.example/api/v1/jobs/harmonize"),
        ("GET", "https://data-chord.example/api/v1/jobs/job-123"),
        ("GET", "https://mock.netrias/result.csv"),
    ]
    submit, status, output = capture.requests
    assert submit.headers["x-api-key"] == status.headers["x-api-key"] == "test-api-key"
    assert output.headers.get("x-api-key") is None
    assert json.loads(gzip.decompress(submit.content)) == {
        "schemaVersion": "1.0",
        "data_commons_key": "gc",
        "external_version_number": EXTERNAL_VERSION_NUMBER,
        "use_cache": True,
        "document": {"name": "values.csv", "sheetName": None, "header": ["value"], "rows": [["lung"]]},
        "column_mappings": [
            {
                "column_name": "value",
                "cde_key": "tissue_or_organ_of_origin",
                "cde_id": 445,
                "harmonization": "harmonizable",
                "alternatives": [],
            }
        ],
    }
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_harmonize_values_preserves_order_and_duplicates(
    configured_client: NetriasClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Given a batch with duplicate and special values and a CSV result with quoted fields
    values = (" lung ", 'café, "a"\r\nb', "", " lung ")
    output = 'value\r\nLung\r\n"café, ""a""\r\nb"\r\n""\r\nLung\r\n'.encode()
    capture = job_success(chunks=(output,))
    install_mock_transport(monkeypatch, capture)
    monkeypatch.chdir(tmp_path)

    # When the caller runs the async method with cache disabled
    result = await configured_client.harmonize_values_async(
        values,
        target_cde=_TARGET_CDE,
        target_schema="gc",
        external_version_number=EXTERNAL_VERSION_NUMBER,
        use_cache=False,
    )

    # Then the server receives every input verbatim and each result keeps its input position
    assert result.values == ("Lung", 'café, "a"\r\nb', "", "Lung")
    assert result.job_id == "job-123"
    assert [request.method for request in capture.requests] == ["POST", "GET", "GET"]
    payload = cast(dict[str, object], json.loads(gzip.decompress(capture.requests[0].content)))
    document = cast(dict[str, object], payload["document"])
    assert document["rows"] == [[" lung "], ['café, "a"\r\nb'], [""], [" lung "]]
    assert payload["use_cache"] is False
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("values", "cde", "schema", "version", "use_cache", "message"),
    [
        ([], _TARGET_CDE, "gc", EXTERNAL_VERSION_NUMBER, True, "at least one string"),
        (["lung", 1], _TARGET_CDE, "gc", EXTERNAL_VERSION_NUMBER, True, r"values\[1\] must be a string"),
        (b"lung", _TARGET_CDE, "gc", EXTERNAL_VERSION_NUMBER, True, "string or a sequence of strings"),
        ("lung", CDE(cde_key="", cde_id=445, cde_version_id=919), "gc", EXTERNAL_VERSION_NUMBER, True, "cde_key"),
        ("lung", CDE(cde_key="tissue_or_organ_of_origin", cde_id=0, cde_version_id=919), "gc", EXTERNAL_VERSION_NUMBER, True, "cde_id"),
        ("lung", _TARGET_CDE, " ", EXTERNAL_VERSION_NUMBER, True, "target_schema"),
        ("lung", _TARGET_CDE, "gc", "latest", True, "concrete external data-model version"),
        ("lung", _TARGET_CDE, "gc", EXTERNAL_VERSION_NUMBER, "false", "use_cache must be a bool"),
    ],
)
def test_harmonize_values_rejects_invalid_input_before_submission(
    configured_client: NetriasClient,
    monkeypatch: pytest.MonkeyPatch,
    values: object,
    cde: CDE,
    schema: str,
    version: str,
    use_cache: object,
    message: str,
) -> None:
    # Given invalid input and a transport that records any request
    capture = job_success(chunks=(b"value\nLung\n",))
    install_mock_transport(monkeypatch, capture)

    # When the caller tries to harmonize the input
    with pytest.raises(HarmonizationInputError, match=message):
        _ = configured_client.harmonize_values(
            cast(str | Sequence[str], values),
            target_cde=cde,
            target_schema=schema,
            external_version_number=version,
            use_cache=cast(bool, use_cache),
        )

    # Then validation stops the call before any HTTP request
    assert capture.requests == []


@pytest.mark.parametrize(
    ("output", "message"),
    [
        (b"value\n", "expected 1 data row"),
        (b"value\nLung\nKidney\n", "expected 1 data row"),
        (b"value\nLung,other\n", "one column"),
        (b"<!doctype html>\n<html>unavailable</html>\n", "one column named"),
        (b'value\n"unterminated', "invalid CSV"),
    ],
)
def test_harmonize_values_rejects_malformed_output(
    configured_client: NetriasClient, monkeypatch: pytest.MonkeyPatch, output: bytes, message: str
) -> None:
    # Given a successful job that returns an invalid CSV result
    capture = job_success(chunks=(output,))
    install_mock_transport(monkeypatch, capture)

    # When the caller requests its harmonized value
    with pytest.raises(HarmonizationJobError, match=f"{message}.*job-123"):
        _ = configured_client.harmonize_values(
            "lung", target_cde=_TARGET_CDE, target_schema="gc", external_version_number=EXTERNAL_VERSION_NUMBER
        )

    # Then the SDK reports the issue with the job ID after fetching the result
    assert [request.method for request in capture.requests] == ["POST", "GET", "GET"]


@pytest.mark.parametrize(
    ("status_payload", "output_status", "message", "expected_methods"),
    [
        ({"status": "FAILED", "errorMessage": "target unavailable"}, 200, "target unavailable", ["POST", "GET"]),
        (
            {"status": "SUCCEEDED", "final_url": "https://mock.netrias:wrong/result.csv"},
            200,
            "invalid download URL",
            ["POST", "GET"],
        ),
        (
            {"status": "SUCCEEDED", "final_url": "https://mock.netrias/result.csv"},
            403,
            "download failed.*403",
            ["POST", "GET", "GET"],
        ),
    ],
)
def test_harmonize_values_reports_job_and_download_failures(
    configured_client: NetriasClient,
    monkeypatch: pytest.MonkeyPatch,
    status_payload: dict[str, str],
    output_status: int,
    message: str,
    expected_methods: list[str],
) -> None:
    # Given a job service that reports a failure or returns an unavailable result
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return httpx.Response(202, json={"job_id": "job-456"})
        if request.url.path.endswith("/jobs/job-456"):
            return httpx.Response(200, json=status_payload)
        assert str(request.url) == "https://mock.netrias/result.csv"
        return httpx.Response(output_status)

    install_mock_transport(monkeypatch, MockTransportCapture(httpx.MockTransport(handler), requests))

    # When the caller requests a harmonized value
    with pytest.raises(HarmonizationJobError, match=f"{message}.*job-456"):
        _ = configured_client.harmonize_values(
            "lung", target_cde=_TARGET_CDE, target_schema="gc", external_version_number=EXTERNAL_VERSION_NUMBER
        )

    # Then the request sequence stops at the failing step
    assert [request.method for request in requests] == expected_methods
