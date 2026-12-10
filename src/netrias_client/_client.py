"""Coordinate stateful access to discovery and harmonization APIs.

'why': provide a single, inspectable entry point that captures configuration once
and exposes typed discovery and harmonization helpers (sync/async) for consumers
"""
from __future__ import annotations

import logging
import threading
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

from ._async_utils import run_sync
from ._config import Environment, build_settings
from ._core import harmonize_async as _harmonize_async
from ._core import harmonize_values_async as _harmonize_values_async
from ._data_model_store import (
    get_pv_set_async as _get_pv_set_async,
    list_cdes_async as _list_cdes_async,
    list_data_models_async as _list_data_models_async,
)
from ._discovery import discover_mapping_from_tabular_async as _discover_mapping_from_tabular_async
from ._logging import LOGGER_NAMESPACE, configure_logger
from ._models import (
    CDE,
    ColumnKeyedManifestPayload,
    DataModel,
    HarmonizationResult,
    HarmonizedValuesResult,
    OperationContext,
    Settings,
)


class NetriasClient:
    """Expose discovery and harmonization workflows behind instance state.

    A `NetriasClient` manages configuration snapshots (API key, URLs, thresholds,
    bypass preferences) and threads them through every outbound call. Consumers
    instantiate a client with an API key and optionally call :meth:`configure`
    to adjust non-default settings.
    """

    def __init__(self, api_key: str, environment: Environment | None = None) -> None:
        """Initialize the client with an API key and default settings."""

        self._lock: threading.Lock = threading.Lock()
        self._logger_name: str = f"{LOGGER_NAMESPACE}.instance.{uuid4().hex[:8]}"
        self._environment: Environment | None = environment

        settings = build_settings(api_key=api_key, environment=environment)
        logger = configure_logger(
            self._logger_name,
            settings.log_level,
            settings.log_directory,
        )
        self._settings: Settings = settings
        self._logger: logging.Logger = logger

    def configure(
        self,
        timeout: float | None = None,
        log_level: str | None = None,
        discovery_use_gateway_bypass: bool | None = None,
        discovery_use_async_api: bool | None = None,
        log_directory: Path | str | None = None,
        discovery_url: str | None = None,
        harmonization_url: str | None = None,
        data_model_store_url: str | None = None,
        base_url: str | None = None,
    ) -> None:
        """Update settings; ``base_url`` selects one DataChord deployment."""

        current = self._settings
        current_dms_url = (
            current.data_model_store_endpoints.base_url
            if current.data_model_store_endpoints
            else None
        )
        bypass = (
            discovery_use_gateway_bypass
            if discovery_use_gateway_bypass is not None
            else current.discovery_use_gateway_bypass
        )
        selected_discovery_url = (
            discovery_url
            if discovery_url is not None or base_url is not None
            else current.discovery_url
        )
        selected_harmonization_url = (
            harmonization_url
            if harmonization_url is not None or base_url is not None
            else current.harmonization_url
        )
        settings = build_settings(
            api_key=current.api_key,
            timeout=timeout if timeout is not None else current.timeout,
            log_level=log_level if log_level is not None else current.log_level.value,
            discovery_use_gateway_bypass=bypass,
            discovery_use_async_api=(
                discovery_use_async_api if discovery_use_async_api is not None else current.discovery_use_async_api
            ),
            log_directory=log_directory if log_directory is not None else current.log_directory,
            base_url=base_url,
            discovery_url=selected_discovery_url,
            harmonization_url=selected_harmonization_url,
            data_model_store_url=data_model_store_url if data_model_store_url is not None else current_dms_url,
            environment=self._environment,
        )
        logger = configure_logger(
            self._logger_name,
            settings.log_level,
            settings.log_directory,
        )
        with self._lock:
            self._settings = settings
            self._logger = logger

    @property
    def settings(self) -> Settings:
        """Return a defensive copy of the current settings.

        'why': aid observability without exposing internal state for mutation
        """

        return self._snapshot_settings()

    async def discover_mapping_from_tabular_async(
        self,
        source_path: Path,
        target_schema: str,
        external_version_number: str,
        sample_limit: int = 25,
        top_k: int = 3,
        confidence_threshold: float | None = None,
        sheet_name: str | None = None,
        generate_raw_overlap_report: bool = False,
        overlap_report_output_dir: Path | None = None,
    ) -> ColumnKeyedManifestPayload:
        """Derive column samples from a tabular file and return mappings by column key.

        When generate_raw_overlap_report is True, compares raw column values against
        full CDE permissible value sets and writes overlap_report.json and
        overlap_report.csv to overlap_report_output_dir (defaults to 'output/').
        Supports all tabular formats handled by read_tabular (CSV, Excel),
        including sheet_name selection for multi-sheet files.
        """
        ctx = self._snapshot_context()
        return await _discover_mapping_from_tabular_async(
            settings=ctx.settings,
            source_path=source_path,
            target_schema=target_schema,
            external_version_number=external_version_number,
            sample_limit=sample_limit,
            logger=ctx.logger,
            top_k=top_k,
            confidence_threshold=confidence_threshold,
            sheet_name=sheet_name,
            generate_raw_overlap_report=generate_raw_overlap_report,
            overlap_report_output_dir=overlap_report_output_dir,
        )

    def discover_mapping_from_tabular(
        self,
        source_path: Path,
        target_schema: str,
        external_version_number: str,
        sample_limit: int = 25,
        top_k: int = 3,
        confidence_threshold: float | None = None,
        sheet_name: str | None = None,
        generate_raw_overlap_report: bool = False,
        overlap_report_output_dir: Path | None = None,
    ) -> ColumnKeyedManifestPayload:
        """Sync delegate for :meth:`discover_mapping_from_tabular_async`."""

        return run_sync(
            self.discover_mapping_from_tabular_async(
                source_path=source_path,
                target_schema=target_schema,
                external_version_number=external_version_number,
                sample_limit=sample_limit,
                top_k=top_k,
                confidence_threshold=confidence_threshold,
                sheet_name=sheet_name,
                generate_raw_overlap_report=generate_raw_overlap_report,
                overlap_report_output_dir=overlap_report_output_dir,
            )
        )

    async def harmonize_async(
        self,
        source_path: Path,
        manifest: Path | Mapping[str, object],
        target_schema: str,
        *,
        external_version_number: str,
        output_path: Path | None = None,
        manifest_output_path: Path | None = None,
        sheet_name: str | None = None,
        use_cache: bool = True,
    ) -> HarmonizationResult:
        """Execute the harmonization workflow asynchronously."""

        ctx = self._snapshot_context()
        return await _harmonize_async(
            settings=ctx.settings,
            source_path=source_path,
            manifest=manifest,
            data_commons_key=target_schema,
            external_version_number=external_version_number,
            output_path=output_path,
            manifest_output_path=manifest_output_path,
            logger=ctx.logger,
            sheet_name=sheet_name,
            use_cache=use_cache,
        )

    def harmonize(
        self,
        source_path: Path,
        manifest: Path | Mapping[str, object],
        target_schema: str,
        *,
        external_version_number: str,
        output_path: Path | None = None,
        manifest_output_path: Path | None = None,
        sheet_name: str | None = None,
        use_cache: bool = True,
    ) -> HarmonizationResult:
        """Sync delegate for :meth:`harmonize_async`."""

        return run_sync(
            self.harmonize_async(
                source_path=source_path,
                manifest=manifest,
                target_schema=target_schema,
                external_version_number=external_version_number,
                output_path=output_path,
                manifest_output_path=manifest_output_path,
                sheet_name=sheet_name,
                use_cache=use_cache,
            )
        )

    async def harmonize_values_async(
        self,
        values: str | Sequence[str],
        target_cde: CDE,
        target_schema: str,
        external_version_number: str,
        use_cache: bool = True,
    ) -> HarmonizedValuesResult:
        """Harmonize values for one CDE and return the results in input order."""

        ctx = self._snapshot_context()
        return await _harmonize_values_async(
            settings=ctx.settings,
            values=values,
            target_cde=target_cde,
            target_schema=target_schema,
            external_version_number=external_version_number,
            use_cache=use_cache,
            logger=ctx.logger,
        )

    def harmonize_values(
        self,
        values: str | Sequence[str],
        target_cde: CDE,
        target_schema: str,
        external_version_number: str,
        use_cache: bool = True,
    ) -> HarmonizedValuesResult:
        """Synchronously harmonize one string or a batch for one CDE."""

        return run_sync(
            self.harmonize_values_async(
                values=values,
                target_cde=target_cde,
                target_schema=target_schema,
                external_version_number=external_version_number,
                use_cache=use_cache,
            )
        )

    async def list_data_models_async(
        self,
        query: str | None = None,
        include_versions: bool = False,
        include_counts: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[DataModel, ...]:
        """Fetch data models from the Data Model Store."""

        settings = self._snapshot_settings()
        return await _list_data_models_async(
            settings=settings,
            query=query,
            include_versions=include_versions,
            include_counts=include_counts,
            limit=limit,
            offset=offset,
        )

    def list_data_models(
        self,
        query: str | None = None,
        include_versions: bool = False,
        include_counts: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[DataModel, ...]:
        """Sync delegate for :meth:`list_data_models_async`."""

        return run_sync(
            self.list_data_models_async(
                query=query,
                include_versions=include_versions,
                include_counts=include_counts,
                limit=limit,
                offset=offset,
            )
        )

    async def list_cdes_async(
        self,
        model_key: str,
        version: str,
        include_description: bool = False,
        query: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[CDE, ...]:
        """Fetch CDEs for a data model version from the Data Model Store."""

        settings = self._snapshot_settings()
        return await _list_cdes_async(
            settings=settings,
            model_key=model_key,
            version=version,
            include_description=include_description,
            query=query,
            limit=limit,
            offset=offset,
        )

    def list_cdes(
        self,
        model_key: str,
        version: str,
        include_description: bool = False,
        query: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[CDE, ...]:
        """Sync delegate for :meth:`list_cdes_async`."""

        return run_sync(
            self.list_cdes_async(
                model_key=model_key,
                version=version,
                include_description=include_description,
                query=query,
                limit=limit,
                offset=offset,
            )
        )

    async def get_pv_set_async(
        self,
        model_key: str,
        version: str,
        cde_key: str,
        include_inactive: bool = False,
    ) -> frozenset[str]:
        """Return permissible values for a CDE as a frozenset for O(1) membership."""

        settings = self._snapshot_settings()
        return await _get_pv_set_async(
            settings=settings,
            model_key=model_key,
            version=version,
            cde_key=cde_key,
            include_inactive=include_inactive,
        )

    def get_pv_set(
        self,
        model_key: str,
        version: str,
        cde_key: str,
        include_inactive: bool = False,
    ) -> frozenset[str]:
        """Sync delegate for :meth:`get_pv_set_async`."""

        return run_sync(
            self.get_pv_set_async(
                model_key=model_key,
                version=version,
                cde_key=cde_key,
                include_inactive=include_inactive,
            )
        )

    def _snapshot_settings(self) -> Settings:
        with self._lock:
            return replace(self._settings)

    def _snapshot_context(self) -> OperationContext:
        """Return an atomic snapshot of settings and logger.

        'why': ensure settings and logger are consistent for thread-safe operations
        """

        with self._lock:
            return OperationContext(
                settings=replace(self._settings),
                logger=self._logger,
            )
