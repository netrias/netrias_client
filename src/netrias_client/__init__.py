"""Expose the Netrias client facade and package metadata."""

from __future__ import annotations

from ._client import NetriasClient
from ._config import Environment
from ._logging import LOGGER_NAMESPACE
from ._errors import (
    ClientConfigurationError,
    DataModelStoreError,
    FileValidationError,
    HarmonizationInputError,
    HarmonizationJobError,
    MappingDiscoveryError,
    MappingValidationError,
    NetriasAPIUnavailable,
    NetriasClientError,
    OutputLocationError,
)
from ._models import (
    CDE,
    AlternativeEntry,
    ColumnKeyedManifestPayload,
    ColumnMappingRecord,
    ColumnSamples,
    DataModel,
    DataModelVersion,
    Harmonization,
    HarmonizationResult,
    HarmonizedValuesResult,
    ManifestPayload,
)
from ._tabular import (
    SUPPORTED_TABULAR_FORMATS,
    SUPPORTED_TABULAR_SUFFIXES,
    TabularColumn,
    TabularDataset,
    TabularFormat,
    WorkbookSheet,
    column_key_for_index,
    dataset_from_rows,
    get_tabular_format,
    is_supported_tabular_content_type,
    list_workbook_sheets,
    read_tabular,
    write_tabular,
)

__all__ = [
    # Client
    "Environment",
    "LOGGER_NAMESPACE",
    "NetriasClient",
    # Data models
    "DataModel",
    "DataModelVersion",
    "CDE",
    "HarmonizationResult",
    "HarmonizedValuesResult",
    # Manifest wire shapes
    "AlternativeEntry",
    "ColumnKeyedManifestPayload",
    "ColumnMappingRecord",
    "ColumnSamples",
    "Harmonization",
    "ManifestPayload",
    "SUPPORTED_TABULAR_FORMATS",
    "SUPPORTED_TABULAR_SUFFIXES",
    "TabularColumn",
    "TabularDataset",
    "TabularFormat",
    "WorkbookSheet",
    "column_key_for_index",
    "dataset_from_rows",
    "get_tabular_format",
    "is_supported_tabular_content_type",
    "list_workbook_sheets",
    "read_tabular",
    "write_tabular",
    # Exceptions
    "NetriasClientError",
    "ClientConfigurationError",
    "DataModelStoreError",
    "FileValidationError",
    "HarmonizationInputError",
    "HarmonizationJobError",
    "MappingDiscoveryError",
    "MappingValidationError",
    "NetriasAPIUnavailable",
    "OutputLocationError",
    # Metadata
    "__version__",
]

__version__ = "0.8.0"
