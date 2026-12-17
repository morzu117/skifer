"""
Data Observability module.
"""

import importlib
from typing import TYPE_CHECKING

from skifer import _DATABRICKS_INSTALL_HINT

if TYPE_CHECKING:
    from skifer.observability.uc_mirror import UcSyncResult, mirror_certification

from skifer.observability.checks import (
    DataContract, CheckResult, NullCheck, UniqueCheck, TypeCheck,
    FilterInvariantCheck, FreshnessCheck, DataFreshnessCheck, LoadFreshnessCheck, VolumeCheck, VolumeVariationCheck,
    SchemaDriftCheck, CustomSqlCheck, CheckStatus, ContractScope, DataQualityError,
    ViolationCountCheck,
)
from skifer.observability.contracts import ContractExtractor
from skifer.observability.monitor import DataMonitor, MonitorReport
from skifer.observability.history import SqliteHistoryStore, DeltaHistoryStore
from skifer.observability.reporter import MonitorReporter
from skifer.observability.alerts import AlertDispatcher
from skifer.observability.audit import AuditReport, MetricKey, PipelineAudit, audit_project
from skifer.observability.certification import ContractDefinition, canonicalize_contract
from skifer.observability.odcs import OdcsExport, export_odcs_31
from skifer.observability.certification_store import (
    CertificationStore, DeltaCertificationStore, RunEvent, SqliteCertificationStore, StoredCheckResult,
    default_certification_store, get_certified_provenance,
)
from skifer.observability.incidents import Incident, IncidentStatus
from skifer.observability.publication import PublicationRun, RunState, start_publication_run
from skifer.observability.quarantine import QuarantineResult, quarantine_staging

_EXPORTS = {
    "UcSyncResult": "uc_mirror",
    "mirror_certification": "uc_mirror",
}


def __getattr__(name):
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    carrier_name = f"{__name__}.{module}"
    try:
        carrier = importlib.import_module(carrier_name)
    except ModuleNotFoundError as exc:
        missing = exc.name or ""
        if missing == carrier_name or missing.startswith(carrier_name + "."):
            raise ModuleNotFoundError(
                f"`{name}` ships in the `skifer-databricks` distribution: "
                f"`{_DATABRICKS_INSTALL_HINT}` (module `{missing}` is not installed).",
                name=missing,
            ) from exc
        raise
    obj = getattr(carrier, name)
    globals()[name] = obj
    return obj


def __dir__():
    return sorted(__all__)

__all__ = [
    "DataContract", "CheckResult", "NullCheck", "UniqueCheck", "TypeCheck",
    "FilterInvariantCheck", "FreshnessCheck", "DataFreshnessCheck", "LoadFreshnessCheck", "VolumeCheck", "VolumeVariationCheck",
    "SchemaDriftCheck", "CustomSqlCheck", "CheckStatus", "ContractScope", "DataQualityError",
    "ViolationCountCheck",
    "ContractExtractor", "DataMonitor", "MonitorReport",
    "SqliteHistoryStore", "DeltaHistoryStore", "MonitorReporter", "AlertDispatcher",
    "AuditReport", "MetricKey", "PipelineAudit", "audit_project",
    "ContractDefinition", "canonicalize_contract", "OdcsExport", "export_odcs_31",
    "CertificationStore", "DeltaCertificationStore", "RunEvent", "SqliteCertificationStore", "StoredCheckResult", "default_certification_store", "UcSyncResult", "mirror_certification",
    "get_certified_provenance",
    "Incident", "IncidentStatus",
    "PublicationRun", "RunState", "start_publication_run",
    "QuarantineResult", "quarantine_staging",
]
