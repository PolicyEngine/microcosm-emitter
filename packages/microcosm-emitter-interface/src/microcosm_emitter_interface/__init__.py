"""Typed hand-overs from Microcosm builds to the separately installed emitter.

Importing this package starts no process and opens no socket or file.
"""

from microcosm_emitter_interface.bundles import (
    STAGED_BUNDLE_DELETION,
    BundleFile,
    DeleteStagedBundle,
    StageDatasetBundle,
    StagedBundleDeletionReceipt,
    unavailable_deletion_receipt,
)
from microcosm_emitter_interface.client import EmitterClient, RequestFailure
from microcosm_emitter_interface.commands import (
    CommandFailure,
    EmitterStatus,
    EmitterVersion,
    EventQueueRun,
    TelemetryToken,
    emitter_status,
    emitter_version,
    telemetry_token,
)
from microcosm_emitter_interface.launcher import (
    COMMAND_ENVIRONMENT_VARIABLE,
    DEFAULT_COMMAND,
    EmitterStartupError,
)
from microcosm_emitter_interface.orrery import OrrerySettings
from microcosm_emitter_interface.protocol import PROTOCOL_VERSION
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
    WithdrawBuild,
)
from microcosm_emitter_interface.spool import (
    default_handover_database_path,
    default_spool_path,
)
from microcosm_emitter_interface.staging import (
    HuggingFaceSettings,
    RunFile,
    StageRunFiles,
)
from microcosm_emitter_interface.submissions import CollectorProvenance
from microcosm_emitter_interface.telemetry import TelemetryRun, TelemetrySettings
from microcosm_emitter_interface.verification_reports import (
    MAX_FORCED_REASON_CHARACTERS,
    VERIFICATION_REPORT_FILE_NAME,
    VERIFICATION_REPORT_ROLE,
    check_forced_reason,
    report_path,
)

__all__ = [
    "COMMAND_ENVIRONMENT_VARIABLE",
    "DEFAULT_COMMAND",
    "MAX_FORCED_REASON_CHARACTERS",
    "PROTOCOL_VERSION",
    "STAGED_BUNDLE_DELETION",
    "VERIFICATION_REPORT_FILE_NAME",
    "VERIFICATION_REPORT_ROLE",
    "BundleFile",
    "CollectorProvenance",
    "CommandFailure",
    "DeleteStagedBundle",
    "EmitterClient",
    "EmitterStartupError",
    "EmitterStatus",
    "EmitterVersion",
    "EventQueueRun",
    "HuggingFaceSettings",
    "OrrerySettings",
    "PromoteBuild",
    "PublishRelease",
    "ReleaseFile",
    "RequestFailure",
    "RunFile",
    "StageDatasetBundle",
    "StageRunFiles",
    "StagedBundleDeletionReceipt",
    "TelemetryRun",
    "TelemetrySettings",
    "TelemetryToken",
    "WithdrawBuild",
    "check_forced_reason",
    "default_handover_database_path",
    "default_spool_path",
    "emitter_status",
    "emitter_version",
    "report_path",
    "telemetry_token",
    "unavailable_deletion_receipt",
]
