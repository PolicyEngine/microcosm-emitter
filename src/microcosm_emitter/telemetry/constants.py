"""Client configuration; no database or hosted-service imports."""

from typing import Final

from microcosm_emitter_interface.telemetry import (
    DEFAULT_HEARTBEAT_SECONDS,
)

# Every public name, including those re-exported from the interface package,
# so type checkers of this py.typed package treat them as exported.
__all__ = [
    "DEFAULT_HEARTBEAT_SECONDS",
    "LEASE_DIRECTORY_SUFFIX",
    "LEASE_FILE_SUFFIX",
    "LEASE_RETRY_SECONDS",
    "LEASE_SWEEP_INTERVAL_SECONDS",
    "LOCAL_ONLY_REJECTED_EVENTS",
    "MAX_LEASE_OPEN_ATTEMPTS",
    "ORPHAN_IDLE_SECONDS",
    "OWN_LEASE_TIMEOUT_SECONDS",
    "OWN_LEASE_UNAVAILABLE_MESSAGE",
    "QUEUE_WARNING",
    "REJECTED_EVENTS_MESSAGE",
    "SERVICE_START_WARNING",
    "TELEMETRY_MODULE",
]

TELEMETRY_MODULE: Final = "telemetry"
SERVICE_START_WARNING: Final = (
    "Local telemetry emitter service failed to start ({error_type}); "
    "the build will continue."
)
QUEUE_WARNING: Final = (
    "Telemetry could not be queued ({error_type}); the build will continue."
)
LOCAL_ONLY_REJECTED_EVENTS: Final = "collector_rejected_events"
REJECTED_EVENTS_MESSAGE: Final = (
    "Microcosm telemetry is local-only for this run: the collector rejected its "
    "events (HTTP {status}), so they will not be retried. The dataset build will "
    "continue."
)

# Every emitter release sharing a spool must agree on the file name and lock type.
LEASE_DIRECTORY_SUFFIX: Final = ".leases"
LEASE_FILE_SUFFIX: Final = ".lock"
LEASE_RETRY_SECONDS: Final = 0.01
MAX_LEASE_OPEN_ATTEMPTS: Final = 8
OWN_LEASE_TIMEOUT_SECONDS: Final = 1.0
LEASE_SWEEP_INTERVAL_SECONDS: Final = 600.0
ORPHAN_IDLE_SECONDS: Final = 900.0
OWN_LEASE_UNAVAILABLE_MESSAGE: Final = (
    "Microcosm telemetry could not lock this run. To keep another build from "
    "uploading it under a different login, telemetry will stay off for this build."
)
