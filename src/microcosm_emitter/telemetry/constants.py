"""Client configuration; no database or hosted-service imports."""

from typing import Final

from microcosm_emitter_interface.telemetry import (
    DEFAULT_HEARTBEAT_SECONDS,
)

# Every public name, including those re-exported from the interface package,
# so type checkers of this py.typed package treat them as exported.
__all__ = [
    "DEFAULT_HEARTBEAT_SECONDS",
    "LOCAL_ONLY_REJECTED_EVENTS",
    "MISSING_REGISTERED_RUN_MESSAGE",
    "QUEUE_WARNING",
    "REJECTED_EVENTS_MESSAGE",
    "REJECTED_REGISTRATION_MESSAGE",
    "REJECTED_RUN_USER_MESSAGE",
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
REJECTED_REGISTRATION_MESSAGE: Final = (
    "Microcosm telemetry is local-only for this run. The collector rejected its "
    "registration (HTTP {status}), so it will not be retried. The dataset build "
    "will continue."
)
REJECTED_RUN_USER_MESSAGE: Final = (
    "Microcosm telemetry is local-only for this run. The collector refused the "
    "{request} request (HTTP {status}) because this user is not authorized for "
    "this run. The dataset build will continue."
)
MISSING_REGISTERED_RUN_MESSAGE: Final = (
    "Microcosm telemetry is local-only for this run. The collector could not find "
    "the registered run (HTTP {status}). Queued events will stay local and will "
    "not be retried. The dataset build will continue."
)
REJECTED_EVENTS_MESSAGE: Final = (
    "Microcosm telemetry is local-only for this run: the collector rejected its "
    "events (HTTP {status}), so they will not be retried. The dataset build will "
    "continue."
)
