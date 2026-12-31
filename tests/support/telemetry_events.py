"""Collector request limits and large, valid events for delivery and contract tests."""

from microcosm_emitter.telemetry.protocol import (
    MAX_TELEMETRY_DETAILS_BYTES,
    MAX_TELEMETRY_MESSAGE_CHARS,
    MAX_TELEMETRY_TEXT_CHARS,
)
from microcosm_emitter.telemetry.service.sanitization import (
    details_size,
    sanitize_details,
)

# Independent of the emitter's setting so the tests pin the collector contract.
COLLECTOR_BODY_LIMIT = 1_048_576


def largest_stage_event(character: str) -> dict:
    """Fill the message and details limits without exceeding any field's limit."""
    details = dict.fromkeys("abcd", "x" * MAX_TELEMETRY_TEXT_CHARS)
    details["pad"] = ""
    details["pad"] = "x" * (MAX_TELEMETRY_DETAILS_BYTES - details_size(details))
    assert details_size(details) == MAX_TELEMETRY_DETAILS_BYTES
    assert sanitize_details(details) == details
    return {
        "event_type": "stage",
        "stage_id": "s" * 192,
        "status": "progress",
        "message": character * MAX_TELEMETRY_MESSAGE_CHARS,
        "details": details,
    }
