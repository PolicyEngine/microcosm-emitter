"""Stand-in for the drift writer, so its tests fail on assertions.

The change that follows replaces it: here every drift report is refused at
hand-over and nothing is written.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping

    from microcosm_emitter.huggingface.service.hub import DatasetRepository
    from microcosm_emitter.huggingface.service.queue import HandoverQueue
    from microcosm_emitter_interface.drift import WriteDriftReport


@dataclass(frozen=True)
class DriftOutcome:
    """Stand-in: one attempt's result."""

    status: str
    error_code: str | None = None


def hand_over_drift_report(
    queue: HandoverQueue, message: Mapping[str, Any], *, now: float
) -> dict[str, Any]:
    """Stand-in: refuses every report without queueing it."""
    del queue, message, now
    return {"status": "refused", "error_code": "NOT_IMPLEMENTED"}


def apply_drift_report(
    repository: DatasetRepository,
    report: WriteDriftReport,
    *,
    copies: Mapping[str, bytes] | None = None,
) -> DriftOutcome:
    """Stand-in: writes nothing."""
    del repository, report, copies
    return DriftOutcome("refused", "NOT_IMPLEMENTED")
