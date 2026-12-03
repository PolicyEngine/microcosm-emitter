"""Stand-in for the drift report request, so its tests fail on assertions.

The change that follows replaces it: here no rule is checked, no folder is
named, and the emitter writes nothing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from microcosm_emitter_interface.bundles import handover_identifier
from microcosm_emitter_interface.protocol import PROTOCOL_VERSION
from microcosm_emitter_interface.publication import new_request_id

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from microcosm_emitter_interface.releases import Violation

DRIFT_FOLDER: Final = "drift"
DRIFT_MANIFEST_NAME: Final = "drift_manifest.json"
DRIFT_MANIFEST_ROLE: Final = "drift_manifest"
DRIFT_REPORT: Final = "drift_report"


def drift_path_violations(paths: Collection[str], *, folder: str) -> list[Violation]:
    """Stand-in: refuses nothing."""
    del paths, folder
    return []


def drift_manifest_violation(
    content: bytes, request: WriteDriftReport
) -> Violation | None:
    """Stand-in: accepts every manifest."""
    del content, request


@dataclass(frozen=True)
class DriftFile:
    """Stand-in: one file of a drift report, unchecked."""

    name: str
    role: str
    local_path: Path
    sha256: str
    bytes: int


@dataclass(frozen=True)
class WriteDriftReport:
    """Stand-in: a drift report, unchecked, with no folder."""

    repository: str
    release: str
    build: str
    model: str
    model_version: str
    files: Sequence[DriftFile]
    request_id: str = field(default_factory=new_request_id)
    protocol_version: int = field(default=PROTOCOL_VERSION, repr=False)

    @property
    def folder(self) -> str:
        """Stand-in: no folder."""
        return ""

    def message(self) -> dict[str, Any]:
        """Return the ``write_drift_report`` request, with absolute local paths."""
        return {
            "protocol_version": self.protocol_version,
            "command": "write_drift_report",
            "request_id": self.request_id,
            "repository": self.repository,
            "release": self.release,
            "build": self.build,
            "model": self.model,
            "model_version": self.model_version,
            "files": [
                {
                    "name": item.name,
                    "role": item.role,
                    "local_path": str(Path(item.local_path).resolve()),
                    "sha256": item.sha256,
                    "bytes": item.bytes,
                }
                for item in self.files
            ],
        }

    def handover_id(self) -> str:
        """Return the hand-over identifier the emitter also computes for it."""
        return handover_identifier(DRIFT_REPORT, self.message())


def unavailable_drift_receipt(request: WriteDriftReport) -> dict[str, Any]:
    """Stand-in: says only that no emitter accepted the report."""
    del request
    return {"status": "unavailable"}
