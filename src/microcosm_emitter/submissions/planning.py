"""Which collector submissions a hand-over produces.

A staged bundle or release publication gives one submission per kind whose
files it names: this only selects files by the roles the hand-over names and
maps them to the collector contract's roles; it never reads or interprets
file contents. Its verification report, if it hands one over, goes into its
``calibration-diagnostics`` submission. A promotion or withdrawal gives one
``releases-record`` submission of the ``releases.json`` its commit wrote,
naming the build that is current after the change. So does a publication
whose commit made its build current, besides its other submissions.

A ``releases-record`` submission also carries ``provenance.promotion``: what
the change was, the release's current build before it (``previous_current``,
which the release writer reads and the Hugging Face row keeps as
``PREVIOUS_CURRENT_FILE``), the withdrawn build, the SHA-256 of the
verification report the change names or adds, and its forced reason. It is
left out only for a change that an emitter release before this one landed,
which keeps no such file.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Final

from microcosm_emitter_interface.bundles import CALIBRATION_DIAGNOSTICS_ROLE
from microcosm_emitter_interface.releases import (
    RELEASES_RECORD_PATH,
    ReleaseRecordError,
    ReleasesRecord,
    build_folder,
)
from microcosm_emitter_interface.submissions import (
    EXECUTION_OVERLAY_ROLE,
    ORRERY_EVIDENCE_ROLE,
    ORRERY_SCHEMA_ROLE,
    ORRERY_UPSTREAM_ROLE,
)
from microcosm_emitter_interface.verification_reports import (
    VERIFICATION_REPORT_ROLE,
)

SUBMISSION_CONTRACT_VERSION: Final = 1
#: The longest ``provenance.huggingface.folder`` the collector accepts.
MAX_FOLDER_CHARACTERS: Final = 512
CALIBRATION_DIAGNOSTICS_KIND: Final = "calibration-diagnostics"
ORRERY_INPUTS_KIND: Final = "orrery-inputs"
RELEASES_RECORD_KIND: Final = "releases-record"
#: The collector's role for the one file of a ``releases-record`` submission.
RELEASES_RECORD_ROLE: Final = "releases_record"
#: The command of a release publication.
PUBLISH_RELEASE_COMMAND: Final = "publish_release"
#: The release changes that change only ``releases.json``. Every hand-over
#: with collector provenance that is neither one of these nor a publication
#: is a staged bundle.
RECORD_CHANGE_COMMANDS: Final = frozenset({"promote_build", "withdraw_build"})
#: The ``change`` of a ``provenance.promotion``, by the hand-over's command.
PROMOTION_CHANGES: Final = {
    "promote_build": "promote",
    "withdraw_build": "withdraw",
    PUBLISH_RELEASE_COMMAND: "publish",
}
#: The name under which a release change's Hugging Face row keeps, with its
#: ``releases.json``, the release's current build before the change, for the
#: change's collector row. It holds a ``/``, which no file name a hand-over
#: copies may hold, so it never takes the place of a copied file.
PREVIOUS_CURRENT_FILE: Final = "collector/previous_current.json"


@dataclass(frozen=True)
class SubmissionKind:
    """Hand-over roles a kind takes, mapped to the collector's role names."""

    name: str
    roles: Mapping[str, str]
    required_roles: frozenset[str]


SUBMISSION_KINDS: Final = (
    SubmissionKind(
        name=CALIBRATION_DIAGNOSTICS_KIND,
        roles={
            CALIBRATION_DIAGNOSTICS_ROLE: "calibration_diagnostics",
            "build_manifest": "build_manifest",
            "release_manifest": "release_manifest",
            "demographics": "demographics",
            # Optional, like the three above; the collector stores them with
            # the build's other original files.
            "parent_build_manifest": "parent_build_manifest",
            "reform_validation": "reform_validation",
            # Optional too. The collector stores a release build's report and
            # leaves a staged build's out.
            VERIFICATION_REPORT_ROLE: "verification_report",
        },
        required_roles=frozenset({CALIBRATION_DIAGNOSTICS_ROLE}),
    ),
    SubmissionKind(
        name=ORRERY_INPUTS_KIND,
        roles={
            ORRERY_SCHEMA_ROLE: "schema",
            EXECUTION_OVERLAY_ROLE: "execution_overlay",
            ORRERY_UPSTREAM_ROLE: "upstream",
            ORRERY_EVIDENCE_ROLE: "evidence",
        },
        required_roles=frozenset({ORRERY_SCHEMA_ROLE, EXECUTION_OVERLAY_ROLE}),
    ),
)


@dataclass(frozen=True)
class PlannedSubmission:
    """One ``POST /v1/submissions`` body and where each of its files is.

    ``copied`` holds the bytes of files copied when the bundle or publication
    was handed over; they are submitted as they were then, since the build
    may have rewritten them since. ``local_paths`` gives the path of each file
    submitted from the build's disk. A ``releases-record`` submission's one
    file, the ``releases.json`` its change wrote, is only in ``copied``.
    """

    kind: str
    body: dict[str, Any]
    local_paths: dict[str, str]
    copied: dict[str, bytes] = field(default_factory=dict)


def _kinds_named(request: Mapping[str, Any]) -> list[SubmissionKind]:
    roles = {entry["role"] for entry in request.get("files", [])}
    return [kind for kind in SUBMISSION_KINDS if kind.required_roles <= roles]


def is_publication(request: Mapping[str, Any]) -> bool:
    """Whether a hand-over is a release publication rather than a staged bundle."""
    return request.get("command") == PUBLISH_RELEASE_COMMAND


def is_record_change(request: Mapping[str, Any]) -> bool:
    """Whether a hand-over is a promotion or withdrawal: a ``releases.json`` change."""
    return request.get("command") in RECORD_CHANGE_COMMANDS


def makes_current(request: Mapping[str, Any]) -> bool:
    """Whether a hand-over is a publication that asks to make its build current."""
    return is_publication(request) and request.get("make_current") is True


def names_build_current(record: bytes, request: Mapping[str, Any]) -> bool:
    """Whether ``releases.json`` names the request's build as its release's current.

    A file that cannot be read as ``releases.json`` names none.
    """
    try:
        entry = ReleasesRecord.parse(record).releases.get(request["release"])
    except ReleaseRecordError:
        return False
    return entry is not None and entry.current == request["build"]


def wants_releases_record(request: Mapping[str, Any]) -> bool:
    """Whether a hand-over describes its build and may change ``current``.

    That is a promotion or withdrawal, or a publication that asks to make its
    build current, with collector provenance. Such a hand-over is submitted
    as a ``releases-record`` once it lands (a publication only if the
    ``releases.json`` its commit wrote names its build as current), so that
    file is kept for its collector row, which is queued before its Hugging
    Face row.
    """
    return (is_record_change(request) or makes_current(request)) and isinstance(
        request.get("collector"), Mapping
    )


def submission_folder(request: Mapping[str, Any]) -> str:
    """Return the Hugging Face folder that holds the hand-over's files.

    A release publication's is its build folder, ``releases/<release>/<build>``;
    a bundle's is ``<prefix>/<run_id>``.
    """
    if is_publication(request):
        return build_folder(request["release"], request["build"])
    return f"{request['prefix']}/{request['run_id']}"


def wants_collector_submission(request: Mapping[str, Any]) -> bool:
    """Whether a hand-over describes its build and gives the collector a submission.

    A bundle or publication must name files the collector takes, unless it is
    a publication that asks to make its build current; a described promotion
    or withdrawal always gives a ``releases-record`` submission unless it
    leaves no current build, which is known only once it lands, as whether
    such a publication made its build current is.
    """
    if wants_releases_record(request):
        return True
    return isinstance(request.get("collector"), Mapping) and bool(_kinds_named(request))


def submitted_file_names(request: Mapping[str, Any]) -> frozenset[str]:
    """Return the names of the hand-over's files that its submissions send."""
    kinds = _kinds_named(request)
    return frozenset(
        entry["name"]
        for entry in request.get("files", [])
        if any(entry["role"] in kind.roles for kind in kinds)
    )


def planned_submissions(
    request: Mapping[str, Any],
    revision: str,
    copied: Mapping[str, bytes] | None = None,
) -> list[PlannedSubmission]:
    """Plan the submissions for a hand-over committed to Hugging Face at ``revision``.

    ``copied`` are the bytes copied at hand-over, by file name. There are no
    submissions when the request has no ``collector`` mapping. A release
    publication names no telemetry run, so its build ID is the run ID, as in
    the collector contract's example (for Microcosm the two are the same).
    """
    copied = {} if copied is None else copied

    collector = request.get("collector")
    if not isinstance(collector, Mapping):
        return []
    run_id = collector["build_id"] if is_publication(request) else request["run_id"]
    provenance = {
        "run_id": run_id,
        "build_id": collector["build_id"],
        "country_code": collector["country_code"],
        "release": collector.get("release"),
        "huggingface": {
            "repo": request["repository"],
            "commit": revision,
            "folder": submission_folder(request),
        },
    }
    planned = []
    for kind in _kinds_named(request):
        entries = sorted(
            (entry for entry in request["files"] if entry["role"] in kind.roles),
            key=lambda entry: entry["name"],
        )
        planned.append(
            PlannedSubmission(
                kind=kind.name,
                body={
                    "contract_version": SUBMISSION_CONTRACT_VERSION,
                    "kind": kind.name,
                    "licensed_data": collector["licensed_data"],
                    "provenance": provenance,
                    "files": [
                        {
                            "name": entry["name"],
                            "role": kind.roles[entry["role"]],
                            "size": entry["bytes"],
                            "sha256": entry["sha256"],
                        }
                        for entry in entries
                    ],
                },
                local_paths={entry["name"]: entry["local_path"] for entry in entries},
                copied={
                    entry["name"]: copied[entry["name"]]
                    for entry in entries
                    if entry["name"] in copied
                },
            )
        )
    return planned


def previous_current_file(previous: str | None) -> bytes:
    """Return ``PREVIOUS_CURRENT_FILE``'s bytes: the current build before a change."""
    return json.dumps({"previous_current": previous}).encode()


def kept_previous_current(content: bytes) -> str | None:
    """Read the build ``previous_current_file`` wrote; ``ValueError`` if unreadable."""
    kept = json.loads(content)
    previous = kept.get("previous_current", "") if isinstance(kept, dict) else ""
    if previous is None or (isinstance(previous, str) and previous):
        return previous
    error_message = f"{PREVIOUS_CURRENT_FILE} names no build."
    raise ValueError(error_message)


def promotion_details(
    request: Mapping[str, Any], previous_current: str | None
) -> dict[str, str | None]:
    """Return the ``provenance.promotion`` of a change to the release's ``current``.

    ``request`` is a promotion, a withdrawal or a publication made current,
    and ``previous_current`` the release's current build before it. A
    withdrawal names the build it withdrew and nothing else. A promotion
    gives the SHA-256 of the report it names, and a publication that of the
    report it adds; each gives its forced reason. Each missing value is
    ``None``, as the collector's ``PromotionRecord`` requires all five keys.
    """
    change = PROMOTION_CHANGES[request["command"]]
    if change == "withdraw":
        return {
            "change": change,
            "previous_current": previous_current,
            "withdrawn_build": request["build"],
            "verification_report_sha256": None,
            "forced_reason": None,
        }
    if change == "publish":
        report_sha256 = next(
            (
                entry["sha256"]
                for entry in request.get("files", [])
                if entry["role"] == VERIFICATION_REPORT_ROLE
            ),
            None,
        )
    else:
        report_sha256 = request.get("verification_report_sha256")
    return {
        "change": change,
        "previous_current": previous_current,
        "withdrawn_build": None,
        "verification_report_sha256": report_sha256,
        "forced_reason": request.get("forced_reason"),
    }


def planned_releases_record(
    request: Mapping[str, Any],
    commit: str,
    current: str,
    record: bytes,
    *,
    promotion: Mapping[str, str | None] | None,
) -> PlannedSubmission:
    """Plan the ``releases-record`` submission of a change to ``releases.json``.

    The change is a promotion, a withdrawal, or a publication that made its
    build current. ``commit`` is the commit the change landed with, ``current``
    the release's current build after it, and ``record`` the
    ``releases.json`` at that commit. The collector requires the folder
    ``releases/<release>/<build_id>`` of the build made current, so the
    submission names ``current``, which for a withdrawal is not the withdrawn
    build. A release change names no telemetry run, so the build ID is the
    run ID, as for publications' other submissions. The country and
    ``licensed_data`` are the provenance's. ``promotion`` (see
    ``promotion_details``) becomes ``provenance.promotion``; it is ``None``,
    and left out, only for a change an earlier emitter release landed without
    keeping ``PREVIOUS_CURRENT_FILE``.
    """
    collector = request["collector"]
    release = request["release"]
    provenance: dict[str, Any] = {
        "run_id": current,
        "build_id": current,
        "country_code": collector["country_code"],
        "release": release,
        "huggingface": {
            "repo": request["repository"],
            "commit": commit,
            "folder": build_folder(release, current),
        },
    }
    if promotion is not None:
        provenance["promotion"] = dict(promotion)
    return PlannedSubmission(
        kind=RELEASES_RECORD_KIND,
        body={
            "contract_version": SUBMISSION_CONTRACT_VERSION,
            "kind": RELEASES_RECORD_KIND,
            "licensed_data": collector["licensed_data"],
            "provenance": provenance,
            "files": [
                {
                    "name": RELEASES_RECORD_PATH,
                    "role": RELEASES_RECORD_ROLE,
                    "size": len(record),
                    "sha256": hashlib.sha256(record).hexdigest(),
                }
            ],
        },
        local_paths={},
        copied={RELEASES_RECORD_PATH: record},
    )
