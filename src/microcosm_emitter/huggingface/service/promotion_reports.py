"""What the release writer checks and records of a change's report and reason.

A promotion may name its build's verification report by SHA-256: the report
must be the file ``releases/<release>/<build>/verification_report.json`` at
``main``'s head, with exactly those bytes. A build folder never changes after
it is published, so that file is the one the build was published with. The
writer reads nothing else of the report: Microcosm decides whether its
verdict allows the promotion, and the collector reads its content.

The report's path and SHA-256, and a forced reason, are written into the
description of the change's commit. The commit's title stays as it was,
because the writer orders changes by the times in titles.

A publication that made its build current reports that change to the
collector with the ``releases.json`` its commit wrote, also when a retry
finds the build already published (``record_making_current``).
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Final

from microcosm_emitter_interface.publication import PromoteBuild, PublishRelease
from microcosm_emitter_interface.releases import (
    RELEASES_RECORD_PATH,
    ReleaseRecordError,
    ReleasesRecord,
    Violation,
)
from microcosm_emitter_interface.verification_reports import (
    VERIFICATION_REPORT_ROLE,
    report_path,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection

    from microcosm_emitter.huggingface.service.hub import DatasetRepository
    from microcosm_emitter_interface.publication import ReleaseChange

#: A promotion names a report that is not in its build's folder.
VERIFICATION_REPORT_MISSING: Final = "VERIFICATION_REPORT_MISSING"
#: The report in the build's folder has another SHA-256 than the one named.
VERIFICATION_REPORT_DIFFERS: Final = "VERIFICATION_REPORT_DIFFERS"


def named_report_violations(
    change: ReleaseChange,
    *,
    files_at_head: Collection[str],
    read_file: Callable[[str], bytes],
) -> list[Violation]:
    """Return why the report a promotion names is not its build's report.

    ``files_at_head`` are the repository's files at ``main``'s head, and
    ``read_file`` returns one of them. Only a ``PromoteBuild`` with
    ``verification_report_sha256`` is checked; every other change has no
    violation. Errors reading the file propagate.
    """
    if not isinstance(change, PromoteBuild):
        return []
    if change.verification_report_sha256 is None:
        return []
    path = report_path(change.release, change.build)
    if path not in files_at_head:
        return [
            Violation(
                VERIFICATION_REPORT_MISSING,
                f"The promotion names a verification report, but {path} does not "
                "exist.",
            )
        ]
    if hashlib.sha256(read_file(path)).hexdigest() != (
        change.verification_report_sha256
    ):
        return [
            Violation(
                VERIFICATION_REPORT_DIFFERS,
                f"{path} does not have the SHA-256 the promotion names.",
            )
        ]
    return []


def commit_description(change: ReleaseChange) -> str | None:
    """Return the description of the change's commit, or ``None`` for none.

    One line ``Verification report: <path> (SHA-256 <hex>)`` for the report a
    promotion names or a publication adds, and one line
    ``Forced promotion: <reason>`` for a forced reason, each only when
    present.
    """
    lines = []
    report = _named_report(change)
    if report is not None:
        path, digest = report
        lines.append(f"Verification report: {path} (SHA-256 {digest})")
    if (
        isinstance(change, PromoteBuild | PublishRelease)
        and change.forced_reason is not None
    ):
        lines.append(f"Forced promotion: {change.forced_reason}")
    return "\n".join(lines) or None


def _named_report(change: ReleaseChange) -> tuple[str, str] | None:
    """Return the path and SHA-256 of the report the change names or adds."""
    path = report_path(change.release, change.build)
    if isinstance(change, PromoteBuild):
        digest = change.verification_report_sha256
        return None if digest is None else (path, digest)
    if isinstance(change, PublishRelease):
        for item in change.files:
            if item.role == VERIFICATION_REPORT_ROLE:
                return path, item.sha256
    return None


def record_making_current(
    repository: DatasetRepository, change: PublishRelease, commit: str | None
) -> bytes | None:
    """Return the ``releases.json`` at ``commit`` if it names the build as current.

    Read only for a publication with collector provenance that asked to make
    its build current, since only its collector row submits the file.
    ``None`` without such a file: the commit that added the folder had none
    (it was not the writer's), or the publication's commit did not make the
    build current, because a newer change to ``current`` had landed first.
    Errors reading the Hub propagate.
    """
    if not (change.make_current and change.collector is not None and commit):
        return None
    if not repository.file_exists(RELEASES_RECORD_PATH, revision=commit):
        return None
    content = repository.download(RELEASES_RECORD_PATH, revision=commit)
    try:
        entry = ReleasesRecord.parse(content).releases.get(change.release)
    except ReleaseRecordError:
        return None
    return content if entry is not None and entry.current == change.build else None
