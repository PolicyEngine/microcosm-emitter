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

A publication that asks to make its build current reports that change to
the collector with the ``releases.json`` its commit wrote, also when a retry
finds the build already published (``folder_commit_record``).

Each change reported to the collector also names the release's current build
before it: the one in ``releases.json`` at the parent of the commit that made
the change. For a commit the writer has just made, that is the record it read
at the head it committed on. For a change found already made, it is read from
the Hub: at the parent of the commit that added a retried publication's
folder (``current_before_commit``), or, for a promotion or withdrawal, at the
parent of the newest commit to ``releases.json`` whose parent does not yet
show the change (``current_before_change``).
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Final

from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    WithdrawBuild,
)
from microcosm_emitter_interface.releases import (
    RELEASES_RECORD_PATH,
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


def folder_commit_record(
    repository: DatasetRepository, change: PublishRelease, commit: str | None
) -> bytes | None:
    """Return the ``releases.json`` at ``commit``, the commit that added the folder.

    Read only for a publication with collector provenance that asks to make
    its build current, since only its collector row submits the file (when
    it names the build as current). ``None`` when the commit has no such
    file (it was not the writer's). Errors reading the Hub propagate.
    """
    if not (change.make_current and change.collector is not None and commit):
        return None
    if not repository.file_exists(RELEASES_RECORD_PATH, revision=commit):
        return None
    return repository.download(RELEASES_RECORD_PATH, revision=commit)


def current_build(record: ReleasesRecord | None, release: str) -> str | None:
    """Return the release's current build in ``record``; ``None`` if there is none."""
    entry = None if record is None else record.releases.get(release)
    return None if entry is None else entry.current


def _record_before(
    repository: DatasetRepository, commit: str
) -> tuple[str, ReleasesRecord] | None:
    """Return the parent of ``commit`` and its parsed ``releases.json``.

    ``None`` when ``commit`` has no parent, or its parent no ``releases.json``.
    Errors reading the Hub, and a record the interface's rules refuse,
    propagate.
    """
    parent = repository.parent_revision(commit)
    if parent is None or not repository.file_exists(
        RELEASES_RECORD_PATH, revision=parent
    ):
        return None
    record = repository.download(RELEASES_RECORD_PATH, revision=parent)
    return parent, ReleasesRecord.parse(record)


def current_before_commit(
    repository: DatasetRepository, release: str, commit: str
) -> str | None:
    """Return the release's current build in ``releases.json`` at ``commit``'s parent.

    ``None`` when ``commit`` has no parent, the parent has no
    ``releases.json``, or that record names no current build of the release.
    Errors reading the Hub or the record propagate.
    """
    before = _record_before(repository, commit)
    return None if before is None else current_build(before[1], release)


def _shows_change(record: ReleasesRecord, change: PromoteBuild | WithdrawBuild) -> bool:
    """Whether ``record`` already has the change: its build current, or withdrawn."""
    if isinstance(change, PromoteBuild):
        return current_build(record, change.release) == change.build
    entry = record.releases.get(change.release)
    build = None if entry is None else entry.builds.get(change.build)
    return build is not None and build.withdrawn


def current_before_change(
    repository: DatasetRepository,
    change: PromoteBuild | WithdrawBuild,
    record_commit: str,
) -> str | None:
    """Return the current build before the commit that made a change found made.

    ``record_commit`` is the last commit to change ``releases.json`` at the
    head, whose record shows the change. Going back through the commits that
    changed ``releases.json``, the commit that made the change is the newest
    one whose parent does not yet show it; the result is the release's
    current build at that parent (see ``current_before_commit``), so a later
    change of ``releases.json`` is passed over. Errors reading the Hub or a
    record propagate.
    """
    commit = record_commit
    while True:
        before = _record_before(repository, commit)
        if before is None:
            return None
        parent, record = before
        if not _shows_change(record, change):
            return current_build(record, change.release)
        earlier, _, _ = repository.last_commit_summary(
            RELEASES_RECORD_PATH, revision=parent
        )
        if earlier is None:
            error_message = "The Hub reported no commit that wrote releases.json."
            raise RuntimeError(error_message)
        commit = earlier
