"""The drift writer: each drift report's folder written once, in one commit.

``hand_over_drift_report`` checks a ``write_drift_report`` request with the
interface's rules, copies its small files and queues it, answering with the
receipt. ``deliver_drift_report`` applies a queued report on a worker thread:

1. check the files not copied at hand-over again, and refuse a path outside
   the report's folder or inside the releases folder, a ``latest*.json``
   file (``drift_path_violations``) and a ``drift_manifest.json`` that does
   not name the report;
2. read ``main``'s head and its file list;
3. if the report's folder exists, report it ``published`` with the commit
   that added it when it holds exactly the report's files (the same names and
   SHA-256 digests), and refuse it otherwise (``DRIFT_FOLDER_EXISTS``);
4. read ``releases.json``, and refuse a build that it does not list
   (``BUILD_NOT_LISTED``) or lists as withdrawn (``BUILD_WITHDRAWN``);
5. run the release checks on the commit (``check_commit``: nothing in an
   existing build folder, no ``latest*.json`` file);
6. commit the report's files with ``parent_commit`` set to that head, and
   apply the report again at the new head if another commit landed first.

The writer never writes ``releases.json``, so no release's current build
changes. A report still pending ``RELEASE_CHANGE_EXPIRY_SECONDS`` after its
hand-over is refused with ``REQUEST_EXPIRED``, as a release change is, unless
its folder already holds its files.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal

import httpx

from microcosm_emitter.huggingface.service.hub import (
    MAX_PARENT_CONFLICT_ATTEMPTS,
    PRESERVED_BYTES_CHANGED,
    PRESERVED_FILES_MISSING,
    REPOSITORY_UNAVAILABLE,
    UPLOAD_FAILED,
    DatasetRepository,
    add_operation,
    is_parent_conflict,
)
from microcosm_emitter.huggingface.service.queue import sha256_file
from microcosm_emitter.huggingface.service.releases import (
    PARENT_CONFLICT,
    RELEASE_CHANGE_EXPIRY_SECONDS,
    REQUEST_EXPIRED,
)
from microcosm_emitter.huggingface.service.requests import (
    RequestRefusedError,
    copy_small_files,
    require_supported_version,
)
from microcosm_emitter_interface.bundles import handover_identifier
from microcosm_emitter_interface.drift import (
    DRIFT_MANIFEST_NAME,
    DRIFT_REPORT,
    DriftFile,
    WriteDriftReport,
    drift_folder,
    drift_manifest_violation,
    drift_path_violations,
)
from microcosm_emitter_interface.releases import (
    RELEASES_RECORD_PATH,
    ReleaseRecordError,
    ReleasesRecord,
    Violation,
    check_commit,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from microcosm_emitter.huggingface.service.queue import HandoverQueue

BUILD_NOT_LISTED: Final = "BUILD_NOT_LISTED"
BUILD_WITHDRAWN: Final = "BUILD_WITHDRAWN"
DRIFT_FOLDER_EXISTS: Final = "DRIFT_FOLDER_EXISTS"
#: What a Hub call raises when the Hub did not answer as expected: an HTTP or
#: connection error (``httpx.HTTPError``, which ``HfHubHTTPError`` extends),
#: a file or HTTP error that extends ``OSError``, or an answer the client
#: could not use (``AttributeError``, ``LookupError``, ``RuntimeError``,
#: ``TypeError``, ``ValueError``). Each leaves the report pending for a
#: retry, so every attempt is recorded.
HUB_FAILURES: Final = (
    httpx.HTTPError,
    OSError,
    AttributeError,
    LookupError,
    RuntimeError,
    TypeError,
    ValueError,
)
type DriftStatus = Literal["pending", "published", "refused"]


@dataclass(frozen=True)
class DriftOutcome:
    """One attempt's result: final unless ``retry``.

    ``commit`` is set when ``published``: the commit that added the report's
    folder.
    """

    status: DriftStatus
    error_code: str | None = None
    message: str | None = None
    commit: str | None = None
    retry: bool = False
    committed: bool = False


def _refused(code: str, message: str | None = None) -> DriftOutcome:
    return DriftOutcome("refused", code, message)


def _pending(code: str) -> DriftOutcome:
    return DriftOutcome("pending", code, retry=True)


def _refused_for(violations: Sequence[Violation]) -> DriftOutcome:
    """Refused with the first broken rule's code and every rule's message."""
    return _refused(violations[0].code, "; ".join(item.message for item in violations))


# Requests ----------------------------------------------------------------


@dataclass(frozen=True)
class DriftHandOver:
    """A checked ``write_drift_report`` request and the file bytes copied for it.

    ``request`` is the validated report's own message, which is what is
    queued, so keys the rules do not know never reach the queue or the
    hand-over identifier.
    """

    handover_id: str
    report: WriteDriftReport
    request: dict[str, Any]
    #: The bytes of the files copied at hand-over, by name.
    copied: dict[str, bytes] = field(default_factory=dict)


def drift_report_from_message(message: Mapping[str, Any]) -> WriteDriftReport:
    """Return the report a message describes; ``RequestRefusedError`` if invalid.

    Only the message's shape is checked here, so the worker can rebuild the
    report from the queued message.
    """
    require_supported_version(message)
    entries = message.get("files")
    if message.get("command") != "write_drift_report" or (
        not isinstance(entries, list)
        or any(not isinstance(entry, dict) for entry in entries)
    ):
        refusal_code = "INVALID_REQUEST"
        raise RequestRefusedError(refusal_code)
    try:
        return WriteDriftReport(
            repository=message.get("repository"),
            release=message.get("release"),
            build=message.get("build"),
            model=message.get("model"),
            model_version=message.get("model_version"),
            request_id=message.get("request_id"),
            files=tuple(
                DriftFile(
                    name=entry.get("name"),
                    role=entry.get("role"),
                    local_path=Path(str(entry.get("local_path"))),
                    sha256=entry.get("sha256"),
                    bytes=entry.get("bytes"),
                )
                for entry in entries
            ),
        )
    except (ValueError, TypeError):
        refusal_code = "INVALID_REQUEST"
        raise RequestRefusedError(refusal_code) from None


def _check_local_files(report: WriteDriftReport) -> None:
    """Refuse a file that is not an absolute path to a file of its declared size."""
    for item in report.files:
        if not item.local_path.is_absolute():
            refusal_code = "INVALID_REQUEST"
            raise RequestRefusedError(refusal_code)
        try:
            if not item.local_path.is_file():
                refusal_code = "LOCAL_FILE_MISSING"
                raise RequestRefusedError(refusal_code)
            if item.local_path.stat().st_size != item.bytes:
                refusal_code = "FILE_SIZE_DIFFERS"
                raise RequestRefusedError(refusal_code)
        except OSError:
            refusal_code = "LOCAL_FILE_MISSING"
            raise RequestRefusedError(refusal_code) from None


def _manifest_bytes(report: WriteDriftReport, copied: Mapping[str, bytes]) -> bytes:
    """Return the manifest's bytes as handed over, checked against its digest."""
    content = copied.get(DRIFT_MANIFEST_NAME)
    if content is not None:
        return content
    manifest = next(item for item in report.files if item.name == DRIFT_MANIFEST_NAME)
    try:
        content = manifest.local_path.read_bytes()
    except OSError:
        refusal_code = "LOCAL_FILE_MISSING"
        raise RequestRefusedError(refusal_code) from None
    if hashlib.sha256(content).hexdigest() != manifest.sha256:
        refusal_code = "FILE_DIGEST_DIFFERS"
        raise RequestRefusedError(refusal_code)
    return content


def check_drift_files(report: WriteDriftReport) -> DriftHandOver:
    """Check a drift report's files, then copy its small files.

    The files must exist with their declared sizes, and the copied ones their
    declared digests (``copy_small_files``); ``drift_manifest.json`` must name
    the report (``DRIFT_MANIFEST_MISMATCH``). Hashing the large files waits
    for the worker, so the request answers quickly.
    """
    _check_local_files(report)
    copied = copy_small_files(report.files)
    violation = drift_manifest_violation(_manifest_bytes(report, copied), report)
    if violation is not None:
        raise RequestRefusedError(violation.code)
    request = report.message()
    return DriftHandOver(
        handover_id=handover_identifier(DRIFT_REPORT, request),
        report=report,
        request=request,
        copied=copied,
    )


def drift_receipt_fields(request: Mapping[str, Any]) -> dict[str, str]:
    """Return the receipt fields that name the report, from its request.

    A field the request lacks, or gives as another type, is empty, and so is
    ``folder`` unless every part of it is valid.
    """
    names = {}
    for key in ("repository", "release", "build", "model", "model_version"):
        value = request.get(key)
        names[key] = value if isinstance(value, str) else ""
    try:
        folder = drift_folder(
            names["release"], names["build"], names["model"], names["model_version"]
        )
    except ValueError:
        folder = ""
    return {**names, "folder": folder}


def _receipt(
    request: Mapping[str, Any], *, handover_id: str, status: str, error_code: str | None
) -> dict[str, Any]:
    return {
        "handover_id": handover_id,
        "status": status,
        "error_code": error_code,
        "message": None,
        "commit": None,
        **drift_receipt_fields(request),
        "attempts": 0,
    }


def hand_over_drift_report(
    queue: HandoverQueue, message: Mapping[str, Any], *, now: float
) -> dict[str, Any]:
    """Queue a drift report and return its receipt.

    A request that breaks a rule is answered at once as ``refused``, with no
    ``handover_id``, and never queued. Sending a queued request again returns
    its latest receipt before its files are checked, since the caller may
    have deleted the files that were copied at hand-over.
    """
    try:
        report = drift_report_from_message(message)
        queued = queue.job_receipt(handover_identifier(DRIFT_REPORT, report.message()))
        if queued is not None:
            return queued
        hand_over = check_drift_files(report)
    except RequestRefusedError as refusal:
        return _receipt(
            message, handover_id="", status="refused", error_code=refusal.code
        )
    return queue.enqueue_job(
        handover_id=hand_over.handover_id,
        kind=DRIFT_REPORT,
        target=hand_over.report.repository,
        request=hand_over.request,
        receipt=_receipt(
            hand_over.request,
            handover_id=hand_over.handover_id,
            status="pending",
            error_code=None,
        ),
        now=now,
        files=hand_over.copied,
    )


# Writing -----------------------------------------------------------------


@dataclass(frozen=True)
class _DriftWrite:
    """A drift report being written, and what every attempt at it shares."""

    report: WriteDriftReport
    #: The report's folder, ``drift/<release>/<build>/<model>_<version>``.
    folder: str
    #: Each file's repository path and what is uploaded there: the bytes
    #: copied at hand-over (always the manifest's), or the file's local path.
    contents: dict[str, bytes | Path]
    #: The manifest's bytes, which the checks read.
    manifest: bytes


def expired_drift_report(requested_at: float, now: float) -> DriftOutcome | None:
    """``REQUEST_EXPIRED`` once a report has waited too long; else ``None``."""
    if now - requested_at <= RELEASE_CHANGE_EXPIRY_SECONDS:
        return None
    return _refused(
        REQUEST_EXPIRED,
        "The drift report did not land within an hour of its request; request "
        "it again if it is still wanted.",
    )


def _preserved_files(
    report: WriteDriftReport, copies: Mapping[str, bytes]
) -> DriftOutcome | None:
    """Check each file not copied at hand-over again, as it will be uploaded."""
    for item in report.files:
        if item.name in copies:
            continue
        try:
            if not item.local_path.is_file():
                return _pending(PRESERVED_FILES_MISSING)
            if (
                item.local_path.stat().st_size != item.bytes
                or sha256_file(item.local_path) != item.sha256
            ):
                return _refused(
                    PRESERVED_BYTES_CHANGED,
                    f"{item.name} changed after it was handed over.",
                )
        except OSError:
            return _pending(PRESERVED_FILES_MISSING)
    return None


def _drift_write(
    report: WriteDriftReport, copies: Mapping[str, bytes]
) -> _DriftWrite | DriftOutcome:
    """Return what the commit writes, or the outcome that stops it now.

    The rules that need nothing from the repository come first: no path
    outside the report's folder or inside the releases folder, no
    ``latest*.json`` file, and a manifest that names the report. So a report
    pointed into a build folder is refused even when that folder exists.
    """
    preserved = _preserved_files(report, copies)
    if preserved is not None:
        return preserved
    manifest = copies.get(DRIFT_MANIFEST_NAME)
    if manifest is None:
        path = next(
            item.local_path for item in report.files if item.name == DRIFT_MANIFEST_NAME
        )
        try:
            manifest = path.read_bytes()
        except OSError:
            return _pending(PRESERVED_FILES_MISSING)
    folder = report.folder
    contents: dict[str, bytes | Path] = {
        f"{folder}/{item.name}": copies.get(item.name, item.local_path)
        for item in report.files
    }
    contents[f"{folder}/{DRIFT_MANIFEST_NAME}"] = manifest
    violations = drift_path_violations(contents, folder=folder)
    manifest_violation = drift_manifest_violation(manifest, report)
    if manifest_violation is not None:
        violations.append(manifest_violation)
    if violations:
        return _refused_for(violations)
    return _DriftWrite(report, folder, contents, manifest)


def apply_drift_report(
    repository: DatasetRepository,
    report: WriteDriftReport,
    *,
    copies: Mapping[str, bytes] | None = None,
) -> DriftOutcome:
    """Write one drift report's folder, or report why it did not land.

    ``copies`` are the bytes copied at hand-over, by file name; every other
    file is checked again (``PRESERVED_FILES_MISSING`` stays pending,
    ``PRESERVED_BYTES_CHANGED`` is refused) and uploaded from its path. A
    report whose folder already holds its files is ``published`` even when
    such a file changed since, as after a commit whose answer was lost.
    """
    write = _drift_write(report, dict(copies or {}))
    if isinstance(write, DriftOutcome):
        if write.error_code in {PRESERVED_FILES_MISSING, PRESERVED_BYTES_CHANGED}:
            return _landed_or(repository, report, write)
        return write
    for _ in range(MAX_PARENT_CONFLICT_ATTEMPTS):
        outcome = _attempt_drift_report(repository, write)
        if outcome is not None:
            return outcome
    return _pending(PARENT_CONFLICT)


def _attempt_drift_report(
    repository: DatasetRepository, write: _DriftWrite
) -> DriftOutcome | None:
    """Write the report once, at ``main``'s head as it is now.

    Returns ``None`` when another commit landed first, so that the report is
    written again at the new head.
    """
    state = _read_head(repository)
    if isinstance(state, DriftOutcome):
        return state
    head, files = state
    # A folder that exists is reported first: a retry whose earlier commit
    # landed finds it even if the build was withdrawn, or releases.json
    # became unreadable, since.
    existing = _files_under(files, write.folder)
    if existing:
        return _already_written(repository, write.report, existing, head)
    record = _read_record(repository, head, files)
    if isinstance(record, DriftOutcome):
        return record
    refusal = _unlisted(record, write.report)
    if refusal is not None:
        return refusal
    # releases.json is unchanged, so the record is the same before and after.
    violations = check_commit(
        before_files=files,
        added_paths=list(write.contents),
        deleted_paths=[],
        before=record,
        after=record,
    )
    if violations:
        return _refused_for(violations)
    return _commit_report(repository, write, head)


def _read_head(repository: DatasetRepository) -> tuple[str, list[str]] | DriftOutcome:
    """Return ``main``'s head and its file list, or the pending outcome."""
    try:
        head = repository.head_revision()
        files = repository.list_files(revision=head)
    except HUB_FAILURES:
        return _pending(REPOSITORY_UNAVAILABLE)
    return head, files


def _files_under(files: list[str], folder: str) -> list[str]:
    return sorted(path for path in files if path.startswith(f"{folder}/"))


def _read_record(
    repository: DatasetRepository, head: str, files: list[str]
) -> ReleasesRecord | DriftOutcome:
    """Return ``releases.json`` at ``head``, an empty record without one.

    A record that breaks the publication rules refuses the report; a Hub
    failure leaves it pending.
    """
    if RELEASES_RECORD_PATH not in files:
        return ReleasesRecord.empty()
    try:
        content = repository.download(RELEASES_RECORD_PATH, revision=head)
    except HUB_FAILURES:
        return _pending(REPOSITORY_UNAVAILABLE)
    try:
        return ReleasesRecord.parse(content)
    except ReleaseRecordError as error:
        return _refused_for(error.violations)


def _unlisted(record: ReleasesRecord, report: WriteDriftReport) -> DriftOutcome | None:
    """Refuse a build ``record`` does not list, or lists as withdrawn.

    A repository without ``releases.json`` has an empty record, so it lists
    no build.
    """
    entry = record.releases.get(report.release)
    build = None if entry is None else entry.builds.get(report.build)
    if build is None:
        return _refused(
            BUILD_NOT_LISTED,
            f"Build {report.build} of {report.release} is not listed in "
            f"{RELEASES_RECORD_PATH}.",
        )
    if build.withdrawn:
        return _refused(
            BUILD_WITHDRAWN,
            f"Build {report.build} of {report.release} has been withdrawn.",
        )
    return None


def _already_written(
    repository: DatasetRepository,
    report: WriteDriftReport,
    existing: list[str],
    head: str,
) -> DriftOutcome:
    """Report a folder holding exactly this report's files; refuse any other.

    Its files must have the report's names and SHA-256 digests. The receipt's
    commit is the one that last changed the folder's manifest at ``head``,
    which is the commit that added the folder, since a drift folder is
    written once. While the Hub does not report that commit, the report stays
    pending (``REPOSITORY_UNAVAILABLE``), so a receipt never names another
    commit.
    """
    folder = report.folder
    expected = {f"{folder}/{item.name}": item.sha256 for item in report.files}
    exists = _refused(
        DRIFT_FOLDER_EXISTS, f"{folder}/ already holds another drift report."
    )
    if existing != sorted(expected):
        return exists
    try:
        same = all(
            hashlib.sha256(repository.download(path, revision=head)).hexdigest()
            == digest
            for path, digest in expected.items()
        )
        commit = (
            repository.last_commit_summary(
                f"{folder}/{DRIFT_MANIFEST_NAME}", revision=head
            )[0]
            if same
            else None
        )
    except HUB_FAILURES:
        return _pending(REPOSITORY_UNAVAILABLE)
    if not same:
        return exists
    if commit is None:
        return _pending(REPOSITORY_UNAVAILABLE)
    return DriftOutcome("published", commit=commit)


def _commit_report(
    repository: DatasetRepository, write: _DriftWrite, head: str
) -> DriftOutcome | None:
    """Commit the report's files on ``head``.

    Returns ``None`` when the Hub refused the parent because another commit
    landed first.
    """
    report = write.report
    message = (
        f"Write the drift report of build {report.build} of {report.release} "
        f"under {report.model} {report.model_version}"
    )
    try:
        # A file uploaded from its path that was removed since it was checked
        # fails here, and is tried again like a failed upload.
        operations = [
            add_operation(path, content) for path, content in write.contents.items()
        ]
        commit = repository.commit(operations, message=message, parent_commit=head)
    except HUB_FAILURES as error:
        if is_parent_conflict(error):
            return None
        return _pending(UPLOAD_FAILED)
    return DriftOutcome("published", commit=commit, committed=True)


def deliver_drift_report(
    repository: DatasetRepository,
    request: Mapping[str, Any],
    copies: Mapping[str, bytes],
    *,
    requested_at: float,
    now: float,
) -> DriftOutcome:
    """Apply a queued drift report, unless it has waited too long.

    ``request`` is the queued message, ``copies`` the bytes copied at
    hand-over, and ``requested_at`` when it was handed over. Once the report
    has waited too long, nothing is committed: it is ``published`` only if
    its folder already holds its files (an earlier commit landed though its
    answer was lost), and otherwise refused with ``REQUEST_EXPIRED``.
    """
    try:
        report = drift_report_from_message(request)
    except RequestRefusedError as refusal:
        return _refused(refusal.code)
    expired = expired_drift_report(requested_at, now)
    if expired is not None:
        return _landed_or(repository, report, expired)
    return apply_drift_report(repository, report, copies=copies)


def _landed_or(
    repository: DatasetRepository, report: WriteDriftReport, otherwise: DriftOutcome
) -> DriftOutcome:
    """Return ``published`` if the report's folder holds its files, else ``otherwise``.

    Used when the report can no longer be written (it expired, or a file not
    copied at hand-over is missing or changed). Any other answer, a Hub
    failure included, gives ``otherwise``.
    """
    state = _read_head(repository)
    if isinstance(state, DriftOutcome):
        return otherwise
    head, files = state
    existing = _files_under(files, report.folder)
    if not existing:
        return otherwise
    outcome = _already_written(repository, report, existing, head)
    return outcome if outcome.status == "published" else otherwise
