"""Re-submit graph uploads queued for microcosm-runs to the collector.

Emitters before 0.20.0 had an Orrery module that uploaded graph documents to
microcosm-runs from jobs in the event queue file's ``graph_publication_jobs``
table. Builds made before microcosm#1590 queued such uploads. microcosm-runs
accepts an upload only once the collector authorizes it, which the collector
never does, so they stay ``pending``. ``microcosm-emitter
resubmit-queued-graphs`` re-submits each one to the collector as one
``orrery-inputs`` submission with no Hugging Face location:

- The job's preserved directory is
  ``<graph store>/uk-{full,national}-attempts/<attempt>/orrery-publication``,
  as Microcosm left it, and its files must still match the job's inventory.
- The preserved files never held an execution overlay. Microcosm's inputs
  command computes it from the preserved schema and evidence index with the
  build's content store, the graph store three directories up, and copies
  the schema and its upstream files. The preserved Orrery document
  (``graph.orrery.json``) and the evidence files are not submitted.
- The attempt's ``request.json`` names the build: its ``attempt.build_id``,
  or else its ``attempt.run_id``, is the build ID, and its
  ``attempt.run_id``, or else the build ID, the run ID. Only UK builds made
  Orrery uploads, and every one used licensed microdata.

A job whose files don't allow a submission, whose inputs Microcosm refuses, or
whose submission the collector refuses, rejects or fails is recorded
``not_resubmitted`` with a reason; a submitted one is recorded ``resubmitted``
with the collector's submission ID. Both keep their files. A failure that may
pass, such as a missing login, an unreachable collector or a Microcosm command
that cannot run, leaves the job ``pending``. Emitters before 0.20.0 deliver
only ``pending`` jobs, so they leave recorded ones alone, and the event queue
file stays at the same migration revision. The collector lists a document
with its run and build, and a document of a build it already has sits beside
the first and becomes the current one.

This module starts no process and prints nothing: the command-line module
runs Microcosm's command and prints what this module returns.
"""

from __future__ import annotations

import json
import os
import stat
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol

from sqlalchemy import inspect, select, update
from sqlalchemy.exc import SQLAlchemyError

from microcosm_emitter.core.collector_origin import resolve_collector_origin
from microcosm_emitter.core.database import (
    create_read_only_engine,
    create_spool_engine,
    create_spool_session_factory,
)
from microcosm_emitter.core.models import GraphPublicationJob
from microcosm_emitter.huggingface.service.queue import sha256_file
from microcosm_emitter_interface.commands import (
    EXIT_COLLECTOR_UNAVAILABLE,
    EXIT_MISSING_CREDENTIAL,
    EXIT_REJECTED_CREDENTIAL,
)

if TYPE_CHECKING:
    import subprocess
    from collections.abc import Callable

    from sqlalchemy.engine import Engine
    from sqlalchemy.orm import Session, sessionmaker

    from microcosm_emitter.submissions.backfill import DeliveryResult
    from microcosm_emitter.submissions.planning import PlannedSubmission

# The backfill module, which runs Microcosm's commands and delivers
# submissions, and the event queue file reader are imported by the functions
# that use them: like this module, they are loaded only when the command
# that needs them runs (pyproject.toml, banned-module-level-imports).

#: A job's status: still to be delivered (the only status emitters before
#: 0.20.0 deliver), re-submitted to the collector, or not re-submitted.
PENDING: Final = "pending"
RESUBMITTED: Final = "resubmitted"
NOT_RESUBMITTED: Final = "not_resubmitted"
#: A dry run's report for a job it would submit; never recorded.
PLANNED: Final = "planned"

#: Why a job is recorded ``not_resubmitted``. (The Hugging Face module's
#: hand-over codes include ``PRESERVED_FILES_MISSING`` with another value, so
#: these names carry a prefix.)
REASON_PRESERVED_FILES_MISSING: Final = "preserved_files_missing"
REASON_PRESERVED_BYTES_CHANGED: Final = "preserved_bytes_changed"
REASON_NO_RECORDED_EXECUTION: Final = "no_recorded_execution"
REASON_CONTENT_STORE_MISSING: Final = "content_store_missing"
REASON_ATTEMPT_RECORD_UNUSABLE: Final = "attempt_record_unusable"
REASON_BUILD_NOT_NAMED: Final = "build_not_named"
REASON_MICROCOSM_REFUSED: Final = "microcosm_refused"
REASON_SUBMISSION_NOT_SUCCEEDED: Final = "submission_not_succeeded"
#: Why a job stays ``pending``: Microcosm's command could not run or failed,
#: or, by the command's exit code, the delivery could not finish.
REASON_MICROCOSM_FAILED: Final = "microcosm_failed"
#: The collector refused the submission, or the request for its status, before
#: giving a final receipt, so whether it was processed is not known.
REASON_SUBMISSION_NOT_CONFIRMED: Final = "submission_not_confirmed"
PENDING_REASONS: Final = {
    EXIT_MISSING_CREDENTIAL: "credential_missing",
    EXIT_REJECTED_CREDENTIAL: "credential_rejected",
    EXIT_COLLECTOR_UNAVAILABLE: "collector_unavailable",
}
#: Exit codes after which no other job is tried: each job would fail the same.
#: The login is checked before the first job, so in practice only a login the
#: collector refuses stops the command here.
STOPPING_EXIT_CODES: Final = frozenset(
    {EXIT_MISSING_CREDENTIAL, EXIT_REJECTED_CREDENTIAL}
)

#: The directories of a graph store that Microcosm's UK full and national
#: builds kept each attempt's evidence in.
ATTEMPTS_DIRECTORIES: Final = frozenset({"uk-full-attempts", "uk-national-attempts"})
#: The attempt's record beside its preserved directory, which names the build.
ATTEMPT_RECORD_NAME: Final = "request.json"
#: Microcosm's inputs command exits 2, as argparse does, when it refuses an
#: input, such as summaries carrying a target row's figures.
MICROCOSM_REFUSAL_STATUS: Final = 2
SCHEMA_ROLE: Final = "schema"
INDEX_ROLE: Final = "index"
RECEIPT_VERSION: Final = 1


class NotResubmittedError(Exception):
    """The job cannot be re-submitted, for ``reason``; ``message`` says why."""

    def __init__(self, reason: str, message: str) -> None:
        """Hold the reason code and the line that explains it."""
        super().__init__(message)
        self.reason = reason
        self.message = message


@dataclass(frozen=True)
class QueuedGraph:
    """One job of the event queue file's ``graph_publication_jobs`` table."""

    publication_id: str
    directory: Path
    inventory: dict[str, Any]
    status: str
    receipt: dict[str, Any]


@dataclass(frozen=True)
class Outcome:
    """How one job ended, as the command prints it and records it.

    ``exit_code`` is the command's exit code after a failure that may pass,
    which leaves the job's row and ``status`` as they were, and 0 otherwise.
    ``record`` is false for a job whose row stays as it is: one after such a
    failure, a dry run's, or one already re-submitted.
    """

    publication_id: str
    directory: str
    status: str
    reason: str | None = None
    message: str | None = None
    submission_id: str | None = None
    submission: dict[str, Any] | None = None
    exit_code: int = 0
    record: bool = True

    def report(self) -> dict[str, Any]:
        """Return the JSON object the command prints for the job."""
        report = {
            "publication_id": self.publication_id,
            "directory": self.directory,
            "status": self.status,
            "reason": self.reason,
            "message": self.message,
            "submission_id": self.submission_id,
        }
        if self.submission is not None:
            report["submission"] = self.submission
        return report

    def receipt(self) -> dict[str, Any]:
        """Return the receipt recorded in the job's row."""
        return {
            "version": RECEIPT_VERSION,
            "publication_id": self.publication_id,
            "status": self.status,
            "error_code": self.reason,
            "submission_id": self.submission_id,
        }


@dataclass(frozen=True)
class ResubmitOptions:
    """The options of `microcosm-emitter resubmit-queued-graphs`.

    ``python`` is Microcosm's interpreter, ``publication_id`` the one job to
    handle (``None`` for every pending job), ``timeout`` each job's wait in
    seconds, and ``collector_origin`` a loopback development collector, or
    ``None`` for the collector that `microcosm-emitter version` prints.
    """

    python: str
    publication_id: str | None
    dry_run: bool
    timeout: float
    collector_origin: str | None


@dataclass(frozen=True)
class Resubmission:
    """What re-submitting one job needs: Microcosm's command and the provenance."""

    command: Callable[[str, Path], list[str]]
    provenance: dict[str, Any]


class GraphJobs:
    """The graph jobs of one event queue file, read and recorded through the ORM.

    The file is neither created nor migrated: a file from before graph jobs
    existed simply holds none.
    """

    def __init__(self, engine: Engine, *, has_jobs: bool) -> None:
        """Hold the file's engine; ``has_jobs`` says whether its table exists."""
        self._engine = engine
        self._sessions: sessionmaker[Session] = create_spool_session_factory(engine)
        self._has_jobs = has_jobs

    @classmethod
    def open(cls, path: Path, *, writable: bool = True) -> GraphJobs:
        """Open the event queue file at ``path`` to read and record its graph jobs.

        Without ``writable``, for a dry run, the file is opened in SQLite's
        read-only mode and nothing can be recorded. Raise
        ``MissingEventQueueFileError`` when nothing exists at ``path``, and
        ``UnusableEventQueueFileError`` when the file cannot be read (or, if
        ``writable``, written) as an event queue file.
        """
        from microcosm_emitter.telemetry.service.run_status import (
            Problem,
            UnusableEventQueueFileError,
            database_problem,
            os_problem,
            require_known_revision,
            require_readable_file,
        )

        require_readable_file(path)
        # SQLite writes a journal beside the file for each change, so the
        # directory must be writable too; checked before any job is tried.
        if writable and not (
            os.access(path, os.W_OK)
            # SQLite writes the journal beside the file a link points to.
            and os.access(path.resolve().parent, os.W_OK | os.X_OK)
        ):
            raise UnusableEventQueueFileError(Problem.NOT_WRITABLE)
        engine = (
            create_spool_engine(path) if writable else create_read_only_engine(path)
        )
        try:
            with engine.connect() as connection:
                require_known_revision(connection)
                has_jobs = inspect(connection).has_table(
                    GraphPublicationJob.__tablename__
                )
        except SQLAlchemyError as error:
            engine.dispose()
            raise UnusableEventQueueFileError(*database_problem(error)) from None
        except OSError as error:
            engine.dispose()
            raise UnusableEventQueueFileError(*os_problem(error)) from None
        except UnusableEventQueueFileError:
            engine.dispose()
            raise
        return cls(engine, has_jobs=has_jobs)

    def select(self, publication_id: str | None = None) -> list[QueuedGraph]:
        """Return every ``pending`` job, or the job ``publication_id`` names.

        A named job is returned whatever its status.
        """
        if not self._has_jobs:
            return []
        statement = select(GraphPublicationJob)
        if publication_id is None:
            statement = statement.where(GraphPublicationJob.status == PENDING)
        else:
            statement = statement.where(
                GraphPublicationJob.publication_id == publication_id
            )
        with self._sessions() as session:
            rows = session.scalars(
                statement.order_by(GraphPublicationJob.publication_id)
            ).all()
            return [
                QueuedGraph(
                    publication_id=row.publication_id,
                    directory=Path(row.directory),
                    inventory=dict(row.inventory),
                    status=row.status,
                    receipt=dict(row.receipt),
                )
                for row in rows
            ]

    def record(self, job: QueuedGraph, outcome: Outcome) -> bool:
        """Record the outcome in the job's row; return whether the row changed.

        The row changes only while its status is the one ``job`` was read
        with, so a job another process recorded meanwhile is left as it is.
        Only the status is compared: an earlier emitter's failed upload
        attempt on a ``pending`` job, which changes its receipt and attempt
        count but not its status, is replaced by this record.
        """
        with self._sessions.begin() as session:
            changed = session.scalar(
                update(GraphPublicationJob)
                .where(
                    GraphPublicationJob.publication_id == job.publication_id,
                    GraphPublicationJob.status == job.status,
                )
                .values(status=outcome.status, receipt=outcome.receipt())
                .returning(GraphPublicationJob.publication_id)
            )
        return changed is not None

    def close(self) -> None:
        """Release the file's database connections."""
        self._engine.dispose()


def _inventory_roles(job: QueuedGraph) -> dict[str, str]:
    """Check the preserved files against the job's inventory; return their roles.

    Raise ``NotResubmittedError`` when a listed file is missing, not a regular
    file, or holds other bytes, or when the inventory cannot be read.
    """
    directory = job.directory
    if not directory.is_dir():
        raise NotResubmittedError(
            REASON_PRESERVED_FILES_MISSING,
            f"The preserved directory {directory} does not exist.",
        )
    files = job.inventory.get("files")
    if not isinstance(files, list) or not files:
        raise NotResubmittedError(
            REASON_PRESERVED_FILES_MISSING, "The job's inventory lists no files."
        )
    roles = {}
    for listed in files:
        name = listed.get("name") if isinstance(listed, dict) else None
        if not isinstance(name, str) or Path(name).name != name:
            raise NotResubmittedError(
                REASON_PRESERVED_FILES_MISSING,
                "The job's inventory lists an unusable file.",
            )
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise NotResubmittedError(
                REASON_PRESERVED_FILES_MISSING,
                f"The preserved file {path} is missing or not a regular file.",
            )
        try:
            unchanged = path.stat().st_size == listed.get("bytes") and sha256_file(
                path
            ) == listed.get("sha256")
        except OSError as error:
            # Recorded like an unreadable attempt record, so the jobs after
            # this one are still tried; --publication-id tries it again.
            raise NotResubmittedError(
                REASON_PRESERVED_FILES_MISSING,
                f"The preserved file {path} cannot be read ({type(error).__name__}).",
            ) from None
        if not unchanged:
            raise NotResubmittedError(
                REASON_PRESERVED_BYTES_CHANGED,
                f"The preserved file {path} holds other bytes than the job queued.",
            )
        roles[name] = listed.get("role")
    return roles


def _read_attempt_record(path: Path) -> dict[str, Any]:
    """Return the attempt that ``request.json`` at ``path`` records.

    Raise ``NotResubmittedError`` when it is missing, unreadable or names none.
    """
    from microcosm_emitter.submissions.backfill import MAX_RECORD_BYTES

    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            reason = "is not a regular file"
        elif info.st_size > MAX_RECORD_BYTES:
            reason = f"is larger than {MAX_RECORD_BYTES // 2**20} MiB"
        else:
            record = json.loads(path.read_bytes())
            if isinstance(record, dict) and isinstance(record.get("attempt"), dict):
                return record["attempt"]
            reason = "names no attempt"
    except FileNotFoundError:
        reason = "does not exist"
    except (OSError, UnicodeDecodeError, ValueError) as error:
        reason = f"cannot be read as JSON ({type(error).__name__})"
    raise NotResubmittedError(
        REASON_ATTEMPT_RECORD_UNUSABLE,
        f"The attempt record {path} {reason}, so the build is not known.",
    )


def _accepted_identifiers(build_id: object, run_id: object) -> bool:
    """Return whether the collector accepts the build ID and the run ID."""
    from microcosm_emitter.submissions.backfill import (
        build_identifier,
        run_identifier,
    )

    if not isinstance(build_id, str) or not isinstance(run_id, str):
        return False
    try:
        build_identifier(build_id)
        run_identifier(run_id)
    except ValueError:
        return False
    return True


def recorded_provenance(path: Path) -> dict[str, Any]:
    """Return the submission's provenance from the attempt record at ``path``.

    The build ID is the record's ``build_id``, or else its ``run_id``, and the
    run ID its ``run_id``, or else the build ID. Raise
    ``NotResubmittedError`` when the record names neither, or a value the
    collector does not accept.
    """
    attempt = _read_attempt_record(path)
    named_build, named_run = attempt.get("build_id"), attempt.get("run_id")
    if named_build is None and named_run is None:
        raise NotResubmittedError(
            REASON_BUILD_NOT_NAMED,
            f"The attempt record {path} names neither a build ID nor a run ID.",
        )
    build_id = named_run if named_build is None else named_build
    run_id = build_id if named_run is None else named_run
    if not _accepted_identifiers(build_id, run_id):
        raise NotResubmittedError(
            REASON_ATTEMPT_RECORD_UNUSABLE,
            f"The attempt record {path} names a build ID or run ID that the "
            "collector does not accept.",
        )
    from microcosm_emitter.submissions.backfill import COUNTRY_CODE

    return {
        "run_id": run_id,
        "build_id": build_id,
        "country_code": COUNTRY_CODE,
        "release": None,
        "huggingface": None,
    }


def plan_resubmission(job: QueuedGraph) -> Resubmission:
    """Return what re-submitting ``job`` needs, checking its files first.

    Raise ``NotResubmittedError`` when its preserved files are missing or
    changed, it recorded no execution, it is not in a build's graph store, or
    its attempt record does not name the build.
    """
    from microcosm_emitter.submissions.backfill import (
        EVIDENCE_INDEX_NAME,
        SCHEMA_NAME,
        BackfillOptions,
        BackfillRefusedError,
        microcosm_run,
    )

    roles = _inventory_roles(job)
    if roles.get(SCHEMA_NAME) != SCHEMA_ROLE:
        raise NotResubmittedError(
            REASON_PRESERVED_FILES_MISSING,
            f"The job's inventory lists no {SCHEMA_NAME} with the role schema.",
        )
    if roles.get(EVIDENCE_INDEX_NAME) != INDEX_ROLE:
        raise NotResubmittedError(
            REASON_NO_RECORDED_EXECUTION,
            f"The job lists no {EVIDENCE_INDEX_NAME}: the build recorded no "
            "execution, so it has no execution overlay, and the collector makes "
            "no Orrery document from its schema alone.",
        )
    attempts = job.directory.parent.parent
    store = attempts.parent
    if attempts.name not in ATTEMPTS_DIRECTORIES or not store.is_dir():
        raise NotResubmittedError(
            REASON_CONTENT_STORE_MISSING,
            f"The preserved directory {job.directory} is not in a build's graph "
            "store (<store>/uk-full-attempts/<attempt>/orrery-publication), so "
            "the content store Microcosm needs for the execution overlay is not "
            "known.",
        )
    provenance = recorded_provenance(job.directory.parent / ATTEMPT_RECORD_NAME)
    options = BackfillOptions(
        directory=job.directory,
        schema=job.directory / SCHEMA_NAME,
        evidence=job.directory / EVIDENCE_INDEX_NAME,
        store=store,
    )
    try:
        run = microcosm_run(options)
    except BackfillRefusedError as error:
        raise NotResubmittedError(
            REASON_PRESERVED_FILES_MISSING, error.message
        ) from None
    return Resubmission(command=run.command, provenance=provenance)


def _last_line(text: str) -> str | None:
    lines = [line for line in text.splitlines() if line.strip()]
    return lines[-1] if lines else None


def _not_resubmitted(
    job: QueuedGraph,
    reason: str,
    message: str | None,
    submission_id: str | None = None,
) -> Outcome:
    return Outcome(
        job.publication_id,
        str(job.directory),
        NOT_RESUBMITTED,
        reason=reason,
        message=message,
        submission_id=submission_id,
    )


def _pending(
    job: QueuedGraph, exit_code: int, message: str | None, reason: str | None = None
) -> Outcome:
    """Return the outcome of a failure that may pass: the job's row stays as it is.

    That is ``pending``, or ``not_resubmitted`` for a job named to try again.
    """
    return Outcome(
        job.publication_id,
        str(job.directory),
        job.status,
        reason=reason or PENDING_REASONS.get(exit_code, "unexpected_failure"),
        message=message,
        exit_code=exit_code,
        record=False,
    )


def _microcosm_inputs(
    job: QueuedGraph,
    completed: subprocess.CompletedProcess[str],
    output: Path,
    provenance: dict[str, Any],
) -> PlannedSubmission | Outcome:
    """Plan the submission of what Microcosm wrote, or return why there is none.

    Microcosm's refusal of the job's files (exit status 2) is final; any
    other failure, or files Microcosm's inputs command never writes, leaves
    the job pending, since another Microcosm checkout may succeed.
    """
    from microcosm_emitter.submissions.backfill import (
        EXIT_MICROCOSM_FAILED,
        BackfillRefusedError,
        planned_submission,
    )

    if completed.returncode == MICROCOSM_REFUSAL_STATUS:
        return _not_resubmitted(
            job,
            REASON_MICROCOSM_REFUSED,
            _last_line(completed.stderr)
            or "Microcosm's inputs command refused the job's files.",
        )
    if completed.returncode != 0:
        return _pending(
            job,
            EXIT_MICROCOSM_FAILED,
            f"Microcosm's command exited with status {completed.returncode}; "
            "the job stays pending.",
            REASON_MICROCOSM_FAILED,
        )
    try:
        return planned_submission(output, provenance, reconstructs=False)
    except BackfillRefusedError as error:
        return _pending(
            job, EXIT_MICROCOSM_FAILED, error.message, REASON_MICROCOSM_FAILED
        )


def _delivered(job: QueuedGraph, result: DeliveryResult) -> Outcome:
    """Return the outcome of a delivery: re-submitted, not, or left pending."""
    from microcosm_emitter.submissions.backfill import EXIT_SUBMISSION_NOT_SUCCEEDED

    submission_id = (result.receipt or {}).get("submission_id")
    if result.exit_code == 0:
        return Outcome(
            job.publication_id,
            str(job.directory),
            RESUBMITTED,
            submission_id=submission_id,
        )
    if result.exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED and result.receipt:
        # The collector's final receipt rejects or fails the submission.
        return _not_resubmitted(
            job, REASON_SUBMISSION_NOT_SUCCEEDED, result.message, submission_id
        )
    if result.exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED:
        return _pending(
            job, result.exit_code, result.message, REASON_SUBMISSION_NOT_CONFIRMED
        )
    return _pending(job, result.exit_code, result.message)


class Reporter(Protocol):
    """Receives each job's outcome, and whether its record was written as asked."""

    def __call__(self, outcome: Outcome, *, recorded: bool) -> None:
        """Report one job's outcome."""


@dataclass(frozen=True)
class Resubmitter:
    """Re-submits jobs with one Microcosm interpreter and one delivery.

    ``run_microcosm`` runs Microcosm's command, built for the interpreter
    ``python`` names, and returns the finished process or the error that kept
    it from running; Microcosm writes into a temporary directory removed
    afterwards. Without ``deliver``, a dry run, nothing is sent or recorded.
    """

    python: str
    run_microcosm: Callable[[list[str]], subprocess.CompletedProcess[str] | OSError]
    deliver: Callable[[PlannedSubmission], DeliveryResult] | None

    def run(
        self,
        jobs: GraphJobs,
        selected: list[QueuedGraph],
        report: Reporter,
    ) -> int:
        """Handle each of the ``selected`` jobs of ``jobs``, in turn.

        Each outcome is recorded unless it is to stay as it is, then passed
        to ``report`` with whether its record was written as asked. Return
        0 when no job met a failure that may pass, else the first such job's
        exit code; a refused login stops at once, since every later job would
        fail the same.
        """
        exit_code = 0
        for job in selected:
            outcome = self.resubmit(job)
            recorded = jobs.record(job, outcome) if outcome.record else True
            report(outcome, recorded=recorded)
            if outcome.exit_code:
                exit_code = exit_code or outcome.exit_code
                if outcome.exit_code in STOPPING_EXIT_CODES:
                    break
        return exit_code

    def resubmit(self, job: QueuedGraph) -> Outcome:
        """Re-submit one job, or in a dry run plan it; return the outcome.

        A job already re-submitted is returned as it is.
        """
        outcome = self._resubmit(job)
        if self.deliver is None:
            return replace(outcome, record=False)
        return outcome

    def _resubmit(self, job: QueuedGraph) -> Outcome:
        from microcosm_emitter.submissions.backfill import EXIT_MICROCOSM_FAILED

        if job.status == RESUBMITTED:
            return Outcome(
                job.publication_id,
                str(job.directory),
                RESUBMITTED,
                submission_id=job.receipt.get("submission_id"),
                record=False,
            )
        try:
            resubmission = plan_resubmission(job)
        except NotResubmittedError as error:
            return _not_resubmitted(job, error.reason, error.message)
        # A cleanup error after delivery must not keep the job from being
        # recorded, so it is ignored, as backfill-orrery ignores its own.
        with tempfile.TemporaryDirectory(
            prefix="microcosm-resubmit-graph-", ignore_cleanup_errors=True
        ) as temporary:
            output = Path(temporary).resolve() / "inputs"
            completed = self.run_microcosm(resubmission.command(self.python, output))
            if isinstance(completed, OSError):
                return _pending(
                    job,
                    EXIT_MICROCOSM_FAILED,
                    f"Microcosm's interpreter {self.python} could not be run "
                    f"({type(completed).__name__}); the job stays pending.",
                    REASON_MICROCOSM_FAILED,
                )
            planned = _microcosm_inputs(job, completed, output, resubmission.provenance)
            if isinstance(planned, Outcome):
                return planned
            if self.deliver is None:
                return Outcome(
                    job.publication_id,
                    str(job.directory),
                    PLANNED,
                    submission=planned.body,
                )
            # Delivered before the temporary directory, which holds the files
            # the plan names, is removed.
            return _delivered(job, self.deliver(planned))


def run_command(
    jobs: GraphJobs,
    options: ResubmitOptions,
    *,
    run_microcosm: Callable[[list[str]], subprocess.CompletedProcess[str] | OSError],
    out: Callable[[str], None],
    err: Callable[[str], None],
) -> int | None:
    """Run `microcosm-emitter resubmit-queued-graphs` on the file's jobs.

    ``options`` are the command's options. Each job's JSON object goes
    to ``out``, and its message, if any, to ``err``. Unless it is a dry run,
    the login is checked before Microcosm's command runs for any job, as for
    backfill-orrery. Return the exit code, or ``None`` when
    ``--publication-id`` names no job.
    """
    from microcosm_emitter.submissions.backfill import (
        deliver_to_collector,
        login_problem,
    )

    selected = jobs.select(options.publication_id)
    if options.publication_id is not None and not selected:
        return None
    origin = options.collector_origin or resolve_collector_origin()
    if not options.dry_run and any(job.status != RESUBMITTED for job in selected):
        problem = login_problem(origin)
        if problem is not None:
            err(problem.message or "")
            return problem.exit_code

    def deliver(planned: PlannedSubmission) -> DeliveryResult:
        return deliver_to_collector(
            planned,
            origin,
            loopback_uploads=options.collector_origin is not None,
            timeout=options.timeout,
        )

    def report(outcome: Outcome, *, recorded: bool) -> None:
        out(json.dumps(outcome.report()))
        if outcome.message:
            err(outcome.message)
        if not recorded:
            err(f"Graph job {outcome.publication_id} was recorded by another process.")

    resubmitter = Resubmitter(
        options.python, run_microcosm, None if options.dry_run else deliver
    )
    return resubmitter.run(jobs, selected, report)
