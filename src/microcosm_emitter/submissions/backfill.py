"""Submit the Orrery inputs of a UK build whose output exists only on one machine.

``microcosm-emitter backfill-orrery <dir>`` is for a build that handed the
collector no Orrery inputs: one staged only locally or not at all, one
interrupted, or one made before microcosm#1144. Microcosm writes the inputs
for such a build from its saved files; this module chooses Microcosm's command
for the build directory, names the build for the collector, plans one
``orrery-inputs`` submission of what the command wrote, with no Hugging Face
location, and delivers it, waiting for the collector's final status.

Microcosm's commands, run with the interpreter of a Microcosm checkout's
environment (``--python``):

- ``python -m microcosm.build.uk_runtime.orrery_inputs`` for a build that
  recorded its schema and execution: it copies ``graph.schema.json`` and the
  upstream files it links, and computes the execution overlay
  ``graph.execution.json`` from the evidence index and the content store;
- ``python -m microcosm.build.uk_runtime.orrery_reconstruction`` for a build
  with no schema: it rebuilds a schema from the build's graph declaration,
  marked as reconstructed, with no overlay, and writes its report
  ``orrery.reconstruction.json``, which is not submitted.

A build with a schema but no recorded execution, or without its content
store, is refused: the collector makes no document from a schema with no
overlay unless the schema is reconstructed. Only UK builds have Orrery inputs,
and every UK build used licensed microdata, so the submission names the
country ``UK`` and says ``licensed_data`` is true, as Microcosm's own
hand-overs do. The collector lists a document with its run and build, and a
document of a build it already has from Hugging Face sits beside the first
and becomes the current one.

This module starts no process and prints nothing: the command-line module
runs Microcosm's command and prints what this module returns.
"""

from __future__ import annotations

import json
import os
import re
import stat
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from microcosm_emitter.core.auth import (
    CollectorSession,
    GivenCollectorTokenError,
    UnreadableLoginError,
    huggingface_token,
)
from microcosm_emitter.core.constants import (
    COLLECTOR_TOKEN_EXPIRES_AT_VARIABLE,
    COLLECTOR_TOKEN_ORIGIN_VARIABLE,
    COLLECTOR_TOKEN_VARIABLE,
    GIVEN_TOKEN_ORIGIN_ERROR,
)
from microcosm_emitter.huggingface.service.queue import sha256_file
from microcosm_emitter.submissions.client import (
    CREDENTIAL_MISSING,
    CREDENTIAL_REJECTED,
    OWNED_BY_ANOTHER_USER,
    SUBMIT_SCOPE,
    CollectorSubmissionClient,
)
from microcosm_emitter.submissions.delivery import status_check_delay
from microcosm_emitter.submissions.planning import (
    ORRERY_INPUTS_KIND,
    SUBMISSION_CONTRACT_VERSION,
    PlannedSubmission,
)
from microcosm_emitter.telemetry.protocol import TELEMETRY_IDENTIFIER_PATTERN
from microcosm_emitter_interface.commands import (
    EXIT_COLLECTOR_UNAVAILABLE,
    EXIT_MISSING_CREDENTIAL,
    EXIT_REJECTED_CREDENTIAL,
)
from microcosm_emitter_interface.identifiers import safe_identifier

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

INPUTS_MODULE: Final = "microcosm.build.uk_runtime.orrery_inputs"
RECONSTRUCTION_MODULE: Final = "microcosm.build.uk_runtime.orrery_reconstruction"
SCHEMA_NAME: Final = "graph.schema.json"
EXECUTION_OVERLAY_NAME: Final = "graph.execution.json"
EVIDENCE_INDEX_NAME: Final = "execution.evidence.json"
#: A build's content store, unless the build was given ``--graph-store``.
CONTENT_STORE_NAME: Final = ".graph-store"
#: The reconstruction tool's report beside the schema; it is not submitted.
RECONSTRUCTION_REPORT_NAME: Final = "orrery.reconstruction.json"
#: The build's records that name its build ID, in the order they are read.
BUILD_RECORD_NAMES: Final = ("build.json", "rowwise_candidate_manifest.json")
UPSTREAM_FILE: Final = re.compile(r"upstream-[0-9a-f]{64}\.json")
COUNTRY_CODE: Final = "UK"
LICENSED_DATA: Final = True
#: The largest build record read for its build ID, the bound Microcosm's
#: reconstruction tool applies to the files it reads.
MAX_RECORD_BYTES: Final = 32 * 1024 * 1024

#: The command's own exit codes. It also exits 0 when the submission
#: succeeded (or a dry run planned it), 2 for a usage error,
#: ``EXIT_MISSING_CREDENTIAL`` (3) without a usable login,
#: ``EXIT_REJECTED_CREDENTIAL`` (4) when the collector refuses the login,
#: ``EXIT_COLLECTOR_UNAVAILABLE`` (5) when the collector cannot be reached or
#: gives no final status in time, and ``EXIT_UNEXPECTED_FAILURE`` (7) for an
#: unexpected error, as ``telemetry-token`` does.
EXIT_BUILD_UNUSABLE: Final = 10
EXIT_MICROCOSM_FAILED: Final = 11
EXIT_SUBMISSION_NOT_SUCCEEDED: Final = 12

MISSING_CREDENTIAL_MESSAGE: Final = (
    "No Hugging Face credential was found: set HF_TOKEN or HUGGINGFACE_TOKEN, or "
    "run `hf auth login`. Nothing was submitted."
)
#: Variable names, not secrets.
GIVEN_TOKEN_VARIABLES_MESSAGE: Final = (
    f"{COLLECTOR_TOKEN_VARIABLE}, {COLLECTOR_TOKEN_EXPIRES_AT_VARIABLE} and "
    f"{COLLECTOR_TOKEN_ORIGIN_VARIABLE}"
)
GIVEN_TOKEN_MESSAGE: Final = (
    f"{COLLECTOR_TOKEN_VARIABLE} is set, and while a collector token is given in "
    "the environment the Hugging Face login is not used; that token only writes "
    f"telemetry. Unset {GIVEN_TOKEN_VARIABLES_MESSAGE} to submit with the "
    "login. Nothing was submitted."
)
UNUSABLE_GIVEN_TOKEN_MESSAGE: Final = (
    "The collector token variables cannot be used ({reason}). Unset "
    f"{GIVEN_TOKEN_VARIABLES_MESSAGE} to submit with the Hugging Face login. "
    "Nothing was submitted."
)
UNREADABLE_LOGIN_MESSAGE: Final = (
    "The Hugging Face login saved by `hf auth login` could not be read "
    "({error_type}), and neither HF_TOKEN nor HUGGINGFACE_TOKEN is set; nothing "
    "was submitted."
)
#: The 403 a second Hugging Face user gets for a submission another created.
OWNED_BY_ANOTHER_USER_MESSAGE: Final = (
    "If another Hugging Face user already created the same submission "
    "(submission_owned_by_another_user), it exists and only that user can "
    "follow it: run the command again with that user's login."
)
REJECTED_CREDENTIAL_MESSAGE: Final = (
    "The Hugging Face credential cannot be sent as a bearer token (it holds a "
    "character such as a space or a line break), or the collector refused it: it "
    "lets only members of the PolicyEngine organization submit. Nothing was "
    "submitted."
)


RUN_IDENTIFIER: Final = re.compile(TELEMETRY_IDENTIFIER_PATTERN)


def build_identifier(value: str) -> str:
    """Return a build ID or release the collector accepts; raise ``ValueError``."""
    return safe_identifier(value, label="the value")


def run_identifier(value: str) -> str:
    """Return a run ID the collector accepts; raise ``ValueError`` otherwise."""
    if not RUN_IDENTIFIER.fullmatch(value):
        error_message = f"the value must match {RUN_IDENTIFIER.pattern}."
        raise ValueError(error_message)
    return value


class BackfillUsageError(Exception):
    """The options don't fit the build directory; the command exits 2."""


class BackfillRefusedError(Exception):
    """The command stops with ``exit_code`` and one line, ``message``."""

    def __init__(self, exit_code: int, message: str) -> None:
        """Hold the exit code and the line for standard error."""
        super().__init__(message)
        self.exit_code = exit_code
        self.message = message


@dataclass(frozen=True)
class BackfillOptions:
    """The build directory, and the options that name its files and provenance.

    ``schema``, ``evidence`` and ``store`` replace the paths read from
    ``directory``; ``revision`` goes to the reconstruction tool.
    """

    directory: Path
    schema: Path | None = None
    evidence: Path | None = None
    store: Path | None = None
    revision: str | None = None
    build_id: str | None = None
    run_id: str | None = None
    release: str | None = None


@dataclass(frozen=True)
class MicrocosmRun:
    """Which Microcosm command runs, with every argument but ``--output``.

    ``reconstructs`` is true for the reconstruction tool, whose schema is
    submitted without an overlay.
    """

    module: str
    arguments: tuple[str, ...]
    reconstructs: bool

    def command(self, python: str, output: Path) -> list[str]:
        """Return the command that writes the inputs into ``output``."""
        return [python, "-m", self.module, *self.arguments, "--output", str(output)]


@dataclass(frozen=True)
class DeliveryResult:
    """How delivery ended: the exit code, a line for standard error, the receipt."""

    exit_code: int
    message: str | None = None
    receipt: dict[str, Any] | None = None


def microcosm_run(options: BackfillOptions) -> MicrocosmRun:
    """Choose Microcosm's command for the build directory.

    Without ``options.schema`` and with no ``graph.schema.json`` in the
    directory, the build predates its schema, so the reconstruction tool runs.
    Otherwise the inputs command runs with the schema, the evidence index and
    the content store. Raise ``BackfillUsageError`` for options that don't
    apply to that command, and ``BackfillRefusedError`` when the directory,
    the evidence index or the content store is missing.
    """
    directory = options.directory
    if not directory.is_dir():
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"The build directory {directory} does not exist or is not a "
            "directory; nothing was submitted.",
        )
    schema = options.schema or directory / SCHEMA_NAME
    if options.schema is None and not os.path.lexists(schema):
        return _reconstruction(options)
    evidence = options.evidence or directory / EVIDENCE_INDEX_NAME
    for linked in (schema, evidence):
        if linked.is_symlink():
            # Microcosm reads the files beside each one, so a link would make
            # it read another directory's.
            raise BackfillRefusedError(
                EXIT_BUILD_UNUSABLE,
                f"{linked} is a symbolic link; name the file itself. Nothing was "
                "submitted.",
            )
    if options.revision is not None:
        error_message = (
            f"--revision is passed only to Microcosm's reconstruction tool, which "
            f"runs for a build with no {SCHEMA_NAME}; this build recorded its "
            "schema, so Microcosm's inputs command runs."
        )
        raise BackfillUsageError(error_message)
    if not schema.is_file():
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"The graph schema {schema} is not a file; nothing was submitted.",
        )
    if not evidence.is_file():
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"{evidence} is not a file, so the build has no recorded execution "
            "and no execution overlay, and the collector makes no Orrery "
            "document from its schema alone; nothing was submitted. Pass "
            "--evidence if the build's evidence index is elsewhere.",
        )
    store = options.store or directory / CONTENT_STORE_NAME
    if not store.is_dir():
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"The content store {store} is not a directory, and Microcosm needs "
            "it to compute the execution overlay; nothing was submitted. Pass "
            "--store if the build was given --graph-store.",
        )
    # Absolute, not resolved, so Microcosm still sees and refuses a link.
    return MicrocosmRun(
        INPUTS_MODULE,
        (
            "--schema",
            str(schema.absolute()),
            "--evidence",
            str(evidence.absolute()),
            "--store",
            str(store.absolute()),
        ),
        reconstructs=False,
    )


def _reconstruction(options: BackfillOptions) -> MicrocosmRun:
    for option, value in (("--evidence", options.evidence), ("--store", options.store)):
        if value is not None:
            error_message = (
                f"{option} names the execution evidence of a build that recorded "
                f"its schema, but {options.directory} has no {SCHEMA_NAME}, so "
                "Microcosm's reconstruction tool runs, which reads neither. Pass "
                "--schema as well for a build whose schema is elsewhere."
            )
            raise BackfillUsageError(error_message)
    if os.path.lexists(options.directory / EVIDENCE_INDEX_NAME):
        # Microcosm's reconstruction tool refuses a build that recorded
        # execution evidence: its schema is somewhere else.
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"{options.directory} has {EVIDENCE_INDEX_NAME} but no {SCHEMA_NAME}; "
            "pass --schema with the build's schema, which an interrupted build "
            "keeps in its attempt directory. Nothing was submitted.",
        )
    arguments = ["--build", str(options.directory.absolute())]
    if options.revision is not None:
        arguments += ["--revision", options.revision]
    return MicrocosmRun(RECONSTRUCTION_MODULE, tuple(arguments), reconstructs=True)


def inside_directory(path: Path, directory: Path) -> bool:
    """Whether ``path`` is ``directory`` or lies beneath it.

    Each existing ancestor of the resolved path is compared with
    ``directory`` as a file, as Microcosm's reconstruction tool does, so
    neither ``..``, a symbolic link, another letter case on a file system
    that ignores case, nor another mount of the same directory hides it.
    """
    if not directory.is_dir():
        return False
    resolved = path.resolve()
    return any(
        ancestor.exists() and ancestor.samefile(directory)
        for ancestor in (resolved, *resolved.parents)
    )


def _read_record(path: Path) -> dict[str, Any]:
    """Read one build record as a JSON object, refusing links and large files."""
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            reason = "is not a regular file"
        elif info.st_size > MAX_RECORD_BYTES:
            reason = f"is larger than {MAX_RECORD_BYTES // 2**20} MiB"
        else:
            record = json.loads(path.read_bytes())
            if isinstance(record, dict):
                return record
            reason = "does not hold a JSON object"
    except (OSError, UnicodeDecodeError, ValueError, RecursionError) as error:
        reason = f"cannot be read as JSON ({type(error).__name__})"
    raise BackfillRefusedError(
        EXIT_BUILD_UNUSABLE,
        f"The build record {path} {reason}, so the build ID it records is not "
        "known; nothing was submitted.",
    )


def recorded_build_ids(directory: Path) -> dict[str, str]:
    """Return the build ID each of the build's records names, by record name.

    A record that is absent, or names no build ID, is left out. Raise
    ``BackfillRefusedError`` for a record that cannot be read or names a build
    ID the collector does not accept.
    """
    recorded = {}
    for name in BUILD_RECORD_NAMES:
        path = directory / name
        if not os.path.lexists(path):
            continue
        build_id = _read_record(path).get("build_id")
        if build_id is None:
            continue
        try:
            recorded[name] = safe_identifier(build_id, label="build_id")
        except ValueError:
            raise BackfillRefusedError(
                EXIT_BUILD_UNUSABLE,
                f"The build record {path} names the build ID {build_id!r}, which "
                "the collector does not accept; nothing was submitted.",
            ) from None
    return recorded


def collector_provenance(options: BackfillOptions) -> dict[str, Any]:
    """Return the submission's provenance, with no Hugging Face location.

    The build ID is the one the build's records name, or ``options.build_id``
    when they name none; a given build ID must match a recorded one. With
    ``options.schema`` or ``options.evidence``, the records aren't read: an
    output directory's ``build.json`` describes its last finished attempt,
    not an interrupted one whose files are elsewhere, so the build ID must
    be given. The run ID is ``options.run_id``, by default the build ID, as
    for a build that was given no staging run ID. Raise
    ``BackfillRefusedError`` when the build ID is unknown or the records and
    options disagree.
    """
    if options.schema is not None or options.evidence is not None:
        build_id = _given_attempt_build_id(options)
    else:
        build_id = _recorded_build_id(options)
    return {
        "run_id": options.run_id or build_id,
        "build_id": build_id,
        "country_code": COUNTRY_CODE,
        "release": options.release,
        "huggingface": None,
    }


def _given_attempt_build_id(options: BackfillOptions) -> str:
    """Return the build ID given for files named outside the build directory."""
    if options.build_id is None:
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            "--schema or --evidence names files that need not belong to the "
            f"attempt {options.directory}'s records describe, so those records "
            "are not read: pass --build-id with the attempt's build ID. An "
            "interrupted UK build records it in its attempt directory's "
            "request.json, as attempt.build_id, with its run ID, for --run-id, as "
            "attempt.run_id. Nothing was submitted.",
        )
    return options.build_id


def _recorded_build_id(options: BackfillOptions) -> str:
    """Return the build ID the build directory's records name, or the given one."""
    directory = options.directory
    recorded = recorded_build_ids(directory)
    distinct = sorted(set(recorded.values()))
    if len(distinct) > 1:
        names = " and ".join(f"{name} names {recorded[name]}" for name in recorded)
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"The records of {directory} name different builds ({names}); "
            "nothing was submitted.",
        )
    if distinct:
        [build_id] = distinct
        if options.build_id not in {None, build_id}:
            raise BackfillRefusedError(
                EXIT_BUILD_UNUSABLE,
                f"--build-id {options.build_id} does not match the build ID "
                f"{build_id} that {' and '.join(recorded)} in {directory} "
                "names; nothing was submitted.",
            )
    elif options.build_id is None:
        raise BackfillRefusedError(
            EXIT_BUILD_UNUSABLE,
            f"{directory} has no {' or '.join(BUILD_RECORD_NAMES)} that names its "
            "build ID; pass --build-id with the build's attempt ID. Nothing was "
            "submitted.",
        )
    else:
        build_id = options.build_id
    return build_id


def _file_role(name: str, *, reconstructs: bool) -> str | None:
    """Return the collector role of a file Microcosm wrote, or ``None`` to skip it.

    Raise ``BackfillRefusedError`` for a file Microcosm's command never writes.
    """
    if name == SCHEMA_NAME:
        return "schema"
    if UPSTREAM_FILE.fullmatch(name):
        return "upstream"
    if name == EXECUTION_OVERLAY_NAME and not reconstructs:
        return "execution_overlay"
    if name == RECONSTRUCTION_REPORT_NAME and reconstructs:
        return None
    command = "reconstruction tool" if reconstructs else "inputs command"
    raise BackfillRefusedError(
        EXIT_MICROCOSM_FAILED,
        f"Microcosm's {command} wrote {name}, which it never writes; nothing was "
        "submitted.",
    )


def planned_submission(
    output: Path, provenance: Mapping[str, Any], *, reconstructs: bool
) -> PlannedSubmission:
    """Plan the ``orrery-inputs`` submission of the files Microcosm wrote.

    ``output`` is the directory Microcosm's command wrote. Every file in it
    must be one that command writes: the schema; the overlay, which the
    inputs command always writes and the reconstruction tool never does; the
    upstream files; and the reconstruction tool's report, which is not
    submitted. Raise ``BackfillRefusedError`` otherwise.
    """
    try:
        files = _submitted_files(output, reconstructs=reconstructs)
    except OSError as error:
        raise BackfillRefusedError(
            EXIT_MICROCOSM_FAILED,
            f"What Microcosm's command wrote in {output} cannot be read "
            f"({type(error).__name__}); nothing was submitted.",
        ) from None
    return PlannedSubmission(
        kind=ORRERY_INPUTS_KIND,
        body={
            "contract_version": SUBMISSION_CONTRACT_VERSION,
            "kind": ORRERY_INPUTS_KIND,
            "licensed_data": LICENSED_DATA,
            "provenance": dict(provenance),
            "files": files,
        },
        local_paths={file["name"]: str(output / file["name"]) for file in files},
    )


def _submitted_files(output: Path, *, reconstructs: bool) -> list[dict[str, Any]]:
    """Return the file entries of what Microcosm wrote, in name order.

    Raise ``OSError`` when ``output`` cannot be read, and
    ``BackfillRefusedError`` for a file the command never writes.
    """
    roles = {}
    for entry in sorted(output.iterdir()):
        role = _file_role(entry.name, reconstructs=reconstructs)
        if role is None:
            continue
        if entry.is_symlink() or not entry.is_file():
            raise BackfillRefusedError(
                EXIT_MICROCOSM_FAILED,
                f"Microcosm's command wrote {entry.name} as something other "
                "than a regular file; nothing was submitted.",
            )
        roles[entry.name] = role
    required = [SCHEMA_NAME] if reconstructs else [SCHEMA_NAME, EXECUTION_OVERLAY_NAME]
    for name in required:
        if name not in roles:
            raise BackfillRefusedError(
                EXIT_MICROCOSM_FAILED,
                f"Microcosm's command wrote no {name}; nothing was submitted.",
            )
    return [
        {
            "name": name,
            "role": role,
            "size": (output / name).stat().st_size,
            "sha256": sha256_file(output / name),
        }
        for name, role in roles.items()
    ]


@dataclass
class _Delivery:
    """Where delivery stands: the accepted submission, and attempts so far."""

    submission_id: str | None = None
    attempts: int = 0
    checks: int = 0


def deliver(
    planned: PlannedSubmission,
    client: CollectorSubmissionClient,
    *,
    timeout: float,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> DeliveryResult:
    """Submit until the collector accepts, then check until the status is final.

    Waits between attempts as the emitter's queued submissions do, or as
    long as the collector says, and stops when the next attempt would come
    more than ``timeout`` seconds after the start. A submission the collector
    no longer has is created again: the collector names a submission by its
    content, so this is the same submission.
    """
    deadline = clock() + timeout
    delivery = _Delivery()
    while True:
        if delivery.submission_id is None:
            step = _submit(planned, client, delivery)
        else:
            step = _check(client, delivery, delivery.submission_id)
        if isinstance(step, DeliveryResult):
            return step
        wait, last = step
        if wait > deadline - clock():
            return _timed_out(delivery.submission_id, last, timeout)
        sleep(wait)


def _submit(
    planned: PlannedSubmission, client: CollectorSubmissionClient, delivery: _Delivery
) -> DeliveryResult | tuple[float, str | None]:
    """Make one submission attempt: a final result, or the wait before the next.

    Once the collector accepts, the first status check follows at once.
    """
    outcome = client.submit(planned)
    delivery.attempts += 1
    if outcome.status == "accepted":
        delivery.submission_id, delivery.checks = outcome.submission_id, 0
        return 0.0, outcome.collector_status
    if outcome.status == "failed":
        return _refused(outcome.error_code)
    if outcome.error_code == CREDENTIAL_MISSING:
        return DeliveryResult(EXIT_MISSING_CREDENTIAL, MISSING_CREDENTIAL_MESSAGE)
    wait = outcome.retry_after
    if wait is None:
        wait = status_check_delay(delivery.attempts - 1)
    return wait, outcome.error_code


def _check(
    client: CollectorSubmissionClient, delivery: _Delivery, submission_id: str
) -> DeliveryResult | tuple[float, str | None]:
    """Check an accepted submission once: a final result, or the wait to the next."""
    check = client.check_status(submission_id)
    delivery.checks += 1
    if check.status == "succeeded":
        return DeliveryResult(0, receipt=check.receipt)
    if check.status in {"rejected", "failed"} and check.receipt is None:
        # The collector refused the status or receipt request itself.
        return DeliveryResult(
            EXIT_SUBMISSION_NOT_SUCCEEDED,
            f"The collector refused the request for submission {submission_id}'s "
            f"status ({check.error_code}), so its final status is not known. "
            "Nothing more was sent.",
        )
    if check.status in {"rejected", "failed"}:
        rejection = check.rejection or {}
        detail = f": {rejection['message']}" if "message" in rejection else ""
        return DeliveryResult(
            EXIT_SUBMISSION_NOT_SUCCEEDED,
            f"The collector's final status for submission {submission_id} is "
            f"{check.status} ({check.error_code}){detail}.",
            check.receipt,
        )
    if check.status == "pending":
        # The collector has no such submission: create it again.
        delivery.submission_id = None
    wait = check.retry_after
    if wait is None:
        wait = status_check_delay(delivery.checks - 1)
    return wait, check.error_code or check.collector_status


def _refused(error_code: str | None) -> DeliveryResult:
    """Return the result of a submission the collector refused for good."""
    if error_code == CREDENTIAL_REJECTED:
        return DeliveryResult(EXIT_REJECTED_CREDENTIAL, REJECTED_CREDENTIAL_MESSAGE)
    message = f"The submission was refused ({error_code}) and not completed."
    if error_code == OWNED_BY_ANOTHER_USER:
        message = f"{message} {OWNED_BY_ANOTHER_USER_MESSAGE}"
    return DeliveryResult(EXIT_SUBMISSION_NOT_SUCCEEDED, message)


def _timed_out(
    submission_id: str | None, last: str | None, timeout: float
) -> DeliveryResult:
    """Return the result when the next attempt would come after ``timeout``."""
    if submission_id is None:
        message = (
            f"The collector has not taken the submission ({last}), and the next "
            f"attempt would come after the --timeout of {timeout:g} seconds. The "
            "submission was not completed; run the command again later."
        )
    else:
        message = (
            f"The collector accepted submission {submission_id} but has reported "
            f"no final status ({last}), and the next check would come after the "
            f"--timeout of {timeout:g} seconds. Run the command again to keep "
            "waiting: with the same Microcosm checkout it sends the same "
            "submission."
        )
    if last == OWNED_BY_ANOTHER_USER:
        message = (
            f"{message} Another Hugging Face user created this submission, so "
            "only that user's login can read its status."
        )
    return DeliveryResult(EXIT_COLLECTOR_UNAVAILABLE, message)


def _submitting_session(origin: str) -> CollectorSession | DeliveryResult:
    """Return a session that exchanges the Hugging Face login for submitting.

    A collector token given in the environment only writes telemetry, and
    while one is given the session never uses the login, so that, or given
    variables that cannot be used, is a result that ends the command.
    """
    try:
        session = CollectorSession(origin, scope=SUBMIT_SCOPE)
    except GivenCollectorTokenError as error:
        reason = str(error)
        if reason == GIVEN_TOKEN_ORIGIN_ERROR:
            reason = f"{COLLECTOR_TOKEN_ORIGIN_VARIABLE} names another collector"
        return DeliveryResult(
            EXIT_MISSING_CREDENTIAL, UNUSABLE_GIVEN_TOKEN_MESSAGE.format(reason=reason)
        )
    if session.given_token is not None:
        return DeliveryResult(EXIT_MISSING_CREDENTIAL, GIVEN_TOKEN_MESSAGE)
    return session


def login_problem(origin: str) -> DeliveryResult | None:
    """Return why this machine cannot submit to ``origin``, or ``None``.

    Checked before Microcosm's command runs, which can take a while: a given
    collector token, unusable given-token variables, or no Hugging Face
    login. The collector answers for the login only when it is exchanged,
    after Microcosm's command runs.
    """
    session = _submitting_session(origin)
    if isinstance(session, DeliveryResult):
        return session
    try:
        credential = huggingface_token()
    except UnreadableLoginError as error:
        return DeliveryResult(
            EXIT_MISSING_CREDENTIAL,
            UNREADABLE_LOGIN_MESSAGE.format(error_type=error.error_type),
        )
    if not credential:
        return DeliveryResult(EXIT_MISSING_CREDENTIAL, MISSING_CREDENTIAL_MESSAGE)
    return None


def deliver_to_collector(
    planned: PlannedSubmission,
    origin: str,
    *,
    loopback_uploads: bool,
    timeout: float,
) -> DeliveryResult:
    """Deliver with this machine's Hugging Face login, exchanged for submitting.

    ``loopback_uploads`` accepts signed upload URLs on a loopback host, for a
    development collector.
    """
    session = _submitting_session(origin)
    if isinstance(session, DeliveryResult):
        return session
    client = CollectorSubmissionClient(
        origin,
        credential=session.credential,
        invalidate_credential=session.invalidate,
        allow_loopback_uploads=loopback_uploads,
    )
    try:
        return deliver(planned, client, timeout=timeout)
    except UnreadableLoginError as error:
        return DeliveryResult(
            EXIT_MISSING_CREDENTIAL,
            UNREADABLE_LOGIN_MESSAGE.format(error_type=error.error_type),
        )
    finally:
        client.close()
