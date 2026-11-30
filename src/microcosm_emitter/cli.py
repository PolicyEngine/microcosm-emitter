"""The `microcosm-emitter` command installed with `uv tool install microcosm-emitter`.

`microcosm-emitter host` runs the local service host. A build starts it as its
own child process, so the host inherits the build's environment variables and
user, including any Hugging Face credential. It is never a system service.

`microcosm-emitter telemetry-token` runs on the operator's workstation when it
launches a build on a machine without a Hugging Face credential, such as
Modal: it obtains a collector token that can only write telemetry, for the
emitter on that machine.

`microcosm-emitter status` prints each run in an emitter's event queue file,
with its upload state, the reason and how many of its events the file still
holds, as JSON. It opens the file read-only, so it delivers, prunes and
changes nothing. It is meant for Microcosm's Modal runner to run in the
container after a build.

`microcosm-emitter backfill-orrery <dir>` runs on the machine that holds a UK
build's output, for a build that handed the collector no Orrery inputs: it
runs Microcosm's command for the build with the interpreter `--python`
names, submits what that command wrote to the collector with no Hugging
Face location, and waits for the collector's final status
(`microcosm_emitter.submissions.backfill`).

`microcosm-emitter resubmit-queued-graphs` re-submits graph uploads queued for
microcosm-runs before 0.20.0 to the collector in the same way
(`microcosm_emitter.submissions.queued_graphs`).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Final

from microcosm_emitter.compatibility import (
    SUPPORTED_PROTOCOL_VERSIONS,
    EmitterDescription,
    VersionReport,
)
from microcosm_emitter.core.constants import TELEMETRY_SCOPE
from microcosm_emitter_interface.commands import (
    EXIT_COLLECTOR_UNAVAILABLE,
    EXIT_LIFETIME_UNSUPPORTED,
    EXIT_MISSING_CREDENTIAL,
    EXIT_NO_EVENT_QUEUE_FILE,
    EXIT_REJECTED_CREDENTIAL,
    EXIT_UNEXPECTED_FAILURE,
    EXIT_UNUSABLE_EVENT_QUEUE_FILE,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from microcosm_emitter.core.auth import ExchangeFailureResult
    from microcosm_emitter.submissions.backfill import DeliveryResult, MicrocosmRun
    from microcosm_emitter.submissions.planning import PlannedSubmission
    from microcosm_emitter.submissions.queued_graphs import Outcome

DISTRIBUTION_NAME = "microcosm-emitter"

# The exit codes of `telemetry-token` (EXIT_MISSING_CREDENTIAL to
# EXIT_UNEXPECTED_FAILURE) and `status` (EXIT_NO_EVENT_QUEUE_FILE and
# EXIT_UNUSABLE_EVENT_QUEUE_FILE) are defined in the interface's ``commands``,
# whose calls read them. For `telemetry-token`, 2 is a usage error, as for
# every command, and 7 an unexpected error, which the others do not name. A
# failed OIDC token exchange while HF_OIDC_RESOURCE is set is 7: it fails at
# the CI provider or the Hub before the collector is contacted, so it is not
# 5, and it is not a missing or unreadable login, so not 3.

#: Each exchange that gave no token: its exit code, and one line for standard
#: error. The scope is `telemetry:write`, so ``intake_unavailable`` does not
#: occur. An unsendable credential exits as a refused one: it is not a bearer
#: token the collector would accept.
TELEMETRY_TOKEN_FAILURES: Final[dict[ExchangeFailureResult, tuple[int, str]]] = {
    "missing": (
        EXIT_MISSING_CREDENTIAL,
        (
            "No Hugging Face credential was found: set HF_TOKEN or HUGGINGFACE_TOKEN, "
            "or run `hf auth login`."
        ),
    ),
    "unsendable": (
        EXIT_REJECTED_CREDENTIAL,
        (
            "The Hugging Face credential was not sent: it contains characters that "
            "cannot be sent as a bearer token, such as a space or a line break. Check "
            "HF_TOKEN, HUGGINGFACE_TOKEN or the login saved by `hf auth login`."
        ),
    ),
    "rejected": (
        EXIT_REJECTED_CREDENTIAL,
        (
            "The collector refused the Hugging Face credential ({answer}): it issues "
            "tokens only to members of the PolicyEngine organization."
        ),
    ),
    "unavailable": (
        EXIT_COLLECTOR_UNAVAILABLE,
        "The collector could not be reached or gave no usable token ({answer}).",
    ),
    "lifetime_unsupported": (
        EXIT_LIFETIME_UNSUPPORTED,
        (
            "The collector refused the request ({answer}): it does not accept "
            "`lifetime_seconds`, so it cannot issue a token for another machine yet."
        ),
    ),
}
#: `huggingface_hub` could not read the login `hf auth login` saved, such as a
#: file this user may not read, and neither variable is set
#: (``UnreadableLoginError``).
UNREADABLE_LOGIN_MESSAGE: Final = (
    "The Hugging Face login saved by `hf auth login` could not be read "
    "({error_type}), and neither HF_TOKEN nor HUGGINGFACE_TOKEN is set; nothing "
    "was sent."
)
#: Only the error's type: its text can quote the credential, as http.client's
#: error for a header it cannot send does.
TELEMETRY_TOKEN_UNEXPECTED_FAILURE: Final = (
    # A message, not a secret.
    "No telemetry token was obtained: an unexpected {error_type} occurred. Its "  # noqa: S105
    "details are not printed, because they can contain the credential."
)
#: The same for `backfill-orrery`, whose errors can quote the credential too.
BACKFILL_UNEXPECTED_FAILURE: Final = (
    "The build's Orrery inputs were not submitted: an unexpected {error_type} "
    "occurred. Its details are not printed, because they can contain the "
    "credential."
)
#: How long `backfill-orrery` waits for the collector's final status by default.
BACKFILL_DEFAULT_TIMEOUT_SECONDS: Final = 3600.0
BACKFILL_DESCRIPTION: Final = (
    "Submit the Orrery inputs of one UK build whose output exists only on this "
    "machine, such as one staged only locally, one interrupted, or one made "
    "before microcosm#1144. Runs Microcosm's command for the build directory "
    "with the interpreter --python names: python -m "
    "microcosm.build.uk_runtime.orrery_inputs for a build that recorded "
    "graph.schema.json and execution.evidence.json, with its content store "
    "<dir>/.graph-store, or python -m "
    "microcosm.build.uk_runtime.orrery_reconstruction for a build with no "
    "schema. A schema with no recorded execution is refused. The files "
    "Microcosm wrote go to the collector as one orrery-inputs submission with "
    "no Hugging Face location, country UK and licensed_data true, using this "
    "machine's Hugging Face login, and the command waits for the collector's "
    "final status and prints the receipt as JSON. A build the collector already "
    "has from Hugging Face gets a second Orrery document beside the first, "
    "which becomes the current one. Exits 0 when the submission succeeded, 2 "
    "for unusable options, 3 without a usable login or while a telemetry-only "
    "collector token is given in the environment, 4 when the login cannot be "
    "sent or the collector refuses it, 5 when the collector cannot be reached, "
    "has no intake or "
    "gives no final status within --timeout, 7 for an unexpected error, 10 when "
    "the build directory gives nothing to submit, 11 when Microcosm's command "
    "cannot run, fails or writes files it never writes, and 12 when the "
    "collector refuses the submission or the request for its status, or "
    "rejects or fails it. Running it again with the same Microcosm checkout "
    "sends the same submission; a reconstructed schema records the checkout's "
    "commit, so after the checkout changes it is a new submission."
)
#: The same for `resubmit-queued-graphs`; a job not yet recorded stays pending.
RESUBMIT_UNEXPECTED_FAILURE: Final = (
    "Not every queued graph upload was handled: an unexpected {error_type} "
    "occurred, and jobs not yet recorded stay pending. Its details are not "
    "printed, because they can contain the credential."
)
RESUBMIT_DESCRIPTION: Final = (
    "Re-submit graph uploads that emitters before 0.20.0 queued for "
    "microcosm-runs, which never accepts them, to the collector: for each "
    "pending job, or the one --publication-id names, run Microcosm's inputs "
    "command (--python) on its preserved schema and evidence index with the "
    "build's content store, and submit the schema, overlay and upstream files "
    "as for backfill-orrery, naming the build its request.json records. A job "
    "is recorded resubmitted, or not_resubmitted with a reason; files are kept. "
    "Prints one JSON object per job. Exits 0 when no job stays pending, else "
    "with the first such job's code: 3 or 4 for the login (stopping at once), "
    "5 for the collector, 11 for Microcosm; 8 and 9 as for status."
)
EVENT_QUEUE_FILE_HELP: Final = (
    "The event queue file. Without it, the default path for this process's "
    "environment: $XDG_CACHE_HOME/microcosm/telemetry/events.sqlite3, or "
    "~/.cache/microcosm/telemetry/events.sqlite3 when XDG_CACHE_HOME is unset "
    "or blank. That is a build's file only when the build passed its emitter "
    "no path and ran with the same environment."
)
#: `status` exits other than with 0 and argparse's 2 with one line for
#: standard error: no file exists at the path it reads
#: (EXIT_NO_EVENT_QUEUE_FILE, 8), or the file cannot be read as an event
#: queue file (EXIT_UNUSABLE_EVENT_QUEUE_FILE, 9), with the line its
#: ``Problem`` gives. Nothing reaches standard output.
NO_EVENT_QUEUE_FILE_MESSAGE: Final = (
    "No event queue file exists at {path}; nothing was read."
)


def describe() -> EmitterDescription:
    """Versions a client checks before sending any hand-over."""
    return {
        "emitter_version": version(DISTRIBUTION_NAME),
        "protocol_versions": list(SUPPORTED_PROTOCOL_VERSIONS),
    }


def version_report() -> VersionReport:
    """Return the emitter's versions and the collector origin it sends to by default."""
    # Imported when this runs, not with the CLI: `microcosm-emitter host` loads
    # the collector code only when it loads a module, after reading its
    # configuration.
    from microcosm_emitter.core.collector_origin import (  # noqa: PLC0415
        resolve_collector_origin,
    )

    return {**describe(), "collector_origin": resolve_collector_origin()}


def _positive_integer(value: str) -> int:
    number = int(value)
    if number < 1:
        error_message = "must be a positive whole number"
        raise argparse.ArgumentTypeError(error_message)
    return number


def _positive_seconds(value: str) -> float:
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        error_message = "must be a positive number of seconds"
        raise argparse.ArgumentTypeError(error_message)
    return seconds


def _checked_identifier(kind: str) -> Callable[[str], str]:
    """Return an argparse type that checks a run ID, or a build ID or release."""

    def parse(value: str) -> str:
        # Imported when the command runs, as the module it checks with is.
        from microcosm_emitter.submissions.backfill import (
            build_identifier,
            run_identifier,
        )

        check = run_identifier if kind == "run" else build_identifier
        try:
            return check(value)
        except ValueError as error:
            raise argparse.ArgumentTypeError(str(error)) from None

    return parse


def _collector_origin(development_collector_url: str | None) -> str:
    # Imported when this runs, not with the CLI: `microcosm-emitter host` loads
    # the collector code only when it loads a module, after reading its
    # configuration.
    from microcosm_emitter.core.collector_origin import (  # noqa: PLC0415
        resolve_collector_origin,
    )

    try:
        return resolve_collector_origin(
            development_collector_url=development_collector_url
        )
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from None


def _add_development_collector_url(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--development-collector-url",
        dest="collector_origin",
        metavar="URL",
        type=_collector_origin,
        default=None,
        help="A loopback collector, for tests and local development. Without "
        "it, the collector origin that `version` prints.",
    )


def telemetry_token(arguments: argparse.Namespace) -> int:
    """Print a telemetry token, its expiry and the collector origin as JSON.

    The token goes to standard output only. A failure prints one line on
    standard error, without the token, the Hugging Face credential or the
    collector's answer body; ``main`` turns any other error into exit 7.
    """
    # Imported when the command runs, not with the CLI: `microcosm-emitter host`
    # loads the authentication code only when it loads a module, after reading
    # its configuration. Looked up then, so the tests' patches of core.auth
    # apply.
    from microcosm_emitter.core.auth import (  # noqa: PLC0415
        ExchangeFailure,
        UnreadableLoginError,
        exchange_huggingface_credential,
        huggingface_token,
    )

    origin = arguments.collector_origin or _collector_origin(None)
    try:
        credential = huggingface_token()
    except UnreadableLoginError as error:
        print(
            UNREADABLE_LOGIN_MESSAGE.format(error_type=error.error_type),
            file=sys.stderr,
        )
        return EXIT_MISSING_CREDENTIAL
    # Counted from before the request, so it never overstates the expiry.
    requested_at = time.time()
    exchange = exchange_huggingface_credential(
        origin,
        credential,
        scope=TELEMETRY_SCOPE,
        lifetime_seconds=arguments.lifetime_seconds,
    )
    if isinstance(exchange, ExchangeFailure):
        exit_code, message = TELEMETRY_TOKEN_FAILURES[exchange.result]
        answer = "no answer" if exchange.status is None else f"HTTP {exchange.status}"
        print(message.format(answer=answer), file=sys.stderr)
        return exit_code
    expires_at = datetime.fromtimestamp(requested_at + exchange.expires_in, UTC)
    print(
        json.dumps(
            {
                "access_token": exchange.access_token,
                "expires_at": expires_at.isoformat(timespec="seconds"),
                "collector_origin": origin,
            }
        )
    )
    return 0


def status(arguments: argparse.Namespace) -> int:
    """Print each run in the event queue file as JSON, changing nothing.

    A missing file exits 8, and a file that cannot be read as an event queue
    file exits 9, each with one line on standard error naming the path.
    """
    # Imported when the command runs, not with the CLI: the other commands
    # load no database code.
    from microcosm_emitter.telemetry.service.run_status import (
        MissingEventQueueFileError,
        UnusableEventQueueFileError,
        event_queue_file,
        read_run_statuses,
    )

    path = event_queue_file(arguments.event_queue_file)
    try:
        runs = read_run_statuses(path)
    except MissingEventQueueFileError:
        print(NO_EVENT_QUEUE_FILE_MESSAGE.format(path=path), file=sys.stderr)
        return EXIT_NO_EVENT_QUEUE_FILE
    except UnusableEventQueueFileError as error:
        print(error.message(path), file=sys.stderr)
        return EXIT_UNUSABLE_EVENT_QUEUE_FILE
    print(json.dumps({"runs": runs}))
    return 0


def _relay_microcosm(command: list[str]) -> subprocess.CompletedProcess[str] | OSError:
    """Run Microcosm's command and relay its output to standard error."""
    completed = _run_microcosm(command)
    if not isinstance(completed, OSError):
        for relayed in (completed.stdout, completed.stderr):
            if relayed:
                print(relayed.rstrip("\n"), file=sys.stderr)
    return completed


def resubmit_queued_graphs(
    arguments: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Re-submit the event queue file's queued graph uploads to the collector.

    Prints one JSON object per job on standard output; Microcosm's output and
    each job's message go to standard error. A missing or unusable event
    queue file exits 8 or 9, as for `status`.
    """
    from microcosm_emitter.submissions.backfill import deliver_to_collector
    from microcosm_emitter.submissions.queued_graphs import GraphJobs, Resubmitter
    from microcosm_emitter.telemetry.service.run_status import (
        MissingEventQueueFileError,
        UnusableEventQueueFileError,
        event_queue_file,
    )

    path = event_queue_file(arguments.event_queue_file)
    try:
        jobs = GraphJobs.open(path)
    except MissingEventQueueFileError:
        print(NO_EVENT_QUEUE_FILE_MESSAGE.format(path=path), file=sys.stderr)
        return EXIT_NO_EVENT_QUEUE_FILE
    except UnusableEventQueueFileError as error:
        print(error.message(path), file=sys.stderr)
        return EXIT_UNUSABLE_EVENT_QUEUE_FILE
    origin = arguments.collector_origin or _collector_origin(None)

    def deliver(planned: PlannedSubmission) -> DeliveryResult:
        return deliver_to_collector(
            planned,
            origin,
            loopback_uploads=arguments.collector_origin is not None,
            timeout=arguments.timeout,
        )

    def report(outcome: Outcome, *, recorded: bool) -> None:
        print(json.dumps(outcome.report()), flush=True)
        if outcome.message:
            print(outcome.message, file=sys.stderr)
        if not recorded:
            changed = (
                f"Graph job {outcome.publication_id} was recorded by another process."
            )
            print(changed, file=sys.stderr)

    resubmitter = Resubmitter(
        arguments.python, _relay_microcosm, None if arguments.dry_run else deliver
    )
    try:
        exit_code = resubmitter.run(jobs, arguments.publication_id, report)
    finally:
        jobs.close()
    if exit_code is None:
        parser.error(
            f"argument --publication-id: {path} holds no graph job "
            f"{arguments.publication_id}"
        )
    return exit_code


def _run_microcosm(command: list[str]) -> subprocess.CompletedProcess[str] | OSError:
    """Run Microcosm's command to its exit, never through a shell.

    The interpreter is the one `--python` names, and this module chooses every
    other argument. Returns the error when the interpreter cannot be run.
    """
    try:
        return subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            errors="replace",
            check=False,
        )
    except OSError as error:
        return error


@contextmanager
def _inputs_directory(keep_inputs: Path | None) -> Iterator[Path]:
    """Yield the new directory Microcosm writes into.

    With `--keep-inputs` it is that path, kept; otherwise it is inside a
    temporary directory removed at exit.
    """
    if keep_inputs is not None:
        yield keep_inputs.resolve()
        return
    temporary = Path(tempfile.mkdtemp(prefix="microcosm-backfill-orrery-")).resolve()
    try:
        yield temporary / "inputs"
    finally:
        shutil.rmtree(temporary, ignore_errors=True)


def _microcosm_inputs(
    command: list[str], output: Path, provenance: dict, *, reconstructs: bool
) -> PlannedSubmission | int:
    """Run Microcosm's command into ``output`` and plan what it wrote.

    Relays Microcosm's output to standard error, and returns the exit code,
    after one line on standard error, when the command fails or writes
    something it never writes.
    """
    from microcosm_emitter.submissions.backfill import (
        EXIT_MICROCOSM_FAILED,
        BackfillRefusedError,
        planned_submission,
    )

    completed = _run_microcosm(command)
    if isinstance(completed, OSError):
        print(
            f"Microcosm's interpreter {command[0]} could not be run "
            f"({type(completed).__name__}); nothing was submitted.",
            file=sys.stderr,
        )
        return EXIT_MICROCOSM_FAILED
    for relayed in (completed.stdout, completed.stderr):
        if relayed:
            print(relayed.rstrip("\n"), file=sys.stderr)
    if completed.returncode != 0:
        print(
            f"Microcosm's command exited with status {completed.returncode}; "
            "nothing was submitted.",
            file=sys.stderr,
        )
        return EXIT_MICROCOSM_FAILED
    try:
        return planned_submission(output, provenance, reconstructs=reconstructs)
    except BackfillRefusedError as error:
        print(error.message, file=sys.stderr)
        return error.exit_code


def _checked_backfill(
    arguments: argparse.Namespace, parser: argparse.ArgumentParser
) -> tuple[MicrocosmRun, dict, str | None] | int:
    """Check everything that can be checked before Microcosm's command runs.

    Returns Microcosm's run, the provenance and the collector origin (``None``
    for a dry run), or the exit code after one line on standard error; a
    usage error exits through ``parser``.
    """
    from microcosm_emitter.submissions.backfill import (
        BackfillOptions,
        BackfillRefusedError,
        BackfillUsageError,
        collector_provenance,
        inside_directory,
        login_problem,
        microcosm_run,
    )

    keep_inputs = arguments.keep_inputs
    if keep_inputs is not None:
        if os.path.lexists(keep_inputs):
            parser.error(f"argument --keep-inputs: {keep_inputs} already exists")
        if inside_directory(keep_inputs, arguments.directory):
            parser.error(
                f"argument --keep-inputs: {keep_inputs} is inside the build "
                f"directory {arguments.directory}, which is only read"
            )
    options = BackfillOptions(
        directory=arguments.directory,
        schema=arguments.schema,
        evidence=arguments.evidence,
        store=arguments.store,
        revision=arguments.revision,
        build_id=arguments.build_id,
        run_id=arguments.run_id,
        release=arguments.release,
    )
    try:
        run = microcosm_run(options)
        provenance = collector_provenance(options)
    except BackfillUsageError as error:
        parser.error(str(error))
    except BackfillRefusedError as error:
        print(error.message, file=sys.stderr)
        return error.exit_code
    if arguments.dry_run:
        return run, provenance, None
    origin = arguments.collector_origin or _collector_origin(None)
    problem = login_problem(origin)
    if problem is not None:
        print(problem.message, file=sys.stderr)
        return problem.exit_code
    return run, provenance, origin


def backfill_orrery(
    arguments: argparse.Namespace, parser: argparse.ArgumentParser
) -> int:
    """Run Microcosm's command for one build and submit what it wrote.

    Prints the receipt, or with `--dry-run` the planned submission, as JSON on
    standard output; Microcosm's own output and any failure go to standard
    error.
    """
    from microcosm_emitter.submissions.backfill import deliver_to_collector

    checked = _checked_backfill(arguments, parser)
    if isinstance(checked, int):
        return checked
    run, provenance, origin = checked
    with _inputs_directory(arguments.keep_inputs) as output:
        planned = _microcosm_inputs(
            run.command(arguments.python, output),
            output,
            provenance,
            reconstructs=run.reconstructs,
        )
        if isinstance(planned, int):
            return planned
        if origin is None:
            print(json.dumps(planned.body))
            return 0
        result = deliver_to_collector(
            planned,
            origin,
            loopback_uploads=arguments.collector_origin is not None,
            timeout=arguments.timeout,
        )
    if result.receipt is not None:
        print(json.dumps(result.receipt))
    if result.message is not None:
        print(result.message, file=sys.stderr)
    return result.exit_code


def _add_backfill_arguments(backfill_parser: argparse.ArgumentParser) -> None:
    backfill_parser.add_argument(
        "directory",
        type=Path,
        metavar="DIR",
        help="The build's output directory, which is only read.",
    )
    backfill_parser.add_argument(
        "--python",
        required=True,
        metavar="PATH",
        help="The Python interpreter of a Microcosm checkout's environment, such "
        "as <checkout>/.venv/bin/python; nothing is installed or synced.",
    )
    for option, what in (
        ("--schema", "graph.schema.json, instead of DIR/graph.schema.json"),
        (
            "--evidence",
            "execution evidence index, instead of DIR/execution.evidence.json",
        ),
        ("--store", "content store, instead of DIR/.graph-store"),
    ):
        backfill_parser.add_argument(
            option,
            type=Path,
            default=None,
            metavar="PATH",
            help=f"The build's {what}, for an interrupted build, a spine "
            "checkpoint or a build given --graph-store.",
        )
    backfill_parser.add_argument(
        "--revision",
        default=None,
        help="The full git commit a build with no schema ran from, passed to "
        "Microcosm's reconstruction tool.",
    )
    backfill_parser.add_argument(
        "--build-id",
        type=_checked_identifier("build"),
        default=None,
        help="The build's attempt ID, when neither DIR/build.json nor "
        "DIR/rowwise_candidate_manifest.json names one; it must match one they "
        "name. Required with --schema or --evidence, when those records are not "
        "read: an interrupted attempt's request.json records it.",
    )
    backfill_parser.add_argument(
        "--run-id",
        type=_checked_identifier("run"),
        default=None,
        help="The telemetry run the collector lists the document with; by "
        "default the build ID.",
    )
    backfill_parser.add_argument(
        "--release",
        type=_checked_identifier("build"),
        default=None,
        help="The candidate release the build was made for; by default none.",
    )
    backfill_parser.add_argument(
        "--timeout",
        type=_positive_seconds,
        default=BACKFILL_DEFAULT_TIMEOUT_SECONDS,
        metavar="SECONDS",
        help="How long to wait for the collector's final status (default: "
        "%(default)g).",
    )
    backfill_parser.add_argument(
        "--keep-inputs",
        type=Path,
        default=None,
        metavar="DIR",
        help="A new directory outside DIR for what Microcosm writes, kept after "
        "the command; by default a temporary directory removed at exit.",
    )
    backfill_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run Microcosm's command and print the planned submission as JSON, "
        "sending nothing.",
    )
    _add_development_collector_url(backfill_parser)


def _add_resubmit_arguments(resubmit_parser: argparse.ArgumentParser) -> None:
    resubmit_parser.add_argument(
        "--python",
        required=True,
        metavar="PATH",
        help="The Python interpreter of a Microcosm checkout's environment, such "
        "as <checkout>/.venv/bin/python; nothing is installed or synced.",
    )
    resubmit_parser.add_argument(
        "--event-queue-file",
        type=Path,
        default=None,
        metavar="PATH",
        help=EVENT_QUEUE_FILE_HELP,
    )
    resubmit_parser.add_argument(
        "--publication-id",
        default=None,
        metavar="ID",
        help="Handle only this job, also when it was recorded not_resubmitted; "
        "by default every pending job.",
    )
    resubmit_parser.add_argument(
        "--timeout",
        type=_positive_seconds,
        default=BACKFILL_DEFAULT_TIMEOUT_SECONDS,
        metavar="SECONDS",
        help="How long to wait for each job's final status (default: %(default)g).",
    )
    resubmit_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run Microcosm's command and print each planned submission, "
        "sending and recording nothing.",
    )
    _add_development_collector_url(resubmit_parser)


def main(argv: list[str] | None = None) -> int:
    """Run one `microcosm-emitter` command and return its exit code.

    ``argv`` defaults to ``sys.argv[1:]``. ``host`` hands the remaining arguments
    to the host's own parser; ``version`` prints ``version_report()`` as JSON;
    an unexpected error in ``telemetry-token``, ``backfill-orrery`` or
    ``resubmit-queued-graphs`` exits 7, naming only the error's type; and
    ``status`` prints the event queue file's runs as JSON.
    """
    arguments = sys.argv[1:] if argv is None else list(argv)
    parser = argparse.ArgumentParser(prog="microcosm-emitter", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        "host",
        help="Run the local service host; its configuration arrives on stdin.",
        add_help=False,
    )
    commands.add_parser(
        "version",
        help="Print the emitter and socket protocol versions and the collector "
        "origin as JSON.",
    )
    token_parser = commands.add_parser(
        "telemetry-token",
        help="Exchange this machine's Hugging Face login for a collector token "
        "that only writes telemetry, for a build on a machine without one. "
        "Prints the token, its expiry and the collector origin as JSON.",
    )
    token_parser.add_argument(
        "--lifetime-seconds",
        type=_positive_integer,
        required=True,
        help="How long the token should last; the collector may grant less.",
    )
    _add_development_collector_url(token_parser)
    status_parser = commands.add_parser(
        "status",
        help="Print each run in an emitter's event queue file, with its upload "
        "state, the reason and how many of its events the file still holds, as "
        "JSON. Reads the file read-only: delivers, prunes and changes nothing.",
        description="Print each run in an emitter's event queue file as JSON, "
        "reading the file read-only. Exits 8 when no file exists at the path, "
        "and 9 when the file cannot be read as an event queue file.",
    )
    status_parser.add_argument(
        "--event-queue-file",
        type=Path,
        default=None,
        metavar="PATH",
        help=EVENT_QUEUE_FILE_HELP,
    )
    backfill_parser = commands.add_parser(
        "backfill-orrery",
        help="Submit the Orrery inputs of a UK build whose output exists only "
        "on this machine, and wait for the collector's final status.",
        description=BACKFILL_DESCRIPTION,
    )
    _add_backfill_arguments(backfill_parser)
    resubmit_parser = commands.add_parser(
        "resubmit-queued-graphs",
        help="Re-submit graph uploads queued for microcosm-runs before 0.20.0 to "
        "the collector, and record each job's outcome.",
        description=RESUBMIT_DESCRIPTION,
    )
    _add_resubmit_arguments(resubmit_parser)
    if arguments[:1] == ["host"]:
        # The host parses its own options.
        from microcosm_emitter.host.__main__ import main as host_main

        return host_main(arguments[1:], description=describe())
    parsed = parser.parse_args(arguments)
    # Each command, with the line it prints for an unexpected failure.
    handlers: dict[str, tuple[Callable[[argparse.Namespace], int], str]] = {
        "telemetry-token": (telemetry_token, TELEMETRY_TOKEN_UNEXPECTED_FAILURE),
        "backfill-orrery": (
            lambda parsed: backfill_orrery(parsed, backfill_parser),
            BACKFILL_UNEXPECTED_FAILURE,
        ),
        "resubmit-queued-graphs": (
            lambda parsed: resubmit_queued_graphs(parsed, resubmit_parser),
            RESUBMIT_UNEXPECTED_FAILURE,
        ),
    }
    if parsed.command in handlers:
        handler, failure = handlers[parsed.command]
        try:
            return handler(parsed)
        # Any other failure exits 7 and names only the exception's type, since
        # its text can contain the credential.
        except Exception as error:  # noqa: BLE001
            print(failure.format(error_type=type(error).__name__), file=sys.stderr)
            return EXIT_UNEXPECTED_FAILURE
    if parsed.command == "status":
        return status(parsed)
    print(json.dumps(version_report()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
