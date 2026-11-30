"""The options of `microcosm-emitter resubmit-queued-graphs`.

The command-line module builds its parser with every command's options before
it knows which command runs, so these are kept apart from
``microcosm_emitter.submissions.queued_graphs``, which loads the database and
collector code that only the command itself needs. This module imports only
the standard library.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    import argparse
    from collections.abc import Callable

RESUBMIT_HELP: Final = (
    "Re-submit graph uploads queued for microcosm-runs before 0.20.0 to the "
    "collector, and record each job's outcome."
)
RESUBMIT_DESCRIPTION: Final = (
    "Re-submit graph uploads that emitters before 0.20.0 queued for "
    "microcosm-runs, which never accepts them, to the collector: for each "
    "pending job, or the one --publication-id names, run Microcosm's inputs "
    "command (--python) on its preserved schema and evidence index with the "
    "build's content store, and submit the schema, overlay and upstream files "
    "as for backfill-orrery, naming the build its request.json records. A job "
    "is recorded resubmitted, or not_resubmitted with a reason; files are kept. "
    "Prints one JSON object per job; a failure that may pass leaves the job's "
    "row as it was. Exits 0 when no job meets such a failure, else 3 without a "
    "usable login (checked first) or the first such job's code: 4 for a "
    "refused login (stopping at once), 5 for the collector, 11 for Microcosm, "
    "12 for a submission refused before a final receipt; "
    "8 and 9 as for status (9 also for a file a real run may not write)."
)


def add_resubmit_arguments(
    parser: argparse.ArgumentParser,
    *,
    seconds: Callable[[str], float],
    default_timeout: float,
    event_queue_file_help: str,
) -> None:
    """Add the command's options, but not ``--development-collector-url``.

    ``seconds`` parses ``--timeout``; ``default_timeout`` is its default and
    ``event_queue_file_help`` the help of ``--event-queue-file``, both shared
    with the command-line module's other commands.
    """
    parser.add_argument(
        "--python",
        required=True,
        metavar="PATH",
        help="The Python interpreter of a Microcosm checkout's environment, such "
        "as <checkout>/.venv/bin/python; nothing is installed or synced.",
    )
    parser.add_argument(
        "--event-queue-file",
        type=Path,
        default=None,
        metavar="PATH",
        help=event_queue_file_help,
    )
    parser.add_argument(
        "--publication-id",
        default=None,
        metavar="ID",
        help="Handle only this job, also when it was recorded not_resubmitted; "
        "by default every pending job.",
    )
    parser.add_argument(
        "--timeout",
        type=seconds,
        default=default_timeout,
        metavar="SECONDS",
        help="How long to wait for each job's final status (default: %(default)g).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run Microcosm's command and print each planned submission, "
        "sending and recording nothing.",
    )
