"""The request times and expected builds by which the writer keeps changes in order.

``releases.py`` describes the order these keep (its section **Order**): each
release's newest request time is written at the end of the title of every
writer commit, ``[newest requests: <release>=<time>; ...]``, read back from
the commit that last changed ``releases.json``, and dropped once it is older
than ``ORDER_WINDOW_SECONDS``; and a change that names
``expected_current_build`` is compared with the current build in the record
it commits on. These helpers use nothing else of the writer.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final

from microcosm_emitter_interface.publication import PromoteBuild, PublishRelease
from microcosm_emitter_interface.releases import RELEASES_RECORD_PATH

if TYPE_CHECKING:
    from collections.abc import Mapping

    from microcosm_emitter.huggingface.service.hub import DatasetRepository
    from microcosm_emitter_interface.publication import ReleaseChange

#: How long a release change may stay pending: long enough for a Hub outage
#: or a few backoffs (at most five minutes apart), short enough that an old
#: request never lands silently after the operator has moved on.
RELEASE_CHANGE_EXPIRY_SECONDS = 3600.0
#: How long a release's time stays in commit titles, counted back from the
#: Hub's date for the last commit to ``releases.json`` (from the newest time
#: listed when the Hub reports no date). A change requested before a dropped
#: time was requested more than this long before that commit, so it has
#: expired, unless its machine's clock is more than the window minus the
#: expiry slow.
ORDER_WINDOW_SECONDS = 2 * RELEASE_CHANGE_EXPIRY_SECONDS
#: How far after the Hub's date for a writer commit a time in its title may
#: be. Only a clock that runs fast records a later one; it is ignored.
CLOCK_TOLERANCE_SECONDS = 300.0
#: Ends the title of a writer commit once any change that sets ``current``
#: has been applied.
_NEWEST_REQUESTS = re.compile(r" \[newest requests: (?P<entries>[^\]]+)\]$")


def _request_time_text(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).isoformat(timespec="microseconds")


def _request_time(text: str) -> float | None:
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.timestamp() if parsed.tzinfo is not None else None


def _as_written(seconds: float) -> float:
    """``seconds`` as a commit title records it (to the microsecond)."""
    written = _request_time(_request_time_text(seconds))
    return seconds if written is None else written


def _newest_requests_text(newest_requests: Mapping[str, float]) -> str:
    return "; ".join(
        f"{release}={_request_time_text(seconds)}"
        for release, seconds in sorted(newest_requests.items())
    )


def _parsed_newest_requests(title: str | None) -> dict[str, float]:
    """Each release's newest request time from a writer commit's title."""
    match = _NEWEST_REQUESTS.search(title or "")
    if match is None:
        return {}
    newest_requests: dict[str, float] = {}
    for entry in match["entries"].split("; "):
        release, separator, time_text = entry.partition("=")
        seconds = _request_time(time_text) if separator else None
        if release and seconds is not None:
            newest_requests[release] = seconds
    return newest_requests


def _newest_requests_on_record(
    repository: DatasetRepository, head: str, files: list[str]
) -> tuple[dict[str, float], float | None, str | None]:
    """Read the newest request times, and the date and ID of the record's last commit.

    The times, one per release, come from the title of the commit that last
    changed ``releases.json`` at ``head``, and the date is the Hub's for that
    commit. The times are empty without a record, or when that commit was not
    the writer's (P1's one-time migration, for example). A time more than
    ``CLOCK_TOLERANCE_SECONDS`` after the Hub's date is left out. The date and
    the ID are ``None`` when the Hub does not report them.
    """
    if RELEASES_RECORD_PATH not in files:
        return {}, None, None
    record_commit, title, committed_at = repository.last_commit_summary(
        RELEASES_RECORD_PATH, revision=head
    )
    newest_requests = _parsed_newest_requests(title)
    if committed_at is None:
        return newest_requests, None, record_commit
    latest_believable = committed_at + CLOCK_TOLERANCE_SECONDS
    return (
        {
            release: seconds
            for release, seconds in newest_requests.items()
            if seconds <= latest_believable
        },
        committed_at,
        record_commit,
    )


def _newest_per_release(*sources: Mapping[str, float]) -> dict[str, float]:
    newest_requests: dict[str, float] = {}
    for source in sources:
        for release, seconds in source.items():
            written = _as_written(seconds)
            newest_requests[release] = max(
                newest_requests.get(release, written), written
            )
    return newest_requests


def _within_order_window(
    newest_requests: Mapping[str, float], record_committed_at: float | None
) -> dict[str, float]:
    """Return the times a commit title still needs (see ``ORDER_WINDOW_SECONDS``).

    The window ends at the Hub's date for the last commit to
    ``releases.json``, so no machine's clock decides which times are dropped;
    without that date, at the newest time listed.
    """
    if not newest_requests:
        return {}
    window_end = (
        max(newest_requests.values())
        if record_committed_at is None
        else record_committed_at
    )
    oldest_kept = window_end - ORDER_WINDOW_SECONDS
    return {
        release: seconds
        for release, seconds in newest_requests.items()
        if seconds >= oldest_kept
    }


#: A promotion's refusal code when the release's current build is no longer
#: the one its caller read (``expected_current_build``).
CURRENT_BUILD_CHANGED: Final = "CURRENT_BUILD_CHANGED"


def expected_build_differs(change: ReleaseChange, current: str | None) -> bool:
    """Return whether the change expected another current build than ``current``.

    ``current`` is the release's current build in the record the writer
    commits on, ``None`` when it has none. A change that names no expected
    build (a withdrawal, or a change from an earlier interface release) is
    never checked, and neither is a promotion of the build that is already
    current, so that it is found unchanged whatever it expected.
    """
    if not isinstance(change, PublishRelease | PromoteBuild):
        return False
    if not change.names_expected_current_build:
        return False
    if isinstance(change, PromoteBuild) and change.build == current:
        return False
    return change.expected_current_build != current


def current_build_changed_text(
    release: str, current: str | None, expected: str | None
) -> str:
    """Say which build is current and which one the caller read, in lowercase."""
    now = (
        f"the current build of {release} is {current}"
        if current is not None
        else f"the release {release} has no current build"
    )
    read = (
        f"the caller read {expected} as current"
        if expected is not None
        else "the caller read no current build"
    )
    return f"{now}, but {read} before handing this change over"
