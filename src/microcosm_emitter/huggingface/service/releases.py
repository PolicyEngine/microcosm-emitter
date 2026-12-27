"""The release writer: the only code that changes a repository's ``releases.json``.

The repository is a Hugging Face dataset repository. Each change (publish a
build, make a build current, withdraw a build) is one commit:

1. read ``releases.json`` and the file list at ``main``'s head;
2. apply the change to the record;
3. run the shared checks in ``microcosm_emitter_interface.releases``;
4. commit the new build folder (for a publication) and ``releases.json``
   with ``parent_commit`` set to that head.

If another commit landed first, the Hub refuses the stale parent; the writer
then reads the new head and applies the change again, so concurrent
publications never lose each other's changes. The writer creates no Hugging
Face tags or branches, no ``current/`` folder and no ``latest*.json`` file,
and never touches existing tags or files outside the new build folder.

Who may make a change is not settled; ``ReleaseChangePolicy`` is where that
decision plugs in. The module applies it when a change is handed over, with
the caller's identity, and the default allows every change.

**Order.** A queued change can wait (an outage, a missing credential, backoff)
while newer changes land, from this machine or another one. Order is kept
per release: changes to different releases of one repository cannot undo
each other. So:

- A change still pending ``RELEASE_CHANGE_EXPIRY_SECONDS`` after it was handed
  over is final: ``refused`` with ``REQUEST_EXPIRED``. It never lands days
  later, for example after ``hf auth login``.
- A change that sets ``current`` (a promotion, or a publication that makes
  its build current; see ``sets_current``) is overtaken when such a change
  to the same release, requested after it, has already landed. An overtaken
  promotion is refused with ``NEWER_CHANGE_LANDED``. An overtaken
  publication still adds its build but leaves ``current`` as the newer
  change set it, so two publications that land at once both keep their
  builds and the newer request's build is current (plan item 5).
- The writer knows which changes landed from two places: this machine's
  queue (its own changes that set ``current`` and landed, including ones
  that left the record unchanged; a publication only when it made its build
  current), and the title of the commit that last
  changed ``releases.json``, which ends
  ``[newest requests: <release>=<time>; ...]``: for each release, the newest
  request time of the changes applied to it that set ``current``. Every
  writer commit carries those times forward, dropping a release's time once
  it is ``ORDER_WINDOW_SECONDS`` older than the Hub's date for the last
  commit to ``releases.json``, by which point every change requested before
  it has expired.
- A change that sets ``current`` and names ``expected_current_build`` (the
  current build its caller read before handing it over, which every request
  built with this interface release names) is also overtaken when the
  record at the head it commits on names another current build: a change
  requested earlier may have landed since the caller read it. Such a
  promotion is refused with ``CURRENT_BUILD_CHANGED``, and such a
  publication adds its build and leaves ``current`` as it is. The check
  runs on every attempt, so again after a stale-parent refusal. A promotion
  of the build that is already current is not checked: it is found
  unchanged.
- A withdrawal, and a publication that only adds a build, never change
  ``current``: they are never overtaken, never count as newer, and add no
  time. A withdrawal cannot conflict with a change to ``current`` either:
  ``withdraw_build`` refuses the current build and ``make_current`` refuses
  a withdrawn one, whichever lands first.

What this cannot see: a newer change on another machine that left
``releases.json`` unchanged (promoting the build that is already current)
makes no commit, so it leaves no time in a commit title; only the expiry
bounds how late an older change can still land after it.

Request times come from each machine's clock, so two machines whose clocks
differ by some amount can still land changes in the wrong order when they
were requested less than that amount apart. Every change is requested before
its commit, so a time in a commit title more than ``CLOCK_TOLERANCE_SECONDS``
after the Hub's date for that commit comes from a clock that runs fast, and
is ignored: such a machine's change is then ordered only by its own queue
and the expiry, but it can neither block later changes to its release on
other machines until real time catches up, nor push other releases' times
out of the titles.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Literal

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
from microcosm_emitter.huggingface.service.promotion_reports import (
    commit_description,
    current_before_change,
    current_before_commit,
    current_build,
    folder_commit_record,
    named_report_violations,
)
from microcosm_emitter.huggingface.service.queue import sha256_file
from microcosm_emitter.huggingface.service.release_order import (
    CURRENT_BUILD_CHANGED,
    RELEASE_CHANGE_EXPIRY_SECONDS,
    _as_written,
    _newest_per_release,
    _newest_requests_on_record,
    _newest_requests_text,
    _within_order_window,
    current_build_changed_text,
    expected_build_differs,
)
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseChange,
)
from microcosm_emitter_interface.releases import (
    RELEASE_MANIFEST_NAME,
    RELEASES_RECORD_PATH,
    ReleaseRecordError,
    ReleasesRecord,
    Violation,
    add_build,
    build_folder,
    check_change,
    check_commit,
    check_repository,
    make_current,
    withdraw_build,
)

if TYPE_CHECKING:
    from pathlib import Path

PARENT_CONFLICT = "PARENT_CONFLICT"
#: A change to the same release's ``current``, requested after this one, has
#: already landed.
NEWER_CHANGE_LANDED = "NEWER_CHANGE_LANDED"
#: The change was still pending ``RELEASE_CHANGE_EXPIRY_SECONDS`` after it
#: was handed over.
REQUEST_EXPIRED = "REQUEST_EXPIRED"
type ReleaseStatus = Literal["pending", "published", "refused"]


@dataclass(frozen=True)
class ReleaseCaller:
    """Who handed a release change over, as far as the emitter can tell.

    ``user`` is the account the emitter runs as, which is the build's;
    ``parent_pid`` is the build process that started this emitter host. Who
    may promote or withdraw is not settled, so this may gain fields once it
    is.
    """

    user: str
    parent_pid: int


#: Returns ``None`` to allow a change, or a reason to refuse it
#: (``NOT_AUTHORIZED``). It runs when the change is handed over, so a refused
#: change is never queued.
type ReleaseChangePolicy = Callable[[ReleaseChange, ReleaseCaller], str | None]


# A ReleaseChangePolicy, which is called with the change and its caller; this
# one allows every change, so it reads neither.
def allow_every_change(change: ReleaseChange, caller: ReleaseCaller) -> str | None:  # noqa: ARG001
    """Allow every change by returning ``None``: the default ``ReleaseChangePolicy``.

    It stays the default until who may change releases is decided.
    """
    return None


@dataclass(frozen=True)
class ReleaseOutcome:
    """One attempt's result: final unless ``retry``.

    ``current`` is set only when ``published``: the release's current build
    in ``releases.json`` once the change was applied (or found applied), or
    ``None`` when the release has no current build. ``record`` is the
    ``releases.json`` at ``commit`` when the writer wrote it there, or found
    it already as the change would write it (see ``_found_unchanged``), or,
    for a described publication with ``make_current`` found already
    published, the one at the commit that added its folder (see
    ``_already_published``). It is ``None`` on every other status.

    ``previous_current`` is the release's current build in ``releases.json``
    at the parent of the commit that made the change, which the collector is
    told with the change: always for a committed change, and whenever
    ``record`` is set for a change with collector provenance. ``None`` when
    there was none, and on every other outcome.
    """

    status: ReleaseStatus
    error_code: str | None = None
    message: str | None = None
    commit: str | None = None
    retry: bool = False
    committed: bool = False
    current: str | None = None
    record: bytes | None = field(default=None, repr=False)
    previous_current: str | None = None


def _refused(code: str, message: str) -> ReleaseOutcome:
    return ReleaseOutcome("refused", code, message)


def _pending(code: str) -> ReleaseOutcome:
    return ReleaseOutcome("pending", code, retry=True)


def _read_from_hub[**Arguments, Result](
    read: Callable[Arguments, Result],
    *arguments: Arguments.args,
    **options: Arguments.kwargs,
) -> Result | ReleaseOutcome:
    """Return what ``read`` returns, or a pending outcome if it raised.

    For reads of the Hub (and of what it returned) whose failure is worth a
    retry: ``REPOSITORY_UNAVAILABLE``.
    """
    try:
        return read(*arguments, **options)
    # Any failure reading the Hub leaves the change pending for a retry.
    except Exception:  # noqa: BLE001
        return _pending(REPOSITORY_UNAVAILABLE)


def _preserved_files(change: PublishRelease) -> ReleaseOutcome | None:
    for item in change.files:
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


def expired_change(requested_at: float, now: float) -> ReleaseOutcome | None:
    """``REQUEST_EXPIRED`` once a change has waited too long; else ``None``."""
    if now - requested_at <= RELEASE_CHANGE_EXPIRY_SECONDS:
        return None
    return _refused(
        REQUEST_EXPIRED,
        "The change did not land within an hour of its request; request it "
        "again if it is still wanted.",
    )


def sets_current(change: ReleaseChange) -> bool:
    """Return whether the change sets the release's ``current``.

    That is a promotion, or a publication that makes its build current. Only
    such changes to one release can undo each other, so only they are
    overtaken by a newer one that landed first, and only they count as newer
    changes. A withdrawal never changes ``current``, and the record's rules
    refuse whichever of a withdrawal and a promotion of the same build lands
    second, so withdrawals are not ordered.
    """
    return isinstance(change, PromoteBuild) or (
        isinstance(change, PublishRelease) and change.make_current
    )


def _commit_message(
    change: ReleaseChange,
    newest_requests: Mapping[str, float],
    *,
    makes_current: bool,
) -> str:
    release, build = change.release, change.build
    if isinstance(change, PublishRelease):
        suffix = " and make it current" if makes_current else ""
        title = f"Publish build {build} of {release}{suffix}"
    elif isinstance(change, PromoteBuild):
        title = f"Make build {build} the current build of {release}"
    else:
        title = f"Withdraw build {build} of {release}"
    if not newest_requests:
        return title
    return f"{title} [newest requests: {_newest_requests_text(newest_requests)}]"


def _not_made_current(
    change: PublishRelease, record: ReleasesRecord, *, current_build_changed: bool
) -> str:
    current = record.releases[change.release].current
    if current_build_changed:
        reason = current_build_changed_text(
            change.release, current, change.expected_current_build
        )
        return (
            f"Build {change.build} of {change.release} was published but not "
            f"made current: {reason}."
        )
    now_current = (
        f"the current build is {current}"
        if current is not None
        else "the release has no current build"
    )
    return (
        f"Build {change.build} of {change.release} was published but not made "
        f"current: a change to {change.release} requested after this one has "
        f"already landed, and {now_current}."
    )


def _refused_for(violations: Sequence[Violation]) -> ReleaseOutcome:
    """Refused with the first broken rule's code and every rule's message."""
    return _refused(violations[0].code, "; ".join(item.message for item in violations))


@dataclass(frozen=True)
class _ReleaseWrite:
    """A release change being applied, and what every attempt at it shares."""

    change: ReleaseChange
    published_at: str
    #: When the change was handed over, as a commit title records it.
    requested: float
    newest_local_requests: Mapping[str, float] | None
    #: The build's folder, ``releases/<release>/<build>``.
    folder: str
    #: Each file a publication adds to that folder, with its local path.
    new_files: dict[str, Path]


@dataclass(frozen=True)
class _HeadState:
    """What one attempt read at ``main``'s head."""

    head: str
    files: list[str]
    record_bytes: bytes | None
    before: ReleasesRecord | None


@dataclass(frozen=True)
class _ReleaseOrder:
    """Where a change stands among the changes to ``current`` that landed.

    ``newest_requests`` is each release's newest request time so far. The
    order is never changed: the commit's message uses a copy that adds this
    change's time. ``record_commit`` is the commit that last changed
    ``releases.json`` at the head, when the Hub reports it. ``overtaken``
    is true when a newer request landed, or when ``current_build_changed``:
    no newer request landed, but the head's record names another current
    build than the change expected.
    """

    newest_requests: Mapping[str, float]
    record_committed_at: float | None
    changes_current: bool
    overtaken: bool
    current_build_changed: bool
    makes_current: bool
    record_commit: str | None


def apply_release_change(
    repository: DatasetRepository,
    change: ReleaseChange,
    *,
    published_at: str,
    requested_at: float | None = None,
    newest_local_requests: Mapping[str, float] | None = None,
) -> ReleaseOutcome:
    """Apply one validated release change, or report why it did not land.

    ``requested_at`` is when the change was handed over (now, by default).
    ``newest_local_requests`` gives, for each release, the newest request time
    of this machine's changes to it that set ``current`` (see
    ``sets_current``) and landed on the repository.
    """
    requested = _as_written(time.time() if requested_at is None else requested_at)
    if isinstance(change, PublishRelease):
        preserved = _preserved_files(change)
        if preserved is not None:
            return preserved
    folder = build_folder(change.release, change.build)
    write = _ReleaseWrite(
        change=change,
        published_at=published_at,
        requested=requested,
        newest_local_requests=newest_local_requests,
        folder=folder,
        new_files={
            f"{folder}/{item.name}": item.local_path
            for item in (change.files if isinstance(change, PublishRelease) else ())
        },
    )
    for _ in range(MAX_PARENT_CONFLICT_ATTEMPTS):
        outcome = _attempt_release_change(repository, write)
        if outcome is not None:
            return outcome
    return _pending(PARENT_CONFLICT)


def _attempt_release_change(
    repository: DatasetRepository, write: _ReleaseWrite
) -> ReleaseOutcome | None:
    """Apply the change once, at ``main``'s head as it is now.

    Returns ``None`` when another commit landed first, so that the change is
    applied again at the new head.
    """
    try:
        state = _read_head_state(repository)
    except ReleaseRecordError as error:
        return _refused_for(error.violations)
    # Any other failure reading the Hub leaves the change pending for a retry.
    except Exception:  # noqa: BLE001
        return _pending(REPOSITORY_UNAVAILABLE)
    record = state.before or ReleasesRecord.empty()
    if isinstance(write.change, PublishRelease) and any(
        path.startswith(write.folder + "/") for path in state.files
    ):
        return _already_published(repository, write.change, record, state.head)
    read = _read_from_hub(
        _newest_requests_on_record, repository, state.head, state.files
    )
    if isinstance(read, ReleaseOutcome):
        return read
    on_record, record_committed_at, record_commit = read
    order = _release_order(
        write, state.before, on_record, record_committed_at, record_commit
    )
    after = _checked_record(repository, write, state, record, order)
    if isinstance(after, ReleaseOutcome):
        return after
    return _commit_release_record(repository, write, state, after, order)


def _read_head_state(repository: DatasetRepository) -> _HeadState:
    """Read ``main``'s head, its files and its parsed ``releases.json``, if any.

    Raises ``ReleaseRecordError`` for a record that breaks the rules.
    """
    head = repository.head_revision()
    files = repository.list_files(revision=head)
    record_bytes = (
        repository.download(RELEASES_RECORD_PATH, revision=head)
        if RELEASES_RECORD_PATH in files
        else None
    )
    before = None if record_bytes is None else ReleasesRecord.parse(record_bytes)
    return _HeadState(head, files, record_bytes, before)


def _release_order(
    write: _ReleaseWrite,
    before: ReleasesRecord | None,
    on_record: Mapping[str, float],
    record_committed_at: float | None,
    record_commit: str | None,
) -> _ReleaseOrder:
    """Compare the change with the newest landed changes to its release.

    ``before`` is the record at the head this attempt commits on, whose
    current build a change naming ``expected_current_build`` must expect.
    """
    change = write.change
    newest_requests = _newest_per_release(on_record, write.newest_local_requests or {})
    newest_for_release = newest_requests.get(change.release)
    changes_current = sets_current(change)
    newer_change_landed = (
        changes_current
        and newest_for_release is not None
        and newest_for_release > write.requested
    )
    current_build_changed = (
        changes_current
        and not newer_change_landed
        and expected_build_differs(change, current_build(before, change.release))
    )
    overtaken = newer_change_landed or current_build_changed
    makes_current = (
        isinstance(change, PublishRelease) and change.make_current and not overtaken
    )
    return _ReleaseOrder(
        newest_requests=newest_requests,
        record_committed_at=record_committed_at,
        changes_current=changes_current,
        overtaken=overtaken,
        current_build_changed=current_build_changed,
        makes_current=makes_current,
        record_commit=record_commit,
    )


def _checked_record(
    repository: DatasetRepository,
    write: _ReleaseWrite,
    state: _HeadState,
    record: ReleasesRecord,
    order: _ReleaseOrder,
) -> ReleasesRecord | ReleaseOutcome:
    """Return the record after the change, or the outcome that stops it.

    The change is refused when a newer change, or another current build
    than it expected, overtook a promotion, or when the new record or the
    commit would break a rule; it stays pending when the checks could not
    read the files they need.
    """
    change = write.change
    if order.current_build_changed and isinstance(change, PromoteBuild):
        reason = current_build_changed_text(
            change.release,
            current_build(state.before, change.release),
            change.expected_current_build,
        )
        return _refused(
            CURRENT_BUILD_CHANGED,
            f"{reason[0].upper()}{reason[1:]}; request it again, as a new "
            "request, if it is still wanted.",
        )
    if order.overtaken and isinstance(change, PromoteBuild):
        return _refused(
            NEWER_CHANGE_LANDED,
            f"A change to {change.release} requested after this one has already "
            "landed; request this change again, as a new request, if it is "
            "still wanted.",
        )
    try:
        after = _changed_record(
            record,
            change,
            published_at=write.published_at,
            makes_current=order.makes_current,
        )
    except ReleaseRecordError as error:
        return _refused_for(error.violations)
    added_paths = [*write.new_files, RELEASES_RECORD_PATH]
    try:
        violations = _commit_violations(repository, write, state, after, added_paths)
    # Any failure while the checks read files leaves the change pending for a retry.
    except Exception:  # noqa: BLE001
        return _pending(REPOSITORY_UNAVAILABLE)
    if violations:
        return _refused_for(violations)
    return after


def _changed_record(
    record: ReleasesRecord,
    change: ReleaseChange,
    *,
    published_at: str,
    makes_current: bool,
) -> ReleasesRecord:
    """Return ``record`` with the change applied.

    Raises ``ReleaseRecordError`` when the record's rules refuse the change.
    """
    release, build = change.release, change.build
    if isinstance(change, PublishRelease):
        return add_build(
            record,
            release=release,
            build=build,
            release_role=change.release_role,
            published_at=published_at,
            make_current=makes_current,
        )
    if isinstance(change, PromoteBuild):
        return make_current(record, release=release, build=build)
    return withdraw_build(record, release=release, build=build)


def _commit_violations(
    repository: DatasetRepository,
    write: _ReleaseWrite,
    state: _HeadState,
    after: ReleasesRecord,
    added_paths: list[str],
) -> list[Violation]:
    """Run the shared checks, and a promotion's report check, on the commit."""

    def read_file(path: str, revision: str = state.head) -> bytes:
        local = write.new_files.get(path)
        if local is not None:
            return local.read_bytes()
        return repository.download(path, revision=revision)

    return [
        *check_change(state.before, after),
        *check_commit(
            before_files=state.files,
            added_paths=added_paths,
            deleted_paths=[],
            before=state.before,
            after=after,
        ),
        *check_repository(after, [*state.files, *added_paths], read_file),
        *named_report_violations(
            write.change, files_at_head=state.files, read_file=read_file
        ),
    ]


def _commit_release_record(
    repository: DatasetRepository,
    write: _ReleaseWrite,
    state: _HeadState,
    after: ReleasesRecord,
    order: _ReleaseOrder,
) -> ReleaseOutcome | None:
    """Commit the new build folder and ``releases.json`` on ``state.head``.

    Returns ``None`` when the Hub refused the parent because another commit
    landed first.
    """
    change = write.change
    release = change.release
    current = after.releases[release].current
    record = after.serialize()
    if not write.new_files and state.record_bytes == record:
        # Nothing to write (the build is already current, for example):
        # the Hub would skip an empty commit and answer with its head.
        return _found_unchanged(
            repository,
            change,
            order.record_commit,
            ReleaseOutcome(
                "published", commit=state.head, current=current, record=record
            ),
        )
    operations = [add_operation(path, local) for path, local in write.new_files.items()]
    operations.append(add_operation(RELEASES_RECORD_PATH, record))
    newest_requests = (
        {**order.newest_requests, release: write.requested}
        if order.changes_current and not order.overtaken
        else order.newest_requests
    )
    message = _commit_message(
        change,
        _within_order_window(newest_requests, order.record_committed_at),
        makes_current=order.makes_current,
    )
    try:
        commit = repository.commit(
            operations,
            message=message,
            parent_commit=state.head,
            description=commit_description(change),
        )
    # A failed commit is tried again after a parent conflict, and otherwise
    # leaves the change pending for a retry.
    except Exception as error:  # noqa: BLE001
        if is_parent_conflict(error):
            return None
        return _pending(UPLOAD_FAILED)
    note = (
        _not_made_current(
            change, after, current_build_changed=order.current_build_changed
        )
        if order.overtaken and isinstance(change, PublishRelease)
        else None
    )
    # The commit's parent is state.head, whose record the writer read.
    return ReleaseOutcome(
        "published",
        message=note,
        commit=commit,
        committed=True,
        current=current,
        record=record,
        previous_current=current_build(state.before, release),
    )


def _found_unchanged(
    repository: DatasetRepository,
    change: ReleaseChange,
    record_commit: str | None,
    at_head: ReleaseOutcome,
) -> ReleaseOutcome:
    """Return the outcome of a change that found ``releases.json`` as it would write it.

    Nothing is committed, so the receipt reports ``main``'s head (``at_head``),
    except for a promotion or withdrawal with collector provenance: its
    ``releases-record`` submission names the commit that wrote
    ``releases.json``, never a later head, so its receipt names
    ``record_commit``, the last commit to change ``releases.json`` at the
    head, and it stays pending until the Hub reports it, as a publication of
    an already published build does. Its ``previous_current`` is read at the
    parent of the commit that made the change (``current_before_change``); a
    failure to read it leaves the change pending too.
    """
    if isinstance(change, PublishRelease) or change.collector is None:
        return at_head
    if record_commit is None:
        return _pending(REPOSITORY_UNAVAILABLE)
    previous_current = _read_from_hub(
        current_before_change, repository, change, record_commit
    )
    if isinstance(previous_current, ReleaseOutcome):
        return previous_current
    return replace(at_head, commit=record_commit, previous_current=previous_current)


def _already_published(
    repository: DatasetRepository,
    change: PublishRelease,
    record: ReleasesRecord,
    head: str,
) -> ReleaseOutcome:
    """Refuse a publication whose build folder exists, unless this build landed.

    A retried publication whose earlier attempt landed (its commit raised, or
    the receipt was lost) finds its build listed with a byte-identical
    manifest: that is ``published``, not refused, even if another build has
    been made current since. Publishing never promotes an already published
    build; ``promote_build`` does that. The receipt's commit is the one that
    added the build's folder (a build folder is never rewritten, so it last
    changed the manifest). A publication with collector provenance, whose
    submissions name that commit, stays pending until the Hub reports it;
    one without provenance reports the head instead, as before. Its
    ``record`` is the ``releases.json`` at that commit, whatever the head
    names now (``folder_commit_record``).
    """
    release, build = change.release, change.build
    entry = record.releases.get(release)
    manifest_path = f"{build_folder(release, build)}/{RELEASE_MANIFEST_NAME}"
    local_manifest = next(
        item.local_path for item in change.files if item.name == RELEASE_MANIFEST_NAME
    )
    exists_message = f"{build_folder(release, build)}/ already exists."
    if entry is None or build not in entry.builds:
        return _refused("BUILD_FOLDER_EXISTS", exists_message)
    try:
        same = repository.download(manifest_path, revision=head) == (
            local_manifest.read_bytes()
        )
        commit = repository.last_commit(manifest_path) if same else None
        folder_record = folder_commit_record(repository, change, commit)
        previous_current = (
            None
            if folder_record is None or commit is None
            else current_before_commit(repository, release, commit)
        )
    # Any failure reading either manifest, the commit, its releases.json or
    # the one at its parent leaves the change pending for a retry.
    except Exception:  # noqa: BLE001
        return _pending(REPOSITORY_UNAVAILABLE)
    if not same:
        return _refused("BUILD_FOLDER_EXISTS", exists_message)
    if not commit:
        if change.collector is not None:
            # Its collector submissions must name the commit that added the
            # folder, never a later head.
            return _pending(REPOSITORY_UNAVAILABLE)
        commit = head
    message = None
    if change.make_current and entry.current != build:
        message = (
            f"Build {build} of {release} was already published; the current "
            f"build is {entry.current}."
        )
    return ReleaseOutcome(
        "published",
        message=message,
        commit=commit,
        current=entry.current,
        record=folder_record,
        previous_current=previous_current,
    )
