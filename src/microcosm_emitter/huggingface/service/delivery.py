"""Delivery cycles: at most one Hugging Face commit per repository per cycle.

Each cycle finds the repositories with work due, leases each one, and makes
one commit: a due job (a dataset bundle, the deletion of a staged bundle or a
release change), or every pending staging run file of that repository at
once. The module runs the
run-file cycle on the host's thread and each job kind's cycle on its own
worker thread (see ``workers``), so a long upload holds only its own
repository. Failures keep the work queued and back off; nothing here raises
into the build.
"""

from __future__ import annotations

import contextlib
import sys
import threading
import time
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from microcosm_emitter.huggingface.service.bundles import stage_bundle
from microcosm_emitter.huggingface.service.deletions import (
    DeletionOutcome,
    delete_staged_bundle,
)
from microcosm_emitter.huggingface.service.hub import UPLOAD_FAILED, DatasetRepository
from microcosm_emitter.huggingface.service.releases import (
    ReleaseOutcome,
    apply_release_change,
    expired_change,
    sets_current,
)
from microcosm_emitter.huggingface.service.requests import (
    RequestRefusedError,
    deletion_from_message,
    release_change_from_message,
)
from microcosm_emitter.huggingface.service.run_files import commit_run_files
from microcosm_emitter.submissions.planning import (
    PREVIOUS_CURRENT_FILE,
    is_publication,
    makes_current,
    previous_current_file,
    wants_releases_record,
)
from microcosm_emitter_interface.bundles import STAGED_BUNDLE_DELETION
from microcosm_emitter_interface.publication import RELEASE_CHANGE
from microcosm_emitter_interface.releases import RELEASES_RECORD_PATH
from microcosm_emitter_interface.verification_reports import VERIFICATION_REPORT_ROLE

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from huggingface_hub import HfApi

    from microcosm_emitter.huggingface.service.queue import ClaimedJob, HandoverQueue

# Each print in this module that suppresses Ruff's T201 writes one of its
# messages to standard error on purpose; none is leftover debugging output.

#: How long a repository or job lease lasts without renewal. While a delivery
#: runs, its leases are renewed every ``LEASE_RENEWAL_SECONDS``, so a long
#: upload keeps them; an emitter that was killed stops renewing, and another
#: emitter on this machine takes the repository over within one lease.
REPOSITORY_LEASE_SECONDS = 120.0
LEASE_RENEWAL_SECONDS = 30.0
#: The job kinds this emitter delivers.
DATASET_BUNDLE = "dataset_bundle"
#: A release change that emitter releases before this kind existed would
#: apply without what it needs, so it has a kind they never claim: a
#: promotion naming its report or giving a reason (the report check, the
#: commit description), a publication adding a report or giving a reason
#: (the commit description), or a described publication that asks to make
#: its build current (the ``releases.json`` kept for its collector row). It
#: waits for an emitter that has this kind, and is stored as
#: ``release_change`` once it settles.
RELEASE_CHANGE_V2 = "release_change_v2"
#: A release change that names ``expected_current_build``, which emitter
#: releases before this kind existed would drop, making the change current
#: whatever the current build is now. It too waits for an emitter that has
#: this kind, and is stored as ``release_change`` once it settles, unless it
#: is a publication kept from current (see ``settled_release_kind``).
RELEASE_CHANGE_V3 = "release_change_v3"
#: The kinds of release-change job, which this emitter treats alike.
RELEASE_CHANGE_KINDS = frozenset({RELEASE_CHANGE, RELEASE_CHANGE_V2, RELEASE_CHANGE_V3})
SUPPORTED_JOB_KINDS = frozenset(
    {DATASET_BUNDLE, STAGED_BUNDLE_DELETION, *RELEASE_CHANGE_KINDS}
)
#: Job kinds that skip the spacing between commits: release changes are rare
#: and a build waits for them. Bundles, their deletions and run files keep it.
UNSPACED_JOB_KINDS = RELEASE_CHANGE_KINDS
CREDENTIAL_MISSING = "CREDENTIAL_MISSING"
CREDENTIAL_MISSING_MESSAGE = (
    "Microcosm Hugging Face uploads are paused: no Hugging Face credential was "
    "found (HF_TOKEN, HUGGINGFACE_TOKEN or `hf auth login`). Handed-over files "
    "stay queued; the build will continue."
)
UPLOAD_FAILED_MESSAGE = (
    "A Microcosm Hugging Face upload failed ({error_type}); handed-over files "
    "stay queued for a later attempt and the build will continue."
)


def never_stop() -> bool:
    """Return ``False``: the stop check of a cycle that no worker runs."""
    return False


def queued_folder(request: Mapping[str, Any]) -> str:
    """Return a queued deletion's ``<prefix>/<run_id>``, or ``""`` without both."""
    prefix, run_id = request.get("prefix"), request.get("run_id")
    if isinstance(prefix, str) and isinstance(run_id, str):
        return f"{prefix}/{run_id}"
    return ""


def iso_timestamp(seconds: float) -> str:
    """Microcosm ``staging._now()`` format, at ``seconds``."""
    return datetime.fromtimestamp(seconds, UTC).replace(microsecond=0).isoformat()


@dataclass(frozen=True)
class LeaseRenewal:
    """How ``HeldLeases`` keeps its leases renewed.

    Every ``renewal_seconds`` each lease is extended to ``lease_seconds`` after
    ``clock()``, until ``stop_requested`` turns true.
    """

    clock: Callable[[], float]
    lease_seconds: float
    renewal_seconds: float
    stop_requested: Callable[[], bool] = never_stop


def release_change_kind(request: Mapping[str, Any]) -> str:
    """Return the job kind a release change's queued request is queued under."""
    if "expected_current_build" in request:
        return RELEASE_CHANGE_V3
    files = request.get("files")
    adds_report = isinstance(files, list) and any(
        isinstance(item, dict) and item.get("role") == VERIFICATION_REPORT_ROLE
        for item in files
    )
    needs_this_kind = (
        "verification_report_sha256" in request
        or "forced_reason" in request
        or adds_report
        or (is_publication(request) and wants_releases_record(request))
    )
    return RELEASE_CHANGE_V2 if needs_this_kind else RELEASE_CHANGE


def kept_from_current(request: Mapping[str, Any], current: str | None) -> bool:
    """Whether a publication asked to make its build current, and ``current`` is not it.

    ``current`` is the current build its landing left, as its receipt says.
    A publication is kept from current when a newer change to ``current``
    landed first, when the release's current build was not the one it
    expected, or when it was found already published after another build
    became current. It did not change ``current``, so no change ordered by
    request time must follow it.
    """
    return makes_current(request) and current != request.get("build")


def settled_release_kind(
    kind: str, request: Mapping[str, Any], result: _JobResult
) -> str | None:
    """Return the kind a release change is stored under once it settles, if another.

    A ``release_change_v2`` or ``release_change_v3`` row is stored as
    ``release_change``, so that earlier emitter releases on the machine list
    it as a landed change and still order their changes to ``current`` after
    it. A published ``release_change_v3`` publication kept from current (see
    ``kept_from_current``) keeps its kind: those releases count every landed
    publication with ``make_current`` as a change to ``current``, and its
    request time can be newer than the change that set it, which would make
    changes requested before it look overtaken.
    """
    if (
        kind == RELEASE_CHANGE_V3
        and result.status == "published"
        and kept_from_current(request, result.current)
    ):
        return None
    return RELEASE_CHANGE if kind in {RELEASE_CHANGE_V2, RELEASE_CHANGE_V3} else None


@dataclass(frozen=True)
class _DeliveryWork:
    """The work one delivery may commit to a repository.

    A due job of ``job_kinds`` comes first; otherwise, with ``run_files``, the
    repository's pending run files, which ``at_shutdown`` commits whether or
    not they are due.
    """

    job_kinds: frozenset[str]
    run_files: bool
    at_shutdown: bool = False


@dataclass(frozen=True)
class _JobResult:
    """One attempt at a job, as its receipt and the queue record it.

    ``revision`` is the attempt's commit; ``message`` and ``current`` are
    recorded only for a release change, and ``deleted_files`` only for a
    deletion. ``kept_files`` are kept with the hand-over for its other
    destinations, outside the receipt.
    """

    status: str
    error_code: str | None
    retry: bool
    committed: bool = False
    revision: str | None = None
    message: str | None = None
    current: str | None = None
    kept_files: Mapping[str, bytes] | None = None
    deleted_files: int = 0


class HeldLeases:
    """A repository lease, and the job lease once one is claimed, kept renewed.

    A thread renews both every ``renewal_seconds`` until ``stop``, or until
    ``stop_requested`` turns true: an attempt abandoned at shutdown then
    frees its leases within one lease. Read ``repository_lease`` and ``job``
    only after ``stop``: they then name the current leases, which releasing
    the repository and finishing the job must match. ``for_job`` holds a job
    without a repository lease, as a collector submission does.
    """

    def __init__(
        self,
        queue: HandoverQueue,
        repository: str | None,
        lease: float,
        *,
        renewal: LeaseRenewal,
    ) -> None:
        """Record the leases to renew; ``start`` runs the renewal thread.

        ``lease`` is when the repository lease ends. ``repository`` is ``None``
        when only a job is held (see ``for_job``).
        """
        self.queue, self.repository = queue, repository
        self.repository_lease = lease
        self.job: ClaimedJob | None = None
        self.clock = renewal.clock
        self.lease_seconds = renewal.lease_seconds
        self.renewal_seconds = renewal.renewal_seconds
        self.stop_requested = renewal.stop_requested
        self._lock = threading.Lock()
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._renew_until_stopped, daemon=True)

    @classmethod
    def for_job(
        cls,
        queue: HandoverQueue,
        job: ClaimedJob,
        *,
        renewal: LeaseRenewal,
    ) -> HeldLeases:
        """``job``'s lease alone, with no repository lease."""
        held = cls(queue, None, 0.0, renewal=renewal)
        held.hold_job(job)
        return held

    def start(self) -> HeldLeases:
        """Start the renewal thread and return this object."""
        self._thread.start()
        return self

    def hold_job(self, job: ClaimedJob) -> None:
        """Hold ``job``'s lease too, so that later renewals extend it."""
        with self._lock:
            self.job = job

    def renew(self) -> None:
        """Extend the held leases to ``lease_seconds`` from now.

        A lease that already ends later is left as it is, and so is one the
        queue no longer matches because another writer has taken it over.
        """
        with self._lock:
            renewed = self.clock() + self.lease_seconds
            if (
                self.repository is not None
                and renewed > self.repository_lease
                and self.queue.renew_repository(
                    self.repository, self.repository_lease, renewed
                )
            ):
                self.repository_lease = renewed
            job = self.job
            if (
                job is not None
                and renewed > job.lease_until
                and self.queue.renew_job(job, renewed)
            ):
                self.job = replace(job, lease_until=renewed)

    def _renew_until_stopped(self) -> None:
        while not self._stopped.wait(self.renewal_seconds):
            if self.stop_requested():
                return
            # A failed renewal leaves the lease to expire; the delivery's
            # own result is recorded only if it still holds the lease.
            with contextlib.suppress(Exception):
                self.renew()

    def stop(self) -> None:
        """Stop renewing and wait for the renewal thread to finish."""
        self._stopped.set()
        if self._thread.is_alive():
            self._thread.join()


class HuggingFaceDelivery:
    """Commit queued hand-overs with the build's credential."""

    def __init__(
        self,
        queue: HandoverQueue,
        *,
        api_factory: Callable[[], Any | None],
        clock: Callable[[], float] = time.time,
        lease_renewal_seconds: float = LEASE_RENEWAL_SECONDS,
    ) -> None:
        """Hold the queue, the Hub client factory and the clock.

        ``api_factory`` returns a Hub client, or ``None`` when there is no
        credential.
        """
        self.queue = queue
        self.api_factory = api_factory
        self.clock = clock
        self.lease_renewal_seconds = lease_renewal_seconds
        self._warned: set[str] = set()
        self._warning_lock = threading.Lock()

    def warn_once(self, key: str, message: str) -> None:
        """Print ``message`` to standard error, once per ``key``."""
        with self._warning_lock:
            if key in self._warned:
                return
            self._warned.add(key)
        print(message, file=sys.stderr, flush=True)  # noqa: T201

    def run_cycle(self) -> int:
        """Every kind of work, on the calling thread; return how many commits.

        A repository with a due job gets the job, and its run files wait for
        a later cycle. Used when nothing runs the cycles below on their own
        threads, for example a module driven by hand in tests.
        """
        return self._cycle(job_kinds=SUPPORTED_JOB_KINDS, run_files=True)

    def run_file_cycle(self) -> int:
        """Commit each due repository's pending run files; return how many."""
        return self._cycle(job_kinds=frozenset(), run_files=True)

    def job_cycle(
        self,
        kinds: frozenset[str],
        *,
        stop_requested: Callable[[], bool] = never_stop,
    ) -> int:
        """Deliver one due job of ``kinds`` per repository; return how many.

        ``stop_requested`` is checked before each repository, once its lease
        is taken, and once its job is claimed, immediately before the upload
        begins. Once it is true (shutdown has begun), the cycle starts no
        upload and returns; an upload that began before that continues.
        """
        return self._cycle(
            job_kinds=kinds & SUPPORTED_JOB_KINDS,
            run_files=False,
            stop_requested=stop_requested,
        )

    def _cycle(
        self,
        *,
        job_kinds: frozenset[str],
        run_files: bool,
        stop_requested: Callable[[], bool] = never_stop,
    ) -> int:
        repositories = self.queue.due_repositories(
            self.clock(),
            kinds=job_kinds,
            unspaced_kinds=UNSPACED_JOB_KINDS,
            run_files=run_files,
        )
        if not repositories:
            return 0
        api = self.api_factory()
        work = _DeliveryWork(job_kinds=job_kinds, run_files=run_files)
        delivered = 0
        for repository in repositories:
            if stop_requested():
                break
            delivered += self._deliver_repository(
                repository, api, work=work, stop_requested=stop_requested
            )
        return delivered

    def drain(self, deadline: float) -> None:
        """At shutdown, commit every repository's pending run files once.

        Ignores the commit interval and spacing, but still leases each
        repository: one whose lease a worker holds, during a long upload, is
        skipped. ``deadline`` is a ``time.monotonic`` value.
        """
        api = self.api_factory()
        work = _DeliveryWork(job_kinds=frozenset(), run_files=True, at_shutdown=True)
        for repository in self.queue.repositories_with_pending_run_files():
            if time.monotonic() >= deadline:
                return
            self._deliver_repository(repository, api, work=work)

    def _deliver_repository(
        self,
        repository: str,
        api: HfApi | None,
        *,
        work: _DeliveryWork,
        stop_requested: Callable[[], bool] = never_stop,
    ) -> int:
        """One commit to ``repository``: a job of ``work``'s kinds, else run files.

        ``stop_requested`` is checked again once the repository is leased, and
        once more after a job is claimed, immediately before its upload
        begins; a job claimed after shutdown began is released unattempted.
        """
        lease = self.queue.claim_repository(
            repository, now=self.clock(), lease_seconds=REPOSITORY_LEASE_SECONDS
        )
        if lease is None:
            return 0
        held = HeldLeases(
            self.queue,
            repository,
            lease,
            renewal=LeaseRenewal(
                clock=self.clock,
                lease_seconds=REPOSITORY_LEASE_SECONDS,
                renewal_seconds=self.lease_renewal_seconds,
            ),
        ).start()
        try:
            return self._deliver_leased(
                repository, api, held, work=work, stop_requested=stop_requested
            )
        finally:
            held.stop()
            self.queue.release_repository(repository, held.repository_lease)

    def _deliver_leased(
        self,
        repository: str,
        api: HfApi | None,
        held: HeldLeases,
        *,
        work: _DeliveryWork,
        stop_requested: Callable[[], bool],
    ) -> int:
        """Make ``_deliver_repository``'s commit while ``held`` holds the lease."""
        if stop_requested():
            return 0
        if api is None:
            self._credential_missing(held, work)
            return 0
        hub = DatasetRepository(repository, api)
        job = self._claim_job(repository, work.job_kinds) if work.job_kinds else None
        if job is not None:
            if stop_requested():
                # Shutdown began while the job was being claimed: give it
                # back untouched instead of starting its upload.
                self.queue.release_job(job)
                return 0
            held.hold_job(job)
            return int(self._deliver_job(hub, held))
        if not self._run_files_to_commit(
            repository, run_files=work.run_files, at_shutdown=work.at_shutdown
        ):
            return 0
        return int(self._deliver_run_files(hub))

    def _run_files_to_commit(
        self,
        repository: str,
        *,
        run_files: bool,
        at_shutdown: bool,
    ) -> bool:
        return run_files and (
            at_shutdown or self.queue.run_files_due(repository, self.clock())
        )

    def _claim_job(self, repository: str, kinds: frozenset[str]) -> ClaimedJob | None:
        """Claim the next due job of ``kinds``, or return ``None``.

        Before the commit spacing has elapsed, only a release change is claimed.
        """
        now = self.clock()
        if not self.queue.commit_spacing_elapsed(repository, now):
            kinds = kinds & UNSPACED_JOB_KINDS
        if not kinds:
            return None
        return self.queue.claim_job(
            repository,
            now=now,
            lease_seconds=REPOSITORY_LEASE_SECONDS,
            kinds=kinds,
        )

    def _finish_job(self, job: ClaimedJob, result: _JobResult) -> None:
        receipt: dict[str, Any] = {
            "handover_id": job.handover_id,
            "status": result.status,
            "error_code": result.error_code,
            "attempts": job.attempts + 1,
            "repository": job.target,
        }
        if job.kind in RELEASE_CHANGE_KINDS:
            receipt.update(
                message=result.message,
                commit=result.revision,
                release=job.request["release"],
                build=job.request["build"],
                current=result.current,
            )
        elif job.kind == STAGED_BUNDLE_DELETION:
            receipt.update(
                folder=queued_folder(job.request),
                revision=result.revision,
                deleted_files=result.deleted_files,
            )
        else:
            receipt.update(
                revision=result.revision,
                prefix=f"{job.request['prefix']}/{job.request['run_id']}",
                copied_files=sorted(job.files),
            )
        self.queue.finish_job(
            job,
            receipt=receipt,
            retry=result.retry,
            now=self.clock(),
            committed=result.committed,
            files=result.kept_files,
            settled_kind=settled_release_kind(job.kind, job.request, result),
        )

    def _deliver_job(self, hub: DatasetRepository, held: HeldLeases) -> bool:
        job = held.job
        if job is None:
            error_message = "The job is claimed before delivery."
            raise AssertionError(error_message)
        current = None
        kept_files = None
        deleted_files = 0
        if job.kind in RELEASE_CHANGE_KINDS:
            outcome = self._release_outcome(hub, job)
            revision, message = outcome.commit, outcome.message
            current = outcome.current
            if (
                outcome.status == "published"
                and outcome.record is not None
                and wants_releases_record(job.request)
            ):
                # Its collector row submits the releases.json at the
                # receipt's commit, which the writer had in hand, with the
                # current build before the change.
                kept_files = {
                    RELEASES_RECORD_PATH: outcome.record,
                    PREVIOUS_CURRENT_FILE: previous_current_file(
                        outcome.previous_current
                    ),
                }
        elif job.kind == STAGED_BUNDLE_DELETION:
            outcome = self._deletion_outcome(hub, job)
            revision, message = outcome.revision, None
            deleted_files = outcome.deleted_files
        else:
            outcome = stage_bundle(hub, job.request, job.files)
            revision, message = outcome.revision, None
        if outcome.retry and outcome.error_code is not None:
            self.warn_once(
                outcome.error_code,
                UPLOAD_FAILED_MESSAGE.format(error_type=outcome.error_code),
            )
        held.stop()
        if held.job is None:
            raise AssertionError
        self._finish_job(
            held.job,
            _JobResult(
                status=outcome.status,
                error_code=outcome.error_code,
                retry=outcome.retry,
                committed=outcome.committed,
                revision=revision,
                message=message,
                current=current,
                kept_files=kept_files,
                deleted_files=deleted_files,
            ),
        )
        return outcome.committed

    @staticmethod
    def _deletion_outcome(hub: DatasetRepository, job: ClaimedJob) -> DeletionOutcome:
        """Delete a queued staged bundle; ``failed`` if its request is unusable.

        A request is unusable when it cannot be read back or names another
        repository than its job's.
        """
        try:
            request = deletion_from_message(job.request)
        except RequestRefusedError as refusal:
            return DeletionOutcome("failed", refusal.code)
        # The deletion is delivered to the row's repository, so a request
        # naming another one is never applied there.
        if request.repository != job.target:
            return DeletionOutcome("failed", "INVALID_REQUEST")
        return delete_staged_bundle(hub, request)

    def _release_outcome(
        self, hub: DatasetRepository, job: ClaimedJob
    ) -> ReleaseOutcome:
        """Apply a queued release change, unless it has waited too long."""
        expired = expired_change(job.created_at, self.clock())
        if expired is not None:
            return expired
        try:
            change = release_change_from_message(job.request)
        except RequestRefusedError as refusal:
            return ReleaseOutcome("refused", refusal.code)
        return apply_release_change(
            hub,
            change,
            published_at=iso_timestamp(self.clock()),
            requested_at=job.created_at,
            newest_local_requests=self._newest_current_changes_landed(job.target),
        )

    def _newest_current_changes_landed(self, repository: str) -> dict[str, float]:
        """Return when each release's newest landed ``current`` change was handed over.

        Only the release changes in this machine's queue for ``repository`` that
        are ``published`` and set ``current`` (see ``sets_current``) count, and
        a publication only when it was not kept from current (see
        ``kept_from_current``), the same rule ``settled_release_kind`` applies.
        """
        newest_requests: dict[str, float] = {}
        landed = [
            item
            for kind in sorted(RELEASE_CHANGE_KINDS)
            for item in self.queue.jobs_with_status(
                repository, kind=kind, status="published"
            )
        ]
        for created_at, request, receipt in landed:
            try:
                change = release_change_from_message(request)
            except RequestRefusedError:
                continue
            if sets_current(change) and not kept_from_current(
                request, receipt.get("current")
            ):
                newest_requests[change.release] = max(
                    newest_requests.get(change.release, created_at), created_at
                )
        return newest_requests

    def _credential_missing(self, held: HeldLeases, work: _DeliveryWork) -> None:
        repository = held.repository
        self.warn_once(CREDENTIAL_MISSING, CREDENTIAL_MISSING_MESSAGE)
        job = self._claim_job(repository, work.job_kinds) if work.job_kinds else None
        if job is not None:
            held.hold_job(job)
            held.stop()
            if held.job is None:
                raise AssertionError
            expired = (
                expired_change(job.created_at, self.clock())
                if job.kind in RELEASE_CHANGE_KINDS
                else None
            )
            if expired is not None:
                # Final even without a credential: a later login must not
                # apply a change requested long before.
                self._finish_job(
                    held.job,
                    _JobResult(
                        status=expired.status,
                        error_code=expired.error_code,
                        retry=False,
                        message=expired.message,
                    ),
                )
                return
            self._finish_job(
                held.job,
                _JobResult(status="pending", error_code=CREDENTIAL_MISSING, retry=True),
            )
            return
        if not self._run_files_to_commit(
            repository, run_files=work.run_files, at_shutdown=work.at_shutdown
        ):
            return
        entries = self.queue.pending_run_files(repository)
        index_entries = self.queue.pending_run_index_entries(repository)
        if entries or index_entries:
            self.queue.record_run_files_failed(
                repository,
                entries,
                index_entries,
                error_code=CREDENTIAL_MISSING,
                now=self.clock(),
            )

    def _deliver_run_files(self, hub: DatasetRepository) -> bool:
        entries = self.queue.pending_run_files(hub.repo_id)
        index_entries = self.queue.pending_run_index_entries(hub.repo_id)
        if not entries and not index_entries:
            return False
        try:
            revision = commit_run_files(
                hub,
                entries,
                index_entries,
                updated_at=iso_timestamp(self.clock()),
            )
        # Nothing here raises into the build: a failed commit keeps the run
        # files queued for a later cycle.
        except Exception as error:  # noqa: BLE001
            # Only the type name: Hub errors can carry URLs and identifiers.
            self.warn_once(
                UPLOAD_FAILED,
                UPLOAD_FAILED_MESSAGE.format(error_type=type(error).__name__),
            )
            self.queue.record_run_files_failed(
                hub.repo_id,
                entries,
                index_entries,
                error_code=UPLOAD_FAILED,
                now=self.clock(),
            )
            return False
        self.queue.record_run_files_committed(
            hub.repo_id, entries, index_entries, revision=revision, now=self.clock()
        )
        return True
