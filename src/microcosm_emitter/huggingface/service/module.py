"""The Hugging Face hand-over module of the local emitter host.

Requests are queries: the module checks and durably records a hand-over, then
answers with its receipt. Commits happen on worker threads:

- staging run-file commits, and the commit at shutdown, on the host's worker
  thread (``tick`` and ``close``);
- dataset bundle uploads (and deletions of staged bundles, on the same
  worker) and release changes, which can take minutes, each on the module's
  own ``DeliveryWorker``, so they never delay those (see ``workers``).
"""

from __future__ import annotations

import getpass
import os
import time
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from microcosm_emitter.core.auth import CollectorSession, huggingface_token
from microcosm_emitter.core.collector_origin import (
    DEVELOPMENT_COLLECTOR_URL_SETTING,
    configured_collector_origin,
)
from microcosm_emitter.host.constants import TICK_SECONDS
from microcosm_emitter.huggingface.service.deletions import (
    BUNDLE_HAND_OVER_PENDING,
    deletion_receipt,
)
from microcosm_emitter.huggingface.service.delivery import (
    CREDENTIAL_MISSING,
    DATASET_BUNDLE,
    RELEASE_CHANGE_KINDS,
    HuggingFaceDelivery,
    release_change_kind,
)
from microcosm_emitter.huggingface.service.hub import (
    DatasetRepository,
    hugging_face_api,
)
from microcosm_emitter.huggingface.service.queue import HandoverQueue, sha256_bytes
from microcosm_emitter.huggingface.service.releases import (
    ReleaseCaller,
    ReleaseChangePolicy,
    allow_every_change,
)
from microcosm_emitter.huggingface.service.requests import (
    RequestRefusedError,
    copy_publication_files,
    parse_delete_staged_bundle,
    parse_release_change,
    parse_stage_dataset_bundle,
    parse_stage_run_files,
    require_supported_version,
    run_reference,
)
from microcosm_emitter.huggingface.service.workers import DeliveryWorker
from microcosm_emitter.submissions.client import (
    SUBMIT_SCOPE,
    CollectorSubmissionClient,
)
from microcosm_emitter.submissions.delivery import (
    COLLECTOR_SUBMISSION,
    COLLECTOR_SUBMISSIONS_ENABLED_BY_DEFAULT,
    DESTINATION_COLLECTOR,
    CollectorSubmissionDelivery,
    settings_refused_receipt,
)
from microcosm_emitter.submissions.planning import (
    submitted_file_names,
    wants_collector_submission,
    wants_releases_record,
)
from microcosm_emitter_interface.bundles import STAGED_BUNDLE_DELETION
from microcosm_emitter_interface.identifiers import repository_identifier
from microcosm_emitter_interface.publication import RELEASE_CHANGE, PublishRelease

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from microcosm_emitter.host.contracts import JsonObject, ModuleContext
    from microcosm_emitter_interface.bundles import DeleteStagedBundle

#: A read-back of a run with no file this emitter committed: nothing to compare.
NO_COMMITTED_FILES = "NO_COMMITTED_FILES"
#: At shutdown, how long the module waits for a collector submission in
#: progress, after both Hugging Face shutdown commits and never past the
#: shutdown deadline. A submission still running then is abandoned; its row
#: is retried later.
COLLECTOR_SHUTDOWN_WAIT_SECONDS = 2.0
WORKER_ERROR_MESSAGE = (
    "Microcosm Hugging Face delivery hit a local queue error; handed-over files "
    "stay queued for a later attempt."
)
COLLECTOR_WORKER_ERROR_MESSAGE = (
    "Microcosm collector submission hit a local queue error; handed-over files "
    "stay queued for a later attempt."
)
COLLECTOR_QUEUE_ERROR_MESSAGE = (
    "A hand-over could not be queued for the collector ({error_type}); its "
    "Hugging Face upload is queued as usual."
)
COLLECTOR_SETTING_MESSAGE = (
    "Microcosm collector submissions are off: the collector settings are "
    "unusable ({error_type}). Hugging Face uploads continue, and hand-overs for "
    "the collector are skipped with COLLECTOR_SETTINGS_REFUSED."
)


def _refused_run_files_receipt(message: Mapping[str, Any], code: str) -> dict[str, Any]:
    repository = message.get("repository")
    run_id = message.get("run_id")
    return {
        "status": "refused",
        "repository": repository if isinstance(repository, str) else "",
        "run_id": run_id if isinstance(run_id, str) else "",
        "pending_files": 0,
        "files_attempted": 0,
        "files_committed": 0,
        "commit_attempts": 0,
        "commits": 0,
        "last_error_code": None,
        "last_commit": None,
        "refusal_code": code,
    }


def _user_name() -> str:
    """Return the name of the account the emitter runs as, or its numeric user ID.

    ``getpass.getuser()`` raises when no user name variable is set and the
    user ID has no password-database entry, as in a container run with an
    arbitrary user ID (Python 3.13 and later).
    """
    try:
        return getpass.getuser()
    # Any failure of getuser gives the numeric user ID instead, so naming the
    # caller never fails a release change.
    except Exception:  # noqa: BLE001
        return str(os.getuid())


class HuggingFaceModule:
    """Queue hand-overs on request; commit them on worker threads.

    ``background_workers`` false runs every delivery on the host's ``tick``
    instead of starting the module's own workers; tests that drive the
    module by hand use it.

    With ``collector_submissions`` true in the configuration
    (``HuggingFaceSettings.collector_submissions``), bundles, release
    publications, promotions and withdrawals that describe their build are
    also submitted to the collector after their Hugging Face commit, at the
    origin
    ``configured_collector_origin`` chooses for every module:
    ``collector_origin`` selects one of the trusted collector origins, and
    ``development_collector_url`` points at a loopback collector. Collector
    submissions are off by default. When they are switched on but those
    settings or the given-token variables are refused, they stay off, and a
    hand-over that describes its build gets a ``skipped`` receipt with
    ``COLLECTOR_SETTINGS_REFUSED``.
    """

    # The keyword-only parameters are the module's replaceable dependencies and
    # worker settings, which the tests set by name, one or two at a time.
    def __init__(  # noqa: PLR0913
        self,
        configuration: JsonObject,
        context: ModuleContext,
        *,
        api_factory: Callable[[], Any | None] = hugging_face_api,
        clock: Callable[[], float] = time.time,
        release_change_policy: ReleaseChangePolicy = allow_every_change,
        background_workers: bool = True,
        worker_interval_seconds: float = TICK_SECONDS,
        collector_credential: Callable[[], str | None] = huggingface_token,
    ) -> None:
        """Hold the configuration and dependencies; ``initialize`` opens the queue."""
        self.configuration, self.context = configuration, context
        self.api_factory, self.clock = api_factory, clock
        self.release_change_policy = release_change_policy
        self.background_workers = background_workers
        self.worker_interval_seconds = worker_interval_seconds
        self.collector_credential = collector_credential
        self.queue: HandoverQueue | None = None
        self.delivery: HuggingFaceDelivery | None = None
        self.collector_delivery: CollectorSubmissionDelivery | None = None
        #: Collector submissions were switched on, but their settings refused.
        self.collector_settings_refused = False
        self.workers: dict[str, DeliveryWorker] = {}
        self._closed = False

    def initialize(self) -> None:
        """Open the hand-over queue, set up delivery and start any background workers.

        Collector submissions are set up only when ``collector_submissions`` is
        true. An unusable collector setting prints a warning and leaves them
        off, and ``collector_settings_refused`` records it.
        """
        # The hand-over database, never the shared spool database (see
        # ``HandoverQueue``); ``HuggingFaceSettings`` names it.
        self.queue = HandoverQueue(Path(self.configuration["handover_database_path"]))
        self.delivery = HuggingFaceDelivery(
            self.queue,
            api_factory=self.api_factory,
            clock=self.clock,
        )
        enabled = self.configuration.get(
            "collector_submissions", COLLECTOR_SUBMISSIONS_ENABLED_BY_DEFAULT
        )
        if enabled is True:
            try:
                self.collector_delivery = self._collector_delivery(self.queue)
            except ValueError as error:
                # A collector setting never stops the Hugging Face module.
                self.collector_settings_refused = True
                self.delivery.warn_once(
                    "collector settings",
                    COLLECTOR_SETTING_MESSAGE.format(error_type=type(error).__name__),
                )
        if self.background_workers:
            self.workers = self._delivery_workers(self.delivery)
            for worker in self.workers.values():
                worker.start()

    def _delivery_workers(
        self, delivery: HuggingFaceDelivery
    ) -> dict[str, DeliveryWorker]:
        """One worker per kind of upload that can take minutes.

        Deletions of staged bundles go on the bundle worker. Collector
        submissions get their own: a slow or stalled submission never delays
        a Hugging Face commit, the commit at shutdown or a read-back.
        """
        workers = {
            DATASET_BUNDLE: DeliveryWorker(
                "dataset-bundles",
                lambda stop_requested: delivery.job_cycle(
                    frozenset({DATASET_BUNDLE, STAGED_BUNDLE_DELETION}),
                    stop_requested=stop_requested,
                ),
                interval_seconds=self.worker_interval_seconds,
                on_error=self._worker_error,
            ),
            # A publication uploads release files too; it never waits for a
            # bundle upload to another repository, nor holds one up.
            RELEASE_CHANGE: DeliveryWorker(
                "release-changes",
                lambda stop_requested: delivery.job_cycle(
                    RELEASE_CHANGE_KINDS, stop_requested=stop_requested
                ),
                interval_seconds=self.worker_interval_seconds,
                on_error=self._worker_error,
            ),
        }
        if self.collector_delivery is not None:
            workers[COLLECTOR_SUBMISSION] = DeliveryWorker(
                "collector-submissions",
                lambda stop_requested: self.collector_delivery.run_cycle(
                    stop_requested=stop_requested
                ),
                interval_seconds=self.worker_interval_seconds,
                on_error=self._collector_error,
            )
        return workers

    def _worker_error(self) -> None:
        if self.delivery is not None:
            self.delivery.warn_once("worker", WORKER_ERROR_MESSAGE)

    def _collector_error(self) -> None:
        if self.delivery is not None:
            self.delivery.warn_once("collector", COLLECTOR_WORKER_ERROR_MESSAGE)

    def _collector_delivery(self, queue: HandoverQueue) -> CollectorSubmissionDelivery:
        # The same origin the telemetry module resolves; an
        # untrusted origin raises ValueError, which turns submissions off.
        origin = configured_collector_origin(self.configuration)
        development_url = self.configuration.get(DEVELOPMENT_COLLECTOR_URL_SETTING)
        session = CollectorSession(
            origin, credential=self.collector_credential, scope=SUBMIT_SCOPE
        )
        client = CollectorSubmissionClient(
            origin,
            credential=session.credential,
            invalidate_credential=session.invalidate,
            allow_loopback_uploads=bool(development_url),
            clock=self.clock,
        )
        return CollectorSubmissionDelivery(queue, client, clock=self.clock)

    # The ServiceModule protocol fixes this signature; the host calls it with
    # each message, which this module refuses without reading.
    def handle_message(self, message: JsonObject) -> None:  # noqa: ARG002
        """Raise ``ValueError``: Hugging Face hand-overs are queries with receipts."""
        error_message = "Hugging Face hand-overs are queries with receipts."
        raise ValueError(error_message)

    def query(self, message: JsonObject) -> dict[str, Any]:
        """Answer one hand-over command with its receipt, read-back or access check.

        The ``command`` field selects the request; an unsupported command raises
        ``ValueError``.
        """
        if self.queue is None:
            error_message = "The host initializes modules first."
            raise AssertionError(error_message)
        command = message.get("command")
        handler = self._query_handlers().get(command)
        if handler is None:
            error_message = "unsupported Hugging Face hand-over command"
            raise ValueError(error_message)
        answer_key, compute_answer = handler
        return {answer_key: compute_answer(message)}

    def _query_handlers(
        self,
    ) -> dict[str, tuple[str, Callable[[JsonObject], Any]]]:
        """Map each command to its answer's key and the method that computes it."""
        release_change = ("receipt", self._release_change)
        return {
            "stage_run_files": ("receipt", self._stage_run_files),
            "run_files_receipt": ("receipt", self._run_files_receipt),
            "read_back_run_files": ("read_back", self._read_back_run_files),
            "stage_dataset_bundle": ("receipt", self._stage_dataset_bundle),
            "delete_staged_bundle": ("receipt", self._delete_staged_bundle),
            "handover_receipt": ("receipt", self._handover_receipt),
            "collector_submission_receipt": (
                "receipt",
                self._collector_submission_receipt,
            ),
            "check_write_access": ("access", self._check_write_access),
            "publish_release": release_change,
            "promote_build": release_change,
            "withdraw_build": release_change,
        }

    def _run_files_receipt(self, message: JsonObject) -> dict[str, Any]:
        """Return the receipt of a run's staging files, or why it was refused."""
        if self.queue is None:
            raise AssertionError
        try:
            repository, run_id = run_reference(message)
        except RequestRefusedError as refusal:
            return _refused_run_files_receipt(message, refusal.code)
        return {"status": "recorded", **self.queue.run_receipt(repository, run_id)}

    def _stage_dataset_bundle(self, message: JsonObject) -> dict[str, Any]:
        if self.queue is None:
            raise AssertionError
        try:
            hand_over = parse_stage_dataset_bundle(message)
        except RequestRefusedError as refusal:
            repository = message.get("repository")
            return {
                "handover_id": "",
                "status": "refused",
                "error_code": refusal.code,
                "revision": None,
                "attempts": 0,
                "repository": repository if isinstance(repository, str) else "",
                "prefix": "",
                "copied_files": [],
            }
        receipt = self.queue.enqueue_job(
            handover_id=hand_over.handover_id,
            kind=DATASET_BUNDLE,
            target=hand_over.repository,
            request=hand_over.request,
            receipt={
                "handover_id": hand_over.handover_id,
                "status": "pending",
                "error_code": None,
                "revision": None,
                "attempts": 0,
                "repository": hand_over.repository,
                "prefix": hand_over.remote_prefix,
                "copied_files": sorted(hand_over.copied),
            },
            now=self.clock(),
            files=hand_over.copied,
        )
        if self.collector_delivery is not None and wants_collector_submission(
            hand_over.request
        ):
            self._queue_for_collector(
                hand_over.handover_id,
                hand_over.request,
                lambda: hand_over.copied,
            )
        return receipt

    def _delete_staged_bundle(self, message: JsonObject) -> dict[str, Any]:
        """Queue the deletion of a staged bundle's folder, or refuse it.

        A new deletion is refused while a bundle hand-over for the same
        folder is pending on this machine; a deletion already queued returns
        its receipt. Nothing goes to the collector.
        """
        if self.queue is None:
            raise AssertionError
        try:
            hand_over = parse_delete_staged_bundle(message)
        except RequestRefusedError as refusal:
            repository = message.get("repository")
            return deletion_receipt(
                "refused",
                error_code=refusal.code,
                repository=repository if isinstance(repository, str) else "",
            )
        deletion = hand_over.deletion
        receipt = deletion_receipt(
            "pending",
            handover_id=hand_over.handover_id,
            repository=deletion.repository,
            folder=deletion.folder,
        )
        if self.queue.job_receipt(
            hand_over.handover_id
        ) is None and self._bundle_hand_over_pending(deletion):
            return {
                **receipt,
                "status": "refused",
                "error_code": BUNDLE_HAND_OVER_PENDING,
            }
        return self.queue.enqueue_job(
            handover_id=hand_over.handover_id,
            kind=STAGED_BUNDLE_DELETION,
            target=deletion.repository,
            request=hand_over.request,
            receipt=receipt,
            now=self.clock(),
        )

    def _bundle_hand_over_pending(self, deletion: DeleteStagedBundle) -> bool:
        """Whether a bundle for the deletion's folder is still pending here."""
        if self.queue is None:
            raise AssertionError
        return any(
            request.get("prefix") == deletion.prefix
            and request.get("run_id") == deletion.run_id
            for _, request in self.queue.requests_with_status(
                deletion.repository, kind=DATASET_BUNDLE, status="pending"
            )
        )

    def _queue_for_collector(
        self,
        handover_id: str,
        request: Mapping[str, Any],
        copies: Callable[[], Mapping[str, bytes]],
    ) -> None:
        """Queue a hand-over's collector row, with the file copies it submits.

        Called once a bundle's or publication's Hugging Face row is queued,
        and before a promotion's or withdrawal's, or a publication's that may
        change its release's current build (see ``_release_change``).
        ``copies`` returns the bytes copied at hand-over. It is called only
        when the hand-over has no collector row yet, since a repeated
        hand-over keeps the row's copies, and inside the error handling, so a
        failure to copy is handled like a failure to queue.
        """
        if (
            self.collector_delivery is None
            or self.delivery is None
            or self.queue is None
        ):
            raise AssertionError
        try:
            queued = self.queue.job_receipt(handover_id, DESTINATION_COLLECTOR)
            files = copies() if queued is None else {}
            self.collector_delivery.enqueue_for_handover(handover_id, request, files)
        # The Hugging Face row is queued, or (for a promotion, a withdrawal or
        # a publication that asks to make its build current) is queued next:
        # any failure to queue the collector row only warns, and the request
        # is answered with its Hugging Face receipt.
        except Exception as error:  # noqa: BLE001
            self.delivery.warn_once(
                "collector queue",
                COLLECTOR_QUEUE_ERROR_MESSAGE.format(error_type=type(error).__name__),
            )

    def _caller(self) -> ReleaseCaller:
        return ReleaseCaller(user=_user_name(), parent_pid=self.context.parent_pid)

    def _release_change(self, message: JsonObject) -> dict[str, Any]:
        if self.queue is None:
            raise AssertionError

        def refused(
            code: str, handover_id: str = "", reason: str | None = None
        ) -> dict[str, Any]:
            return {
                "handover_id": handover_id,
                "status": "refused",
                "error_code": code,
                "message": reason,
                "commit": None,
                "repository": str(message.get("repository") or ""),
                "release": str(message.get("release") or ""),
                "build": str(message.get("build") or ""),
                "attempts": 0,
                "current": None,
            }

        try:
            hand_over = parse_release_change(message)
        except RequestRefusedError as refusal:
            return refused(refusal.code)
        # Who may change a release is decided here, when the change is handed
        # over by its caller; a refused change is never queued.
        reason = self.release_change_policy(hand_over.change, self._caller())
        if reason is not None:
            return refused("NOT_AUTHORIZED", hand_over.handover_id, str(reason))
        change = hand_over.change
        for_collector = self.collector_delivery is not None and (
            wants_collector_submission(hand_over.request)
        )
        # A publication's files are not copied for Hugging Face; only the ones
        # the collector takes, after the release lands. A promotion or
        # withdrawal copies nothing.
        copies: Callable[[], Mapping[str, bytes]] = (
            partial(
                copy_publication_files,
                change,
                submitted_file_names(hand_over.request),
            )
            if isinstance(change, PublishRelease)
            else dict
        )
        collector_first = for_collector and wants_releases_record(hand_over.request)
        if collector_first:
            # Queued first, so that the Hugging Face row, however soon it
            # lands, finds it and keeps the releases.json it wrote for it.
            self._queue_for_collector(hand_over.handover_id, hand_over.request, copies)
        receipt = self.queue.enqueue_job(
            handover_id=hand_over.handover_id,
            kind=release_change_kind(hand_over.request),
            target=hand_over.repository,
            request=hand_over.request,
            receipt={
                "handover_id": hand_over.handover_id,
                "status": "pending",
                "error_code": None,
                "message": None,
                "commit": None,
                "repository": hand_over.repository,
                "release": hand_over.change.release,
                "build": hand_over.change.build,
                "attempts": 0,
                "current": None,
            },
            now=self.clock(),
            equivalent_kinds=RELEASE_CHANGE_KINDS,
        )
        if for_collector and not collector_first:
            self._queue_for_collector(hand_over.handover_id, hand_over.request, copies)
        return receipt

    def _handover_receipt(self, message: JsonObject) -> dict[str, Any] | None:
        if self.queue is None:
            raise AssertionError
        require_supported_version(message)
        handover_id = message.get("handover_id")
        if not isinstance(handover_id, str) or not handover_id:
            error_message = "handover_id must be a nonempty string"
            raise ValueError(error_message)
        return self.queue.job_receipt(handover_id)

    def _collector_submission_receipt(
        self, message: JsonObject
    ) -> dict[str, Any] | None:
        require_supported_version(message)
        handover_id = message.get("handover_id")
        if not isinstance(handover_id, str) or not handover_id:
            error_message = "handover_id must be a nonempty string"
            raise ValueError(error_message)
        if self.collector_delivery is not None:
            return self.collector_delivery.receipt(handover_id)
        if not self.collector_settings_refused:
            return None
        if self.queue is None:
            raise AssertionError
        # Another emitter sharing the hand-over database may have queued the
        # collector row: its receipt is the answer.
        queued = self.queue.job_receipt(handover_id, DESTINATION_COLLECTOR)
        if queued is not None:
            return queued
        # Nothing was queued for the collector: a hand-over that would have
        # been submitted says why, instead of looking like submissions are off.
        request = self.queue.job_request(handover_id)
        if request is None or not wants_collector_submission(request):
            return None
        return settings_refused_receipt(handover_id)

    def _check_write_access(self, message: JsonObject) -> dict[str, Any]:
        """Microcosm's staged-dataset preflight: credential, reach and scope."""
        require_supported_version(message)
        repository = repository_identifier(message.get("repository"))
        access: dict[str, Any] = {
            "status": "checked",
            "credential": "missing",
            "reachable": None,
            "can_write": None,
            "error_type": None,
        }
        api = self.api_factory()
        if api is None:
            return access
        hub = DatasetRepository(repository, api)
        access["credential"] = "present"
        try:
            hub.head_revision()
        # Any failure to reach the Hub is reported as unreachable, with only
        # the exception's type name.
        except Exception as error:  # noqa: BLE001
            # Only the type name: the Hub's message can carry request details.
            return {**access, "reachable": False, "error_type": type(error).__name__}
        try:
            can_write = hub.credential_can_write()
        # Any failure leaves the token's write scope unknown (None); then only
        # the upload itself proves it.
        except Exception:  # noqa: BLE001
            can_write = None
        return {**access, "reachable": True, "can_write": can_write}

    def _stage_run_files(self, message: JsonObject) -> dict[str, Any]:
        if self.queue is None:
            raise AssertionError
        try:
            hand_over = parse_stage_run_files(message)
        except RequestRefusedError as refusal:
            return _refused_run_files_receipt(message, refusal.code)
        self.queue.stage_run_files(
            repository=hand_over.repository,
            run_id=hand_over.run_id,
            files=hand_over.files,
            run_index_entry=hand_over.run_index_entry,
            flush=hand_over.flush,
            interval=hand_over.interval,
            now=self.clock(),
        )
        return {
            "status": "recorded",
            **self.queue.run_receipt(hand_over.repository, hand_over.run_id),
        }

    def _read_back_run_files(self, message: JsonObject) -> dict[str, Any]:
        if self.queue is None:
            raise AssertionError
        result: dict[str, Any] = {
            "status": "refused",
            "files": 0,
            "mismatched_paths": [],
            "error_code": None,
        }
        try:
            repository, run_id = run_reference(message)
        except RequestRefusedError as refusal:
            return {**result, "error_code": refusal.code}
        if self.queue.run_receipt(repository, run_id)["pending_files"]:
            return {**result, "status": "pending"}
        committed = self.queue.committed_run_files(repository, run_id)
        if not committed:
            # A refused hand-over, or a run this database never held: passing
            # would claim a delivery that this emitter cannot show.
            return {**result, "status": "failed", "error_code": NO_COMMITTED_FILES}
        api = self.api_factory()
        if api is None:
            return {**result, "status": "failed", "error_code": CREDENTIAL_MISSING}
        hub = DatasetRepository(repository, api)
        mismatched = []
        try:
            for path_in_repo, digest in sorted(committed.items()):
                if sha256_bytes(hub.download(path_in_repo)) != digest:
                    mismatched.append(path_in_repo)
        # Any failure reading the Hub's copies fails the read-back with
        # REPOSITORY_UNAVAILABLE.
        except Exception:  # noqa: BLE001
            return {
                **result,
                "status": "failed",
                "files": len(committed),
                "error_code": "REPOSITORY_UNAVAILABLE",
            }
        return {
            "status": "failed" if mismatched else "passed",
            "files": len(committed),
            "mismatched_paths": mismatched,
            "error_code": None,
        }

    # The ServiceModule protocol fixes this signature; the host passes the
    # current time, which this module does not need.
    def tick(self, now: float) -> None:  # noqa: ARG002
        """Run one delivery cycle on the host's thread; an error prints a warning.

        With background workers it commits run files only; without them it runs
        every delivery, collector submissions included. An exception prints a
        one-time warning (``warn_once``) instead of stopping the module. ``now``
        is not used.
        """
        if self.delivery is None:
            error_message = "The host initializes modules first."
            raise AssertionError(error_message)
        try:
            if self.workers:
                # Uploads that can take minutes run on the module's workers.
                self.delivery.run_file_cycle()
            else:
                self.delivery.run_cycle()
        # The host stops a module whose tick raises; a local queue error
        # leaves the work queued and must not end every later delivery.
        except Exception:  # noqa: BLE001
            self._worker_error()
        if self.collector_delivery is not None and not self.workers:
            try:
                self.collector_delivery.run_cycle()
            # The host stops a module whose tick raises; a failed collector
            # cycle leaves the work queued and must not end every later one.
            except Exception:  # noqa: BLE001
                self._collector_error()

    def parent_exited(self) -> None:
        """Queued hand-overs stay eligible for the next emitter host."""

    def close(self, deadline: float) -> None:
        """Commit pending run files once more, then stop by ``deadline``.

        The commit at shutdown runs first, on the calling thread, for every
        repository a worker is not uploading to at that moment. Once stopped,
        a worker starts no new upload or submission. A Hugging Face upload in
        progress has until ``deadline`` to finish, and that repository's run
        files are committed after it if time remains. Only then does the
        module wait for a collector submission in progress, for at most
        ``COLLECTOR_SHUTDOWN_WAIT_SECONDS`` and never past ``deadline``, so
        collector work never uses up the time the Hugging Face commits need.
        An upload or submission still running at the end is abandoned when
        the process exits; its lease expires and the next emitter retries it.
        """
        if self._closed:
            return
        self._closed = True
        for worker in self.workers.values():
            worker.stop()
        hugging_face_workers = [
            worker
            for kind, worker in self.workers.items()
            if kind != COLLECTOR_SUBMISSION
        ]
        collector_worker = self.workers.get(COLLECTOR_SUBMISSION)
        try:
            self._drain(deadline)
            hugging_face_stopped = all(
                worker.wait(deadline) for worker in hugging_face_workers
            )
            if hugging_face_workers and hugging_face_stopped:
                self._drain(deadline)
            collector_stopped = collector_worker is None or collector_worker.wait(
                min(deadline, time.monotonic() + COLLECTOR_SHUTDOWN_WAIT_SECONDS)
            )
            workers_stopped = hugging_face_stopped and collector_stopped
        # A failure at shutdown warns and leaves the work queued for the next
        # emitter.
        except Exception:  # noqa: BLE001
            self._worker_error()
            workers_stopped = False
        finally:
            # A worker still uploading needs its HTTP client, and the queue to
            # record its result; both go with the process.
            if not self.workers or workers_stopped:
                if self.collector_delivery is not None:
                    self.collector_delivery.client.close()
                if self.queue is not None:
                    self.queue.close()

    def _drain(self, deadline: float) -> None:
        if self.delivery is not None and time.monotonic() < deadline:
            self.delivery.drain(deadline)
