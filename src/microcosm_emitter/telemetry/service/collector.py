"""Best-effort telemetry delivery.

Shared authentication lives outside this component.
"""

from __future__ import annotations

import contextlib
import sys
import time
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

from microcosm_emitter.core.auth import (
    NETWORK_FAILURES,
    CollectorSession,
    SessionResult,
    UnreadableLoginError,
    _http_post,
    huggingface_token,
)
from microcosm_emitter.core.collector_origin import resolve_collector_origin
from microcosm_emitter.core.constants import (
    GIVEN_TOKEN_UNUSABLE_MESSAGE,
    INITIAL_RETRY_SECONDS,
    LOCAL_ONLY_MISSING_CREDENTIAL,
    LOCAL_ONLY_REJECTED_COLLECTOR_AUTHORIZATION,
    LOCAL_ONLY_REJECTED_CREDENTIAL,
    LOCAL_ONLY_REJECTED_REGISTRATION,
    MAX_RETRY_SECONDS,
    NO_CREDENTIAL_MESSAGE,
    PENDING_GIVEN_TOKEN_EXPIRED,
    PENDING_GIVEN_TOKEN_REJECTED,
    PENDING_HUGGINGFACE_LOGIN_UNREADABLE,
    REJECTED_CREDENTIAL_MESSAGE,
    RUN_EVENTS_PATH_TEMPLATE,
    RUN_REGISTRATION_PATH,
    UNREADABLE_LOGIN_WAITING_MESSAGE,
    UNSENDABLE_CREDENTIAL_MESSAGE,
)
from microcosm_emitter.core.http_status import is_permanent_client_error
from microcosm_emitter.telemetry.constants import (
    LEASE_SWEEP_INTERVAL_SECONDS,
    LOCAL_ONLY_REJECTED_EVENTS,
    ORPHAN_IDLE_SECONDS,
    OWN_LEASE_TIMEOUT_SECONDS,
    REJECTED_EVENTS_MESSAGE,
)
from microcosm_emitter.telemetry.service.leases import (
    OwnLeaseUnavailableError,
    ProducerLeases,
)
from microcosm_emitter.telemetry.service.spool import EventSpool

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

# Each print in this module that suppresses Ruff's T201 writes one of its
# messages to standard error on purpose; none is leftover debugging output.

#: Session answers for a given token that can no longer be used, and the
#: reason each pending run records.
_UNUSABLE_GIVEN_TOKEN_REASONS: dict[SessionResult, str] = {
    "token_expired": PENDING_GIVEN_TOKEN_EXPIRED,
    "token_rejected": PENDING_GIVEN_TOKEN_REJECTED,
}


type Run = tuple[str, str]


def _run(registration: Mapping[str, Any]) -> Run:
    """Keep both identifiers intact, including any colons."""
    return str(registration["run_id"]), str(registration["producer_id"])


class CollectorDelivery:
    """Authenticate queued runs and deliver idempotent event batches."""

    def __init__(
        self,
        spool: EventSpool | Path | str,
        registration: Mapping[str, Any],
        *,
        development_collector_url: str | None = None,
        collector_origin: str | None = None,
        session: CollectorSession | None = None,
    ) -> None:
        """Take the producer's lease before opening or writing to the queue.

        A caller supplying an already open spool remains responsible for it.
        A path lets the service take the lease even before startup pruning.

        Without ``session``, a ``CollectorSession`` for that origin is created.
        Raises ``ValueError`` when the origin settings are refused.
        """
        self.collector_url = resolve_collector_origin(
            development_collector_url=development_collector_url,
            collector_origin=collector_origin,
        )
        self.session = session or CollectorSession(
            self.collector_url,
            post=_http_post,
            credential=huggingface_token,
        )
        self._registration = dict(registration)
        self._own_run = _run(registration)
        self._registered: set[Run] = set()
        self._passed_over: dict[Run, str | None] = {}
        self._credential: str | None = None
        self._next_lease_sweep_at = 0.0
        self._warned_no_token = False
        self._warned_unreadable_login = False
        #: Set once the given collector token can no longer be used.
        self._given_token_unusable = False
        self._login_unreadable = False
        self._waiting_for_login: set[Run] = set()
        self._recorded_waiting: set[Run] = set()
        self._warned_denied: set[Run] = set()
        self._next_attempt_at = 0.0
        self._retry_seconds = INITIAL_RETRY_SECONDS
        path = spool.path if isinstance(spool, EventSpool) else spool
        self._leases = ProducerLeases.beside(path)
        with contextlib.ExitStack() as stack:
            lease = self._leases.hold(
                *self._own_run, timeout_seconds=OWN_LEASE_TIMEOUT_SECONDS
            )
            if lease is None and self._leases.supported:
                # A failed attempt may itself leave a free file. Serving now
                # would let another process adopt our live run.
                raise OwnLeaseUnavailableError
            if lease is not None:
                stack.enter_context(lease)
            self.spool = (
                spool
                if isinstance(spool, EventSpool)
                else stack.enter_context(contextlib.closing(EventSpool(path)))
            )
            self._resources = stack.pop_all()

    def close(self) -> None:
        """Close any queue opened here and leave the producer's lease free."""
        self._resources.close()

    @property
    def waiting_for_credential(self) -> bool:
        """Whether this emitter cannot deliver anything, so shutdown stops delivering.

        That is so when the given collector token can no longer be used, or when
        the saved Hugging Face login could not be read at the last attempt.
        """
        return self._given_token_unusable or self._login_unreadable

    def flush_once(self, *, own_only: bool = False) -> bool:
        """Attempt one pass, restricting shutdown to the current producer."""
        now = time.monotonic()
        if now < self._next_attempt_at:
            return False
        if own_only:
            return self._deliver(self._registration)
        pending = self.spool.pending_runs()
        runs = {_run(registration) for registration in pending}
        self._refresh_passed_over(runs)
        if now >= self._next_lease_sweep_at:
            self._next_lease_sweep_at = now + LEASE_SWEEP_INTERVAL_SECONDS
            with contextlib.suppress(OSError):
                self._leases.sweep(runs | {self._own_run})

        made_progress = False
        for registration in pending:
            claim = self._claim(_run(registration))
            if claim is None:
                continue
            with claim:
                if self._deliver(registration):
                    made_progress = True
        return made_progress

    def _refresh_passed_over(self, runs: set[Run]) -> None:
        """Skip even the claim while a previous denial still applies."""
        if not self._passed_over:
            return
        try:
            login = self.session.login_fingerprint()
        except UnreadableLoginError:
            # Let the normal delivery path record the wait under each lease.
            self._passed_over.clear()
            return
        self._passed_over = {
            run: refused
            for run, refused in self._passed_over.items()
            if run in runs and refused == login
        }

    def _claim(self, run: Run) -> contextlib.AbstractContextManager[object] | None:
        """Only an exited producer's lease can be taken by another service."""
        if run == self._own_run:
            return contextlib.nullcontext()
        if run in self._passed_over:
            return None
        if not self._leases.supported:
            return contextlib.nullcontext() if self._idle(run) else None
        # Failure to check a lease is no evidence of an exit.
        with contextlib.suppress(OSError):
            try:
                return self._leases.try_acquire(*run, create=False)
            except FileNotFoundError:
                # A producer that predates leases may still be writing.
                if self._idle(run):
                    return self._leases.try_acquire(*run, create=True)
        return None

    def _idle(self, run: Run) -> bool:
        updated = self.spool.last_updated(*run)
        return updated is not None and datetime.now(UTC) - updated >= timedelta(
            seconds=ORPHAN_IDLE_SECONDS
        )

    def _deliver(self, registration: Mapping[str, Any]) -> bool:
        run = _run(registration)
        # The producer may have finished delivery or gone local-only after
        # we read the list. Check again under its lease, before registering.
        if not self.spool.run_has_deliverable(*run):
            return False
        token = self._collector_token(registration)
        if token is None:
            return False
        if run not in self._registered and not self._register(registration, token):
            return False
        return self._deliver_events(registration, run[0], token)

    def _deliver_events(
        self, registration: Mapping[str, Any], run_id: str, token: str
    ) -> bool:
        """Send the run's next batch of events; return whether it was accepted."""
        events = self.spool.batch(run_id, str(registration["producer_id"]))
        if not events:
            return False
        try:
            status, _ = _http_post(
                self.collector_url + RUN_EVENTS_PATH_TEMPLATE.format(run_id=run_id),
                {"events": events},
                token,
            )
        except NETWORK_FAILURES:
            self._defer_retry()
            return False
        if status == HTTPStatus.ACCEPTED:
            self.spool.acknowledge([event["event_id"] for event in events])
            self._retry_seconds = INITIAL_RETRY_SECONDS
            return True
        if status == HTTPStatus.UNAUTHORIZED:
            self.session.invalidate()
        elif status == HTTPStatus.FORBIDDEN:
            self._make_local_only(
                registration,
                LOCAL_ONLY_REJECTED_COLLECTOR_AUTHORIZATION,
                caller_dependent=True,
            )
        elif is_permanent_client_error(status):
            self._make_local_only(
                registration,
                LOCAL_ONLY_REJECTED_EVENTS,
                message=REJECTED_EVENTS_MESSAGE.format(status=int(status)),
            )
        else:
            self._defer_retry()
        return False

    def _collector_token(self, registration: Mapping[str, Any]) -> str | None:
        try:
            (result, token), self._credential = (
                self.session.credential_with_fingerprint()
            )
        except UnreadableLoginError as error:
            self._wait_for_readable_login(registration, error.error_type)
            return None
        self._login_unreadable = False
        run = _run(registration)
        if run in self._waiting_for_login:
            # Clear even a registered run's wait on recovery, but only while
            # holding its lease. Another service may now own a previous claim.
            self.spool.record_pending_reason(*run, None)
            self._waiting_for_login.remove(run)
        if result == "missing":
            if run == self._own_run and not self._warned_no_token:
                print(NO_CREDENTIAL_MESSAGE, file=sys.stderr, flush=True)  # noqa: T201
                self._warned_no_token = True
            self._make_local_only(
                registration, LOCAL_ONLY_MISSING_CREDENTIAL, caller_dependent=True
            )
        elif result == "rejected":
            self._make_local_only(
                registration, LOCAL_ONLY_REJECTED_CREDENTIAL, caller_dependent=True
            )
        elif result == "unsendable":
            self._make_local_only(
                registration,
                LOCAL_ONLY_REJECTED_CREDENTIAL,
                caller_dependent=True,
                message=UNSENDABLE_CREDENTIAL_MESSAGE,
            )
        elif result in _UNUSABLE_GIVEN_TOKEN_REASONS:
            self._keep_pending(registration, _UNUSABLE_GIVEN_TOKEN_REASONS[result])
        elif result != "ok":
            self._defer_retry()
        return token

    def _wait_for_readable_login(
        self, registration: Mapping[str, Any], error_type: str
    ) -> None:
        """Keep the run pending while the saved login cannot be read.

        The login exists and can be repaired. Once it is readable this
        emitter or a later one can deliver the run. Retry after the same
        backoff as an outage. Warn only once, naming only the error type.
        """
        self._login_unreadable = True
        if not self._warned_unreadable_login:
            print(  # noqa: T201
                UNREADABLE_LOGIN_WAITING_MESSAGE.format(error_type=error_type),
                file=sys.stderr,
                flush=True,
            )
            self._warned_unreadable_login = True
        run = _run(registration)
        if run not in self._waiting_for_login:
            self.spool.record_pending_reason(*run, PENDING_HUGGINGFACE_LOGIN_UNREADABLE)
            self._waiting_for_login.add(run)
        self._defer_retry()

    def _keep_pending(self, registration: Mapping[str, Any], reason: str) -> None:
        """Leave the run for an emitter with a credential, saying why once."""
        if not self._given_token_unusable:
            print(GIVEN_TOKEN_UNUSABLE_MESSAGE, file=sys.stderr, flush=True)  # noqa: T201
            self._given_token_unusable = True
        run = _run(registration)
        if run not in self._recorded_waiting:
            self.spool.record_pending_reason(*run, reason)
            self._recorded_waiting.add(run)

    def _register(self, registration: Mapping[str, Any], token: str) -> bool:
        run = _run(registration)
        try:
            status, _ = _http_post(
                self.collector_url + RUN_REGISTRATION_PATH,
                registration,
                token,
            )
        except NETWORK_FAILURES:
            self._defer_retry()
            return False
        if status == HTTPStatus.CREATED:
            self._registered.add(run)
            self._retry_seconds = INITIAL_RETRY_SECONDS
            # A run left by an emitter whose given token became unusable, or
            # that could not read its saved login.
            self.spool.record_pending_reason(*run, None)
            return True
        if status == HTTPStatus.UNAUTHORIZED:
            self.session.invalidate()
        elif is_permanent_client_error(status):
            # A 403 can mean a different owner. A 409 describes the
            # registration itself, as do the other settled client errors.
            self._make_local_only(
                registration,
                LOCAL_ONLY_REJECTED_REGISTRATION,
                caller_dependent=status == HTTPStatus.FORBIDDEN,
            )
        else:
            self._defer_retry()
        return False

    def _make_local_only(
        self,
        registration: Mapping[str, Any],
        reason: str,
        *,
        caller_dependent: bool = False,
        message: str = REJECTED_CREDENTIAL_MESSAGE,
    ) -> None:
        run = _run(registration)
        if caller_dependent and run != self._own_run:
            self._passed_over[run] = self._credential
            return
        self.spool.make_local_only(*run, reason)
        if run == self._own_run and reason != LOCAL_ONLY_MISSING_CREDENTIAL:
            self._warn_denied(run, message)

    def _defer_retry(self) -> None:
        self._next_attempt_at = time.monotonic() + self._retry_seconds
        self._retry_seconds = min(MAX_RETRY_SECONDS, self._retry_seconds * 2)

    def _warn_denied(self, run: Run, message: str) -> None:
        if run in self._warned_denied:
            return
        print(message, file=sys.stderr, flush=True)  # noqa: T201
        self._warned_denied.add(run)
