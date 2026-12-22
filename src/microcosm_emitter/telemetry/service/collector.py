"""Best-effort telemetry delivery.

Shared authentication lives outside this component.
"""

from __future__ import annotations

import sys
import time
from http import HTTPStatus
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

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
    LOCAL_ONLY_REJECTED_EVENTS,
    REJECTED_EVENTS_MESSAGE,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from microcosm_emitter.telemetry.service.spool import EventSpool

# Each print in this module that suppresses Ruff's T201 writes one of its
# messages to standard error on purpose; none is leftover debugging output.

#: Session answers for a given token that can no longer be used, and the
#: reason this service's run records.
_UNUSABLE_GIVEN_TOKEN_REASONS: dict[SessionResult, str] = {
    "token_expired": PENDING_GIVEN_TOKEN_EXPIRED,
    "token_rejected": PENDING_GIVEN_TOKEN_REJECTED,
}


#: A run in the event queue, as (run ID, producer ID).
type _RunKey = tuple[str, str]


def _run_key(registration: Mapping[str, Any]) -> _RunKey:
    """Return the key of the run that ``registration`` describes."""
    return str(registration["run_id"]), str(registration["producer_id"])


class _Backoff:
    """Exponential wait between failed attempts."""

    def __init__(self) -> None:
        self._next_attempt_at = 0.0
        self._retry_seconds = INITIAL_RETRY_SECONDS

    def ready(self) -> bool:
        """Return whether the next attempt is due."""
        return time.monotonic() >= self._next_attempt_at

    def defer(self) -> None:
        """Wait before the next attempt, twice as long as after the last failure."""
        self._next_attempt_at = time.monotonic() + self._retry_seconds
        self._retry_seconds = min(MAX_RETRY_SECONDS, self._retry_seconds * 2)

    def reset(self) -> None:
        """Return to the shortest wait after a success."""
        self._retry_seconds = INITIAL_RETRY_SECONDS


class CollectorDelivery:
    """Deliver this build's run, and send what other builds left in the queue.

    The builds on one machine share the event queue file. The collector's
    answers about this service's login or registration decide only this
    service's own run. For another build's run it sends events and removes the
    ones the collector accepts; it never registers that run or makes it
    local-only.
    """

    def __init__(
        self,
        spool: EventSpool,
        registration: Mapping[str, Any],
        *,
        development_collector_url: str | None = None,
        collector_origin: str | None = None,
        session: CollectorSession | None = None,
    ) -> None:
        """Resolve the collector origin and hold the event queue and the session.

        ``registration`` is this service's own run. Without ``session``, a
        ``CollectorSession`` for that origin is created. Raises ``ValueError``
        when the origin settings are refused.
        """
        self.collector_url = resolve_collector_origin(
            development_collector_url=development_collector_url,
            collector_origin=collector_origin,
        )
        self.spool = spool
        self.registration = dict(registration)
        self._own_run = _run_key(self.registration)
        self.session = session or CollectorSession(
            self.collector_url,
            post=_http_post,
            credential=huggingface_token,
        )
        #: Whether the collector has registered this service's run and has not
        #: refused it since.
        self._registered = False
        self._warned_unreadable_login = False
        #: Set once the given collector token can no longer be used.
        self._given_token_unusable = False
        #: Whether this service's run is recorded as waiting for the saved
        #: Hugging Face login to be readable.
        self._waiting_for_login = False
        self._backoff = _Backoff()
        self._other_runs_backoff = _Backoff()
        #: Other builds' runs whose events the collector refused. This service
        #: does not send them again; a later one tries once more.
        self._refused_other_runs: set[_RunKey] = set()
        #: Other builds' runs whose last request failed, which wait until
        #: every other pending run has had its turn.
        self._failed_other_runs: set[_RunKey] = set()

    @property
    def waiting_for_credential(self) -> bool:
        """Whether this emitter cannot deliver its run, so shutdown stops delivering.

        That is so when the given collector token can no longer be used, or when
        the saved Hugging Face login could not be read at the last attempt.
        """
        return self._given_token_unusable or self._waiting_for_login

    def flush_once(self) -> bool:
        """Attempt one delivery pass without waiting for retry deadlines.

        This service's run goes first. Return whether the collector accepted
        any events.
        """
        own_accepted = self.flush_own_run()
        return self._flush_another_run() or own_accepted

    def flush_own_run(self) -> bool:
        """Send this service's next batch; return whether it was accepted."""
        if not self._backoff.ready() or not self.spool.has_deliverable(*self._own_run):
            return False
        token = self._collector_token()
        if token is None:
            return False
        if not self._registered and not self._register(token):
            return False
        return self._deliver_own_events(token)

    def _flush_another_run(self) -> bool:
        """Send one batch for one run that another build left in the queue.

        Only a service whose own run is registered, and not refused since, does
        so: the collector accepts its login. A pass sends one such batch, so
        that this service's run never waits for more than one other batch. The
        collector accepts the events only from the user who registered the run.
        Any refusal leaves the run as it was, for its own build or a later one.
        """
        if (
            not self._registered
            or not self._backoff.ready()
            or not self._other_runs_backoff.ready()
        ):
            return False
        run = self._next_other_run()
        if run is None:
            return False
        try:
            _, token = self.session.credential()
        except UnreadableLoginError:
            token = None
        if token is None:
            self._other_runs_backoff.defer()
            return False
        events = self.spool.batch(*run)
        if not events:
            return False
        status = self._post_events(run, events, token)
        if status == HTTPStatus.ACCEPTED:
            self._acknowledge(events)
            # The run no longer waits for the login or token it recorded.
            self.spool.record_pending_reason(*run, None)
            self._other_runs_backoff.reset()
            return True
        if status == HTTPStatus.UNAUTHORIZED:
            self.session.invalidate()
            self._other_runs_backoff.defer()
        elif status is not None and is_permanent_client_error(status):
            self._refused_other_runs.add(run)
        else:
            self._failed_other_runs.add(run)
            self._other_runs_backoff.defer()
        return False

    def _next_other_run(self) -> _RunKey | None:
        """Return the run idle longest that this service may still send.

        Runs whose last request failed come after the rest, so that one that
        keeps failing never holds the others back.
        """
        runs = [
            run
            for run in map(_run_key, self.spool.pending_runs())
            if run != self._own_run and run not in self._refused_other_runs
        ]
        waiting = [run for run in runs if run not in self._failed_other_runs]
        if not waiting:
            self._failed_other_runs.clear()
            waiting = runs
        return waiting[0] if waiting else None

    def _post_events(
        self, run: _RunKey, events: list[dict[str, Any]], token: str
    ) -> int | None:
        """Send one batch; return the collector's status, or ``None`` without one."""
        # The collector's identifiers may contain a colon. It has registered no
        # run whose ID needs escaping, so it refuses such a run's events.
        run_id = quote(run[0], safe=":")
        try:
            status, _ = _http_post(
                self.collector_url + RUN_EVENTS_PATH_TEMPLATE.format(run_id=run_id),
                {"events": events},
                token,
            )
        except NETWORK_FAILURES:
            return None
        return status

    def _acknowledge(self, events: list[dict[str, Any]]) -> None:
        self.spool.acknowledge([event["event_id"] for event in events])

    def _deliver_own_events(self, token: str) -> bool:
        """Send this run's next batch of events; return whether it was accepted."""
        events = self.spool.batch(*self._own_run)
        if not events:
            return False
        status = self._post_events(self._own_run, events, token)
        if status == HTTPStatus.ACCEPTED:
            self._acknowledge(events)
            self._backoff.reset()
            return True
        if status == HTTPStatus.UNAUTHORIZED:
            self.session.invalidate()
        elif status == HTTPStatus.FORBIDDEN:
            self._make_local_only(LOCAL_ONLY_REJECTED_COLLECTOR_AUTHORIZATION)
        elif status is not None and is_permanent_client_error(status):
            self._make_local_only(
                LOCAL_ONLY_REJECTED_EVENTS,
                message=REJECTED_EVENTS_MESSAGE.format(status=int(status)),
            )
        else:
            self._backoff.defer()
        return False

    def _collector_token(self) -> str | None:
        """Return the token for this service's run, or record why there is none."""
        try:
            result, token = self.session.credential()
        except UnreadableLoginError as error:
            self._wait_for_readable_login(error.error_type)
            return None
        if self._waiting_for_login:
            # The session raised until it could read the login, so it can now,
            # whatever the exchange answered. Delivery during shutdown then
            # retries as usual.
            self.spool.record_pending_reason(*self._own_run, None)
            self._waiting_for_login = False
        if result == "missing":
            self._make_local_only(
                LOCAL_ONLY_MISSING_CREDENTIAL, message=NO_CREDENTIAL_MESSAGE
            )
        elif result == "rejected":
            self._make_local_only(LOCAL_ONLY_REJECTED_CREDENTIAL)
        elif result == "unsendable":
            self._make_local_only(
                LOCAL_ONLY_REJECTED_CREDENTIAL,
                message=UNSENDABLE_CREDENTIAL_MESSAGE,
            )
        elif result in _UNUSABLE_GIVEN_TOKEN_REASONS:
            self._keep_pending(_UNUSABLE_GIVEN_TOKEN_REASONS[result])
        elif result != "ok":
            self._backoff.defer()
        return token

    def _wait_for_readable_login(self, error_type: str) -> None:
        """Keep this run pending while the saved login cannot be read.

        Pending, not local-only, which cannot be undone: the login exists and
        can be repaired, and then this emitter delivers the run. The login is
        read again after the backoff, as the exchange is after an outage. The
        warning names only the error's type, once.
        """
        if not self._warned_unreadable_login:
            print(  # noqa: T201
                UNREADABLE_LOGIN_WAITING_MESSAGE.format(error_type=error_type),
                file=sys.stderr,
                flush=True,
            )
            self._warned_unreadable_login = True
        if not self._waiting_for_login:
            self.spool.record_pending_reason(
                *self._own_run, PENDING_HUGGINGFACE_LOGIN_UNREADABLE
            )
            self._waiting_for_login = True
        self._backoff.defer()

    def _keep_pending(self, reason: str) -> None:
        """Leave this run for an emitter with a credential, saying why once."""
        if self._given_token_unusable:
            return
        print(GIVEN_TOKEN_UNUSABLE_MESSAGE, file=sys.stderr, flush=True)  # noqa: T201
        self._given_token_unusable = True
        self.spool.record_pending_reason(*self._own_run, reason)

    def _register(self, token: str) -> bool:
        """Register this service's run; return whether the collector accepted it."""
        try:
            status, _ = _http_post(
                self.collector_url + RUN_REGISTRATION_PATH,
                self.registration,
                token,
            )
        except NETWORK_FAILURES:
            self._backoff.defer()
            return False
        if status == HTTPStatus.CREATED:
            self._registered = True
            self._backoff.reset()
            # An earlier service for this run may have recorded why it waited.
            self.spool.record_pending_reason(*self._own_run, None)
            return True
        if status == HTTPStatus.UNAUTHORIZED:
            self.session.invalidate()
        elif is_permanent_client_error(status):
            self._make_local_only(LOCAL_ONLY_REJECTED_REGISTRATION)
        else:
            self._backoff.defer()
        return False

    def _make_local_only(
        self, reason: str, *, message: str = REJECTED_CREDENTIAL_MESSAGE
    ) -> None:
        """Permanently keep this service's run out of uploads, and say why."""
        self._registered = False
        self.spool.make_local_only(*self._own_run, reason)
        print(message, file=sys.stderr, flush=True)  # noqa: T201
