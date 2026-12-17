"""Services sharing a spool can only decide their own run from their login.

The fake collector gives a run ID to its first registrant, refuses other
users with 403 and rejects conflicting registrations and bad batches with
409 and 422. Several services run against the same migrated database.
"""

from __future__ import annotations

import errno
import json
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest import mock
from urllib.parse import urlsplit

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from microcosm_emitter.core import auth
from microcosm_emitter.core.auth import CollectorSession
from microcosm_emitter.core.constants import (
    LOCAL_ONLY_MISSING_CREDENTIAL,
    LOCAL_ONLY_REJECTED_COLLECTOR_AUTHORIZATION,
    LOCAL_ONLY_REJECTED_CREDENTIAL,
    LOCAL_ONLY_REJECTED_REGISTRATION,
    MAX_RETRY_SECONDS,
    RUN_REGISTRATION_PATH,
    TOKEN_EXCHANGE_PATH,
)
from microcosm_emitter.core.database import create_spool_engine
from microcosm_emitter.core.models import (
    TelemetryEventRecord,
    TelemetryRunRecord,
)
from microcosm_emitter.host import launcher
from microcosm_emitter.host.contracts import ModuleContext
from microcosm_emitter.telemetry.client import LocalTelemetryEmitter, TelemetryRun
from microcosm_emitter.telemetry.constants import (
    LEASE_SWEEP_INTERVAL_SECONDS,
    LOCAL_ONLY_REJECTED_EVENTS,
    ORPHAN_IDLE_SECONDS,
    OWN_LEASE_UNAVAILABLE_MESSAGE,
)
from microcosm_emitter.telemetry.protocol import BUILD_COMPLETED_MESSAGE
from microcosm_emitter.telemetry.service import collector as collector_module
from microcosm_emitter.telemetry.service import leases as leases_module
from microcosm_emitter.telemetry.service.collector import CollectorDelivery
from microcosm_emitter.telemetry.service.leases import (
    OwnLeaseUnavailableError,
    ProducerLeases,
)
from microcosm_emitter.telemetry.service.module import TelemetryModule
from microcosm_emitter.telemetry.service.spool import EventSpool

if TYPE_CHECKING:
    from collections.abc import Callable


SESSION_SECONDS = 3600
UNSENDABLE = "contains space"
MEMBER = "hf-member:"
OUTSIDER = "hf-outsider"
EXPIRED = "hf-expired"
CREDENTIALS = (None, OUTSIDER, EXPIRED, UNSENDABLE, MEMBER + "alice", MEMBER + "bob")
DEVELOPMENT_COLLECTOR = "http://127.0.0.1:8080"
EVENT = {
    "timestamp": "2026-10-09T00:00:00+00:00",
    "event_type": "stage",
    "stage_id": "compile",
    "status": "started",
    "message": None,
    "details": {},
}

type Run = tuple[str, str]


def _registration(run_id: str, producer_id: str) -> dict[str, Any]:
    return TelemetryRun(
        run_id=run_id,
        country_code="US",
        pipeline="foreign-runs",
        producer_id=producer_id,
    ).as_registration()


class FakeCollector:
    """The hosted collector's answers, as its authorization model gives them."""

    def __init__(
        self,
        rejected_run_ids: set[str] | None = None,
        conflicted_run_ids: set[str] | None = None,
    ) -> None:
        self.rejected_run_ids = set(rejected_run_ids or ())
        self.owners: dict[str, str] = {}
        # A conflicted run id was registered before with other metadata, so
        # whoever owns it gets 409 for this registration.
        self.metadata: dict[str, dict[str, Any]] = {
            run_id: {"pipeline": "something-else"}
            for run_id in conflicted_run_ids or ()
        }
        self.producers: set[Run] = set()
        self.accepted: dict[Run, set[str]] = {}
        # (caller's run, kind, run asked about or None, status)
        self.requests: list[tuple[Run, str, Run | None, int]] = []
        # (caller's run, Hugging Face token) for every refused exchange, and
        # where in ``requests`` the first refusal of each falls
        self.refused: list[tuple[Run, str]] = []
        self.refused_at: dict[tuple[Run, str], int] = {}
        # Runs once, while the next request is in flight.
        self.during_next_request: Callable[[], None] | None = None

    @property
    def conflicted_run_ids(self) -> set[str]:
        return {
            run_id
            for run_id, metadata in self.metadata.items()
            if metadata.get("pipeline") == "something-else"
        }

    def post(self, caller: Run, url: str, payload, token: str) -> tuple[int, dict]:
        if self.during_next_request is not None:
            during, self.during_next_request = self.during_next_request, None
            during()
        path = urlsplit(url).path
        if path == TOKEN_EXCHANGE_PATH:
            return self._exchange(caller, token)
        user = token.removeprefix("session:")
        if path == RUN_REGISTRATION_PATH:
            run = (payload["run_id"], payload["producer_id"])
            if self.owners.setdefault(run[0], user) != user:
                return self._answer(caller, "register", run, 403, {})
            metadata = {k: v for k, v in payload.items() if k != "producer_id"}
            if self.metadata.setdefault(run[0], metadata) != metadata:
                return self._answer(caller, "register", run, 409, {})
            self.producers.add(run)
            return self._answer(caller, "register", run, 201, {"registered": True})
        return self._events(caller, user, path.split("/")[3], payload["events"])

    def _exchange(self, caller, token):
        if token.startswith(MEMBER):
            user = token.removeprefix(MEMBER)
            body = {"access_token": f"session:{user}", "expires_in": SESSION_SECONDS}
            return self._answer(caller, "exchange", None, 200, body)
        self.refused.append((caller, token))
        self.refused_at.setdefault((caller, token), len(self.requests))
        return self._answer(
            caller, "exchange", None, 403 if token == OUTSIDER else 401, {}
        )

    def _events(self, caller, user, run_id, events):
        run = (run_id, events[0]["producer_id"])
        if run_id not in self.owners:
            return self._answer(caller, "events", run, 404, {})
        if self.owners[run_id] != user or run not in self.producers:
            return self._answer(caller, "events", run, 403, {})
        if run_id in self.rejected_run_ids:
            return self._answer(caller, "events", run, 422, {})
        self.accepted.setdefault(run, set()).update(e["event_id"] for e in events)
        return self._answer(caller, "events", run, 202, {"accepted": len(events)})

    def _answer(self, caller, kind, run, status, body):
        self.requests.append((caller, kind, run, status))
        return status, body

    def latest(self, caller: Run, before: int) -> tuple[str, Run | None, int] | None:
        """Find the caller's last request before a decision."""
        for who, kind, about, status in reversed(self.requests[:before]):
            if who == caller:
                return kind, about, status
        return None

    def asked(self, caller: Run, kind: str, run: Run | None = None) -> list[int]:
        return [
            status
            for who, what, about, status in self.requests
            if who == caller and what == kind and (run is None or about == run)
        ]


@dataclass
class Producer:
    """One build's emitter service: its own spool connection, lease and login."""

    registration: dict[str, Any]
    credential: str | None
    spool: EventSpool
    delivery: CollectorDelivery
    alive: bool = True
    appended: list[str] = field(default_factory=list)

    @property
    def run(self) -> Run:
        return self.registration["run_id"], self.registration["producer_id"]


class Host:
    """Several builds on one machine, sharing one spool and one collector."""

    def __init__(self, directory: Path, collector: FakeCollector) -> None:
        self.spool_path = directory / "events.sqlite3"
        self.collector = collector
        self.producers: list[Producer] = []
        # (caller's run, run made local-only, reason, caller's login then,
        # number of collector requests by then)
        self.local_only: list[tuple[Run, Run, str, str | None, int]] = []
        # Each flush comes after any retry delay a service set itself, as the
        # service's one-second worker ticks would reach it.
        self.clock = 0.0
        self._engine = None

    def start(
        self,
        credential: str | None,
        run_id: str | None = None,
        producer_id: str | None = None,
    ) -> Producer:
        index = len(self.producers)
        registration = _registration(
            run_id or f"run-{index}", producer_id or f"producer-{index}"
        )
        spool = EventSpool(self.spool_path)
        # As in TelemetryModule.initialize: the lease is taken before
        # registration.
        session = CollectorSession(
            DEVELOPMENT_COLLECTOR,
            post=lambda *args: self.collector.post(producer.run, *args),
            credential=lambda: producer.credential,
        )
        delivery = CollectorDelivery(
            spool,
            registration,
            development_collector_url=DEVELOPMENT_COLLECTOR,
            session=session,
        )
        spool.register(registration)
        producer = Producer(registration, credential, spool, delivery)
        make_local_only = spool.make_local_only

        def recorded(run_id: str, producer_id: str, reason: str) -> None:
            self.local_only.append(
                (
                    producer.run,
                    (run_id, producer_id),
                    reason,
                    producer.credential,
                    len(self.collector.requests),
                )
            )
            make_local_only(run_id, producer_id, reason)

        spool.make_local_only = recorded
        self.producers.append(producer)
        return producer

    def emit(self, producer: Producer, count: int = 1) -> None:
        assert producer.alive
        for _ in range(count):
            appended = producer.spool.append(producer.registration, EVENT)
            producer.appended.append(appended["event_id"])

    def flush(self, producer: Producer, *, own_only: bool = False) -> bool:
        assert producer.alive

        def post(url, payload, token, *, timeout=5.0):
            status, body = self.collector.post(producer.run, url, payload, token)
            about = self.collector.requests[-1][2]
            owner = self.producer_of(about) if about is not None else None
            if owner is not None and owner is not producer:
                assert not owner.alive, (producer.run, url, about)
                assert not own_only
                leases = ProducerLeases.beside(self.spool_path)
                assert leases.try_acquire(*about, create=False) is None
            return status, body

        self.clock += MAX_RETRY_SECONDS + 1
        clock = SimpleNamespace(monotonic=lambda: self.clock, time=time.time)
        with (
            mock.patch.object(auth, "time", clock),
            mock.patch.object(collector_module, "_http_post", post),
            mock.patch.object(collector_module, "time", clock),
        ):
            return producer.delivery.flush_once(own_only=own_only)

    def exit(self, producer: Producer) -> None:
        self.flush(producer, own_only=True)
        self.kill(producer)

    def kill(self, producer: Producer) -> None:
        producer.alive = False
        producer.delivery.close()

    def producer_of(self, run: Run) -> Producer | None:
        return next((p for p in self.producers if p.run == run), None)

    def _session(self) -> Session:
        if self._engine is None:
            self._engine = create_spool_engine(self.spool_path)
        return Session(self._engine)

    def states(self) -> dict[Run, tuple[str, str | None]]:
        with self._session() as session:
            return {
                (run.run_id, run.producer_id): (run.upload_state, run.local_only_reason)
                for run in session.scalars(select(TelemetryRunRecord))
            }

    def queued(self, run: Run) -> int:
        statement = (
            select(func.count())
            .select_from(TelemetryEventRecord)
            .where(
                TelemetryEventRecord.run_id == run[0],
                TelemetryEventRecord.producer_id == run[1],
            )
        )
        with self._session() as session:
            return session.scalar(statement)

    def set_updated_at(self, run: Run, updated_at: datetime) -> None:
        with self._session() as session, session.begin():
            session.get(TelemetryRunRecord, run).updated_at = updated_at.isoformat()

    def close(self) -> None:
        for producer in self.producers:
            producer.delivery.close()
            producer.spool.close()
        if self._engine is not None:
            self._engine.dispose()


@pytest.fixture
def host(tmp_path):
    host = Host(tmp_path, FakeCollector())
    yield host
    host.close()


def _assert_own_credential_only(host: Host) -> None:
    """Check every decision made so far."""
    conflicted = host.collector.conflicted_run_ids
    for caller, run, reason, credential, at in host.local_only:
        # Local-only is final: nothing about the run reaches the collector after.
        later = host.collector.requests[at:]
        assert all(about != run for _, _, about, _ in later), (run, later)
        # What this service last heard from the collector before deciding.
        latest = host.collector.latest(caller, at)
        if reason == LOCAL_ONLY_REJECTED_EVENTS:
            assert run[0] in host.collector.rejected_run_ids
            assert latest == ("events", run, 422)
            continue
        if caller != run:
            # Another producer's run: only the collector's answer about the
            # run itself, never one about this service's credential.
            assert reason == LOCAL_ONLY_REJECTED_REGISTRATION, (caller, run, reason)
            assert run[0] in conflicted
            assert latest == ("register", run, 409), (caller, run, latest)
            continue
        if reason == LOCAL_ONLY_MISSING_CREDENTIAL:
            assert credential is None
        elif reason == LOCAL_ONLY_REJECTED_CREDENTIAL:
            # The collector refused this very login to this service, just now
            # or earlier: a refused login is not exchanged a second time.
            if credential == UNSENDABLE:
                continue
            first_refused = host.collector.refused_at.get((caller, credential), at)
            assert first_refused < at, (caller, credential)
        elif reason == LOCAL_ONLY_REJECTED_REGISTRATION:
            assert latest in (("register", run, 403), ("register", run, 409)), (
                run,
                latest,
            )
        else:
            assert reason == LOCAL_ONLY_REJECTED_COLLECTOR_AUTHORIZATION, reason
            assert latest == ("events", run, 403), (run, latest)
    # A refused credential is exchanged once per service, not on every pass.
    refused = host.collector.refused
    assert len(set(refused)) == len(refused), refused


def test_a_service_without_a_credential_leaves_a_live_build_run_pending(host):
    build_a = host.start(MEMBER + "alice")
    build_b = host.start(None)
    host.emit(build_a)
    host.emit(build_b)

    host.flush(build_b)

    assert host.states()[build_a.run] == ("pending", None)
    assert host.states()[build_b.run] == ("local_only", LOCAL_ONLY_MISSING_CREDENTIAL)
    assert host.collector.requests == []
    host.flush(build_a)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


def test_a_run_made_local_only_after_it_was_listed_is_not_adopted(host):
    build_a = host.start(MEMBER + "alice")
    build_b = host.start(None)
    host.emit(build_a)
    host.emit(build_b)

    def build_b_finishes() -> None:
        host.flush(build_b)
        host.kill(build_b)

    host.collector.during_next_request = build_b_finishes
    host.flush(build_a)

    assert host.states()[build_b.run] == ("local_only", LOCAL_ONLY_MISSING_CREDENTIAL)
    assert all(about != build_b.run for _, _, about, _ in host.collector.requests)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


@pytest.mark.parametrize("credential", CREDENTIALS)
def test_a_live_build_run_gets_no_request_from_another_service(host, credential):
    build_a = host.start(MEMBER + "alice")
    build_b = host.start(credential)
    host.emit(build_a, 3)
    host.emit(build_b)

    for _ in range(3):
        host.flush(build_b)

    assert all(about != build_a.run for _, _, about, _ in host.collector.requests)
    assert host.states()[build_a.run] == ("pending", None)
    assert host.queued(build_a.run) == 3
    _assert_own_credential_only(host)


@pytest.mark.parametrize(
    ("credential", "own_reason", "exchanges"),
    [
        (None, LOCAL_ONLY_MISSING_CREDENTIAL, 0),
        (UNSENDABLE, LOCAL_ONLY_REJECTED_CREDENTIAL, 0),
        (OUTSIDER, LOCAL_ONLY_REJECTED_CREDENTIAL, 1),
        (EXPIRED, LOCAL_ONLY_REJECTED_CREDENTIAL, 1),
    ],
)
def test_an_orphan_waits_for_a_credential_that_can_deliver_it(
    host, capsys, credential, own_reason, exchanges
):
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a, 3)
    host.kill(build_a)
    build_b = host.start(credential)
    host.emit(build_b)

    for _ in range(4):
        host.flush(build_b)

    assert host.states()[build_a.run] == ("pending", None)
    assert host.states()[build_b.run] == ("local_only", own_reason)
    assert len(host.collector.asked(build_b.run, "exchange")) == exchanges
    assert capsys.readouterr().err.count("local-only") == 1

    rescuer = host.start(MEMBER + "alice")
    host.flush(rescuer)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    assert host.queued(build_a.run) == 0
    assert host.states()[build_a.run] == ("pending", None)
    _assert_own_credential_only(host)


def test_an_unregistered_orphan_is_registered_under_the_adopters_login(host):
    orphan = host.start(MEMBER + "alice")
    host.emit(orphan)
    host.kill(orphan)
    adopter = host.start(MEMBER + "bob")
    assert host.flush(adopter)
    assert host.collector.owners[orphan.run[0]] == "bob"
    assert host.collector.asked(adopter.run, "register", orphan.run) == [201]
    assert host.collector.accepted[orphan.run] == set(orphan.appended)


def test_an_orphan_owned_by_another_user_is_passed_over_not_made_local_only(
    host, capsys
):
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a, 2)
    host.flush(build_a)
    host.emit(build_a, 2)
    host.kill(build_a)
    build_b = host.start(MEMBER + "bob")
    host.emit(build_b)

    for _ in range(3):
        host.flush(build_b)

    assert capsys.readouterr().err == ""
    # Bob may not register Alice's run; asking once settles it for Bob.
    assert host.collector.asked(build_b.run, "register", build_a.run) == [403]
    assert host.states()[build_a.run] == ("pending", None)
    assert host.queued(build_a.run) == 2
    assert host.collector.accepted[build_b.run] == set(build_b.appended)

    rescuer = host.start(MEMBER + "alice")
    host.flush(rescuer)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


def test_an_orphan_whose_events_another_user_may_not_send_is_passed_over(host):
    """An events 403 is about the caller too: the run is another user's."""
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a)
    host.flush(build_a)
    host.emit(build_a, 2)
    host.kill(build_a)
    # Cache the registration under Alice, then let Bob's login take effect.
    build_b = host.start(MEMBER + "alice")
    with mock.patch.object(build_b.spool, "batch", return_value=[]):
        host.flush(build_b)
    assert host.collector.asked(build_b.run, "register", build_a.run) == [201]
    build_b.credential = MEMBER + "bob"
    host.clock += SESSION_SECONDS

    for _ in range(3):
        host.flush(build_b)

    assert host.collector.asked(build_b.run, "events", build_a.run) == [403]
    assert host.states()[build_a.run] == ("pending", None)
    assert host.queued(build_a.run) == 2
    rescuer = host.start(MEMBER + "alice")
    host.flush(rescuer)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


@pytest.mark.parametrize("refused", [OUTSIDER, EXPIRED, None, UNSENDABLE])
def test_a_passed_over_orphan_is_offered_again_once_the_login_changes(host, refused):
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a)
    host.flush(build_a)
    host.emit(build_a, 2)
    host.kill(build_a)
    build_b = host.start(refused)
    host.emit(build_b)
    for _ in range(2):
        host.flush(build_b)
    reason = (
        LOCAL_ONLY_MISSING_CREDENTIAL
        if refused is None
        else LOCAL_ONLY_REJECTED_CREDENTIAL
    )
    assert host.states()[build_b.run] == ("local_only", reason)
    assert host.queued(build_a.run) == 2

    build_b.credential = MEMBER + "alice"
    host.flush(build_b)

    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    assert host.queued(build_a.run) == 0
    # Missing and unsendable logins never make it to the collector.
    refusals = {OUTSIDER: [403], EXPIRED: [401]}
    assert host.collector.asked(build_b.run, "exchange") == [
        *refusals.get(refused, []),
        200,
    ]
    _assert_own_credential_only(host)


def test_a_passed_over_orphan_waits_out_the_session_of_the_login_that_was_refused(
    host,
):
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a)
    host.flush(build_a)
    host.emit(build_a, 2)
    host.kill(build_a)
    build_b = host.start(MEMBER + "bob")
    host.emit(build_b)
    host.flush(build_b)
    assert host.collector.asked(build_b.run, "register", build_a.run) == [403]

    build_b.credential = MEMBER + "alice"
    host.flush(build_b)
    # Bob's session is still what this service sends, and it was refused.
    assert host.collector.asked(build_b.run, "register", build_a.run) == [403]
    assert host.queued(build_a.run) == 2

    host.clock += SESSION_SECONDS
    host.flush(build_b)

    assert host.collector.asked(build_b.run, "register", build_a.run) == [403, 201]
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


def test_a_passed_over_orphan_alone_never_renews_the_same_login(host):
    orphan = host.start(MEMBER + "alice")
    host.emit(orphan)
    host.flush(orphan)
    host.emit(orphan)
    host.kill(orphan)
    adopter = host.start(MEMBER + "bob")
    host.flush(adopter)
    host.clock += SESSION_SECONDS
    host.flush(adopter)
    assert host.collector.asked(adopter.run, "exchange") == [200]
    assert host.collector.asked(adopter.run, "register", orphan.run) == [403]
    adopter.credential = MEMBER + "alice"
    assert host.flush(adopter)
    assert host.collector.accepted[orphan.run] == set(orphan.appended)


def test_a_refusal_for_one_run_does_not_pass_over_a_run_with_similar_ids(host):
    build_a = host.start(MEMBER + "alice", run_id="a:b", producer_id="c")
    host.emit(build_a)
    host.flush(build_a)
    host.emit(build_a)
    host.kill(build_a)
    build_b = host.start(MEMBER + "bob", run_id="a", producer_id="b:c")
    host.emit(build_b)
    host.flush(build_b)
    host.emit(build_b)
    host.kill(build_b)
    adopter = host.start(MEMBER + "bob")

    for _ in range(2):
        host.flush(adopter)

    assert host.collector.asked(adopter.run, "register", build_a.run) == [403]
    assert host.collector.accepted[build_b.run] == set(build_b.appended)
    assert host.queued(build_b.run) == 0
    assert host.queued(build_a.run) == 1
    _assert_own_credential_only(host)


def test_registering_one_run_does_not_count_for_a_run_with_similar_ids(host):
    orphans = [
        host.start(MEMBER + "alice", run_id="a:b", producer_id="c"),
        host.start(MEMBER + "alice", run_id="a", producer_id="b:c"),
    ]
    for orphan in orphans:
        host.emit(orphan)
        host.kill(orphan)
    adopter = host.start(MEMBER + "alice")

    for _ in range(2):
        host.flush(adopter)

    for orphan in orphans:
        assert host.collector.asked(adopter.run, "register", orphan.run) == [201]
        assert host.collector.accepted[orphan.run] == set(orphan.appended)
        assert host.states()[orphan.run] == ("pending", None)
    _assert_own_credential_only(host)


def _refuse_locks(patch, refusals: int | None) -> list[int]:
    real = leases_module.fcntl
    attempts: list[int] = []

    def flock(descriptor: int, operation: int) -> None:
        attempts.append(descriptor)
        if refusals is None or len(attempts) <= refusals:
            raise OSError(errno.ENOLCK, "No locks available")
        real.flock(descriptor, operation)

    patch.setattr(
        leases_module,
        "fcntl",
        SimpleNamespace(flock=flock, LOCK_EX=real.LOCK_EX, LOCK_NB=real.LOCK_NB),
    )
    return attempts


def test_a_lock_refused_once_at_startup_does_not_expose_the_run(host, monkeypatch):
    with monkeypatch.context() as patch:
        attempts = _refuse_locks(patch, 1)
        build_a = host.start(MEMBER + "alice")
    build_b = host.start(MEMBER + "bob")
    host.emit(build_a)
    host.emit(build_b)

    for _ in range(2):
        host.flush(build_b)

    assert all(about != build_a.run for _, _, about, _ in host.collector.requests)
    host.flush(build_a)
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    assert host.states()[build_a.run] == ("pending", None)
    _assert_own_credential_only(host)
    # A took its lease on the attempt after the refusal.
    assert len(attempts) == 2


def test_an_own_lease_waits_out_refused_locks_until_its_deadline(tmp_path, monkeypatch):
    leases = ProducerLeases(tmp_path / "leases")
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    def hold():
        return leases.hold(
            "run-a",
            "producer-a",
            timeout_seconds=1,
            clock=lambda: now[0],
            sleep=sleep,
        )

    with monkeypatch.context() as patch:
        attempts = _refuse_locks(patch, 3)
        lease = hold()
        assert lease is not None
        assert len(attempts) == 4
        lease.release()

    with monkeypatch.context() as patch:
        attempts = _refuse_locks(patch, None)
        assert hold() is None
        # It kept asking until the deadline rather than giving up at once.
        assert len(attempts) > 50

    # The refused attempts left nothing locked.
    lease = leases.try_acquire("run-a", "producer-a", create=False)
    assert lease is not None
    lease.release()


def test_an_orphan_the_collector_refuses_goes_local_only_without_a_warning_here(
    host, capsys
):
    """A 409 reaches only the run's owner, and every owner would get it."""
    build_a = host.start(MEMBER + "alice")
    host.emit(build_a)
    host.kill(build_a)
    # The run id is already Alice's with other metadata.
    host.collector.owners[build_a.run[0]] = "alice"
    host.collector.metadata[build_a.run[0]] = {"pipeline": "something-else"}
    build_b = host.start(MEMBER + "alice")
    host.emit(build_b)

    host.flush(build_b)

    assert host.states()[build_a.run] == (
        "local_only",
        LOCAL_ONLY_REJECTED_REGISTRATION,
    )
    assert host.collector.accepted[build_b.run] == set(build_b.appended)
    # The warning says "this run"; another build's run is not this build's.
    assert "local-only" not in capsys.readouterr().err
    _assert_own_credential_only(host)


def test_an_orphans_settled_events_422_is_permanent_and_silent(host, capsys):
    orphan = host.start(MEMBER + "alice")
    host.emit(orphan)
    host.kill(orphan)
    host.collector.rejected_run_ids.add(orphan.run[0])
    adopter = host.start(MEMBER + "alice")
    host.flush(adopter)
    host.flush(adopter)
    assert host.collector.asked(adopter.run, "events", orphan.run) == [422]
    assert host.states()[orphan.run] == ("local_only", LOCAL_ONLY_REJECTED_EVENTS)
    assert capsys.readouterr().err == ""
    _assert_own_credential_only(host)


def test_a_shared_run_id_refuses_the_second_user_its_own_run_only(host):
    build_a = host.start(MEMBER + "alice", run_id="shared")
    build_b = host.start(MEMBER + "bob", run_id="shared")
    host.emit(build_a)
    host.emit(build_b)

    host.flush(build_a)
    host.flush(build_b)

    assert host.states()[build_a.run] == ("pending", None)
    assert host.states()[build_b.run] == (
        "local_only",
        LOCAL_ONLY_REJECTED_REGISTRATION,
    )
    assert host.collector.accepted[build_a.run] == set(build_a.appended)
    _assert_own_credential_only(host)


def test_a_run_without_a_lease_is_adopted_only_once_idle(host):
    assert ORPHAN_IDLE_SECONDS == 900
    legacy = _registration("run-legacy", "producer-legacy")
    older_checkout = EventSpool(host.spool_path)
    older_checkout.register(legacy)
    appended = {older_checkout.append(legacy, EVENT)["event_id"]}
    older_checkout.close()
    legacy_run = (legacy["run_id"], legacy["producer_id"])
    adopter = host.start(MEMBER + "alice")

    host.flush(adopter)
    assert all(about != legacy_run for _, _, about, _ in host.collector.requests)

    host.set_updated_at(
        legacy_run, datetime.now(UTC) - timedelta(seconds=ORPHAN_IDLE_SECONDS + 60)
    )
    host.flush(adopter)

    assert host.collector.accepted[legacy_run] == appended
    leases = ProducerLeases.beside(host.spool_path)
    lease = leases.try_acquire(*legacy_run, create=False)
    assert lease is not None, "the adopter must hold the lease only while delivering"
    lease.release()


def test_without_fcntl_start_never_waits_for_a_lease(host, monkeypatch):
    monkeypatch.setattr(leases_module, "fcntl", None)
    leases = ProducerLeases.beside(host.spool_path)
    assert leases.hold("a", "b", timeout_seconds=100, sleep=pytest.fail) is None
    producer = host.start(MEMBER + "alice")
    host.emit(producer)
    assert host.flush(producer)
    assert not leases.path(*producer.run).exists()


def test_the_lease_file_layout_is_pinned(tmp_path):
    leases = ProducerLeases.beside(tmp_path / "events.sqlite3")

    assert leases.directory == tmp_path / "events.sqlite3.leases"
    assert leases.path("run-a", "producer-a") == leases.directory / (
        "ba5dc36777c5d2275b9015aeea8bf76f7fcdbb2fc890d91fd89f5243836366f9.lock"
    )
    held = leases.hold("run-a", "producer-a", timeout_seconds=1)
    assert held is not None
    assert oct(leases.directory.stat().st_mode & 0o777) == oct(0o700)
    assert oct(held.path.stat().st_mode & 0o777) == oct(0o600)
    held.release()


def _module(spool_path: Path, run_id: str) -> TelemetryModule:
    registration = _registration(run_id, f"producer-{run_id}")
    return TelemetryModule(
        {
            "registration": registration,
            "spool_path": str(spool_path),
            "heartbeat_seconds": 60,
            "development_collector_url": DEVELOPMENT_COLLECTOR,
        },
        ModuleContext(os.getpid()),
    )


def test_the_module_holds_its_lease_from_initialization_until_close(tmp_path):
    spool_path = tmp_path / "events.sqlite3"
    module = _module(spool_path, "run-own")
    leases = ProducerLeases.beside(spool_path)
    run = (module.configuration["registration"]["run_id"], "producer-run-own")

    module.initialize()
    # The started event exists, and so does the lease that guards it.
    assert module.spool.run_has_deliverable(*run)
    assert leases.try_acquire(*run, create=False) is None

    module.close(time.monotonic())
    lease = leases.try_acquire(*run, create=False)
    assert lease is not None
    lease.release()


def _spool_runs(spool_path: Path) -> dict[Run, int]:
    """Each run in the spool, with its number of queued events."""
    if not spool_path.exists():
        return {}
    engine = create_spool_engine(spool_path)
    try:
        with Session(engine) as session:
            return {
                (run.run_id, run.producer_id): len(run.events)
                for run in session.scalars(select(TelemetryRunRecord))
            }
    finally:
        engine.dispose()


@pytest.mark.parametrize("obstacle", ["locks_refused", "lease_held"])
def test_a_module_that_cannot_take_its_lease_does_not_start(
    tmp_path, monkeypatch, capsys, obstacle
):
    spool_path = tmp_path / "events.sqlite3"
    run = ("run-own", "producer-run-own")
    monkeypatch.setattr(collector_module, "OWN_LEASE_TIMEOUT_SECONDS", 0.05)
    module = _module(spool_path, "run-own")
    with monkeypatch.context() as patch:
        if obstacle == "locks_refused":
            _refuse_locks(patch, None)
            holder = None
        else:
            # An adopter is still delivering an earlier run with these ids.
            holder = ProducerLeases.beside(spool_path).try_acquire(*run, create=True)
            assert holder is not None
        with pytest.raises(OwnLeaseUnavailableError):
            module.initialize()
        module.close(time.monotonic())
    assert module.delivery is None
    assert capsys.readouterr().err.strip() == OWN_LEASE_UNAVAILABLE_MESSAGE
    assert run not in _spool_runs(spool_path)
    if holder is not None:
        holder.release()

    # With the obstacle gone, the same service starts.
    module = _module(spool_path, "run-own")
    module.initialize()
    module.close(time.monotonic())
    assert _spool_runs(spool_path)[run] == 1
    assert capsys.readouterr().err == ""


def test_a_contested_run_stays_pending_and_unchanged(host, monkeypatch):
    live = host.start(MEMBER + "alice", "run-own", "producer-run-own")
    host.emit(live)
    before = live.spool.last_updated(*live.run)
    monkeypatch.setattr(collector_module, "OWN_LEASE_TIMEOUT_SECONDS", 0.05)
    contender = _module(host.spool_path, live.run[0])
    with pytest.raises(OwnLeaseUnavailableError):
        contender.initialize()
    contender.close(time.monotonic() + 1)
    assert host.states()[live.run] == ("pending", None)
    assert live.spool.last_updated(*live.run) == before
    assert [e["event_id"] for e in live.spool.batch(*live.run)] == live.appended
    assert host.flush(live)


@pytest.fixture
def local_socket_directory(tmp_path, monkeypatch):
    # Keep the sockets inside this test's directory, with short relative
    # paths so a long checkout path fits on macOS.
    monkeypatch.chdir(tmp_path)

    def directory(*, prefix, **kwargs):
        return Path(tempfile.mkdtemp(prefix=prefix, dir=".")).name

    monkeypatch.setattr(launcher, "tempfile", SimpleNamespace(mkdtemp=directory))


@pytest.mark.usefixtures("local_socket_directory")
def test_a_real_service_whose_lease_is_held_does_not_start(tmp_path, capfd):
    spool_path = tmp_path / "events.sqlite3"
    run = TelemetryRun("run-held", "US", "test-pipeline", producer_id="producer-held")
    holder = ProducerLeases.beside(spool_path).try_acquire(
        run.run_id, run.producer_id, create=True
    )
    assert holder is not None
    common = {
        "spool_path": spool_path,
        "development_collector_url": DEVELOPMENT_COLLECTOR,
        "heartbeat_seconds": 60,
        "startup_timeout_seconds": 60,
    }
    try:
        blocked = LocalTelemetryEmitter.start(run=run, **common)
        assert not blocked.available
        assert OWN_LEASE_UNAVAILABLE_MESSAGE in capfd.readouterr().err
        assert (run.run_id, run.producer_id) not in _spool_runs(spool_path)
    finally:
        holder.release()

    started = LocalTelemetryEmitter.start(run=run, **common)
    try:
        assert started.available
        started.complete()
        started._handle.process.wait(timeout=60)
    finally:
        started.close()
    assert _spool_runs(spool_path)[(run.run_id, run.producer_id)] >= 1


def test_a_module_that_fails_to_start_releases_its_lease(tmp_path, monkeypatch):
    spool_path = tmp_path / "events.sqlite3"
    module = _module(spool_path, "run-own")
    run = ("run-own", "producer-run-own")

    def refuse(self, registration):
        message = "disk full"
        raise OSError(message)

    monkeypatch.setattr(EventSpool, "register", refuse)
    with pytest.raises(OSError, match="disk full"):
        module.initialize()

    assert module.delivery is None
    lease = ProducerLeases.beside(spool_path).try_acquire(*run, create=False)
    assert lease is not None
    module.close(time.monotonic())
    lease.release()


def test_shutdown_drain_waits_only_for_its_own_run(host, monkeypatch):
    orphan = host.start(MEMBER + "alice")
    host.emit(orphan)
    host.kill(orphan)
    module = _module(host.spool_path, "run-own")
    module.initialize()
    own = ("run-own", "producer-run-own")
    module.spool.acknowledge([e["event_id"] for e in module.spool.batch(*own)])
    monkeypatch.setattr(
        module.delivery,
        "flush_once",
        mock.Mock(side_effect=AssertionError("unnecessary drain")),
    )
    module.close(time.monotonic() + 5)
    assert host.queued(orphan.run) == 1


def test_shutdown_pass_skips_even_a_claimable_orphan(host, monkeypatch):
    orphan = host.start(MEMBER + "alice")
    host.emit(orphan)
    host.kill(orphan)
    own = ("run-own", "producer-run-own")

    def post(url, payload, token):
        return host.collector.post(own, url, payload, token)

    monkeypatch.setattr(auth, "_http_post", post)
    monkeypatch.setattr(collector_module, "_http_post", post)
    monkeypatch.setenv("HF_TOKEN", MEMBER + "alice")
    module = _module(host.spool_path, own[0])
    module.initialize()
    module.close(time.monotonic() + 5)
    assert host.collector.accepted.keys() == {own}
    assert host.queued(own) == 0
    assert host.queued(orphan.run) == 1
    assert not host.collector.asked(own, "register", orphan.run)


def test_a_pass_periodically_sweeps_free_leases(host):
    leases = ProducerLeases.beside(host.spool_path)
    producer = host.start(MEMBER + "alice")
    host.flush(producer)
    run = ("gone", "p")
    leases.try_acquire(*run, create=True).release()
    host.flush(producer)
    assert leases.exists(*run)
    host.clock += LEASE_SWEEP_INTERVAL_SECONDS
    host.flush(producer)
    assert not leases.exists(*run)
    assert leases.exists(*producer.run)


def test_a_lease_is_exclusive_until_released(tmp_path):
    leases = ProducerLeases(tmp_path / "leases")
    held = leases.hold("run-a", "producer-a", timeout_seconds=1)
    assert held is not None

    assert leases.try_acquire("run-a", "producer-a", create=False) is None
    assert leases.hold("run-a", "producer-a", timeout_seconds=0.05) is None
    with pytest.raises(FileNotFoundError):
        leases.try_acquire("run-b", "producer-b", create=False)

    held.release()
    taken = leases.try_acquire("run-a", "producer-a", create=False)
    assert taken is not None
    taken.release()


def test_sweep_removes_only_free_leases_of_runs_with_nothing_pending(tmp_path):
    leases = ProducerLeases(tmp_path / "leases")
    live = leases.hold("run-live", "p", timeout_seconds=1)
    for run in (("run-orphan", "p"), ("run-done", "p")):
        leases.try_acquire(*run, create=True).release()

    assert leases.sweep(keep={("run-orphan", "p")}) == 1

    assert leases.exists("run-live", "p")
    assert leases.exists("run-orphan", "p")
    assert not leases.exists("run-done", "p")
    live.release()


def test_a_lease_file_replaced_between_open_and_lock_is_not_trusted(
    tmp_path, monkeypatch
):
    leases = ProducerLeases(tmp_path / "leases")
    path = leases.path("run-a", "producer-a")
    real = leases_module.fcntl
    calls: list[int] = []

    def flock(descriptor: int, operation: int) -> None:
        calls.append(descriptor)
        if len(calls) == 1:
            path.unlink()  # a sweeper removes the file between open and lock
        real.flock(descriptor, operation)

    monkeypatch.setattr(
        leases_module,
        "fcntl",
        SimpleNamespace(flock=flock, LOCK_EX=real.LOCK_EX, LOCK_NB=real.LOCK_NB),
    )
    lease = leases.try_acquire("run-a", "producer-a", create=True)

    assert lease is not None
    assert len(calls) == 2
    # The lock is on the file now at the path, so nobody else can take it.
    monkeypatch.setattr(leases_module, "fcntl", real)
    assert leases.try_acquire("run-a", "producer-a", create=False) is None
    lease.release()

    # Without create, a file removed under us reads as no lease at all.
    calls.clear()
    monkeypatch.setattr(
        leases_module,
        "fcntl",
        SimpleNamespace(flock=flock, LOCK_EX=real.LOCK_EX, LOCK_NB=real.LOCK_NB),
    )
    with pytest.raises(FileNotFoundError):
        leases.try_acquire("run-a", "producer-a", create=False)


def test_a_lease_that_cannot_be_checked_is_not_left_locked(tmp_path, monkeypatch):
    leases = ProducerLeases(tmp_path / "leases")
    leases.try_acquire("run-a", "producer-a", create=True).release()

    def unreadable(path, descriptor):
        message = "cannot stat the lease file"
        raise PermissionError(message)

    with monkeypatch.context() as patch:
        patch.setattr(leases_module, "_names_open_file", unreadable)
        with pytest.raises(PermissionError):
            leases.try_acquire("run-a", "producer-a", create=False)

    # The failed attempt closed its descriptor, so the lock went with it.
    lease = leases.try_acquire("run-a", "producer-a", create=False)
    assert lease is not None
    lease.release()


def test_a_killed_service_releases_its_lease(tmp_path):
    leases = ProducerLeases(tmp_path / "leases")
    holder = textwrap.dedent(
        """
        import sys, time
        from microcosm_emitter.telemetry.service.leases import ProducerLeases
        lease = ProducerLeases(sys.argv[1]).hold(
            "run-a", "producer-a", timeout_seconds=5
        )
        print("held" if lease is not None else "missing", flush=True)
        time.sleep(600)
        """
    )
    process = subprocess.Popen(
        [sys.executable, "-c", holder, str(leases.directory)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout.readline().strip() == "held"
        assert leases.try_acquire("run-a", "producer-a", create=False) is None

        process.send_signal(signal.SIGKILL)
        process.wait(timeout=30)

        lease = leases.try_acquire("run-a", "producer-a", create=False)
        assert lease is not None
        lease.release()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        process.stdout.close()


def _run_states(spool_path: Path) -> dict[str, str]:
    """Each run's local-only reason, or its upload state while it has none."""
    engine = create_spool_engine(spool_path)
    try:
        with Session(engine) as session:
            return {
                run.run_id: run.local_only_reason or run.upload_state
                for run in session.scalars(select(TelemetryRunRecord))
            }
    finally:
        engine.dispose()


@pytest.mark.usefixtures("local_socket_directory")
def test_two_real_services_on_one_spool_leave_each_others_runs_alone(
    tmp_path, monkeypatch
):
    release = threading.Event()
    received: dict[str, list[dict[str, Any]]] = {}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length))
            if self.path.endswith("/exchange"):
                release.wait(timeout=30)
                status = 200
                body = {
                    "access_token": "collector-token",
                    "expires_in": SESSION_SECONDS,
                }
            elif self.path == "/v1/runs":
                status, body = 201, {"registered": True}
            else:
                with lock:
                    received.setdefault(payload["events"][0]["run_id"], []).extend(
                        payload["events"]
                    )
                status = 202
                body = {"accepted": len(payload["events"]), "duplicates": 0}
            encoded = json.dumps(body).encode()
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)
            except OSError:
                pass  # the service gave up waiting and retries

        def log_message(self, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    spool_path = tmp_path / "shared.sqlite3"
    common = {
        "development_collector_url": f"http://127.0.0.1:{server.server_port}",
        "spool_path": spool_path,
        "heartbeat_seconds": 60,
        "startup_timeout_seconds": 60,
    }
    builds: list[LocalTelemetryEmitter] = []
    try:
        monkeypatch.setenv("HF_TOKEN", "hf-build-a-token")
        builds.append(
            LocalTelemetryEmitter.start(
                run=TelemetryRun("build-a", "US", "test-pipeline"), **common
            )
        )
        monkeypatch.delenv("HF_TOKEN")
        builds.append(
            LocalTelemetryEmitter.start(
                run=TelemetryRun("build-b", "US", "test-pipeline"), **common
            )
        )
        build_a, build_b = builds
        assert build_a.available
        assert build_b.available
        build_a.stage("compile", message="Started.")
        build_b.stage("compile", message="Started.")
        # B's first delivery pass, which meets A's queued run too, makes B's own
        # run local-only. Leave time for another pass, then let A deliver.
        deadline = time.monotonic() + 60
        while _run_states(spool_path).get("build-b") != LOCAL_ONLY_MISSING_CREDENTIAL:
            assert time.monotonic() < deadline, "build B's worker never ran"
            time.sleep(0.1)
        time.sleep(1.5)
        release.set()
        build_a.complete()
        build_b.complete()
        for build in builds:
            build._handle.process.wait(timeout=60)
    finally:
        release.set()
        for build in builds:
            build.close()
            process = build._handle.process if build._handle is not None else None
            if process is not None and process.poll() is None:
                process.kill()
                process.wait(timeout=30)
        server.shutdown()
        server_thread.join(timeout=5)
        server.server_close()

    # Before the fix, B's pass made A's run local-only (the e7 bug).
    assert _run_states(spool_path) == {
        "build-a": "pending",
        "build-b": LOCAL_ONLY_MISSING_CREDENTIAL,
    }
    assert "build-b" not in received, [
        (e["sequence"], e["message"]) for e in received["build-b"]
    ]
    events = sorted(received["build-a"], key=lambda event: event["sequence"])
    assert [e["sequence"] for e in events] == list(range(1, len(events) + 1))
    assert events[-1]["message"] == BUILD_COMPLETED_MESSAGE


def _label_paths(host: Host) -> None:
    """Report which delivery paths a generated scenario reached."""
    for caller, kind, about, status in host.collector.requests:
        if about is not None and about != caller:
            event(f"adopted orphan: {kind} {status}")
    for caller, run, reason, *_ in host.local_only:
        event(f"{'own' if caller == run else 'adopted'} run local-only: {reason}")


PRODUCER = st.integers(0, 7)
# A new build: its login, and whether it reuses an earlier build's run id.
BUILD = st.tuples(st.sampled_from(CREDENTIALS), st.integers(0, 3))
OPERATIONS = st.lists(
    st.one_of(
        st.tuples(st.just("start"), BUILD),
        st.tuples(st.just("emit"), PRODUCER, st.integers(1, 3)),
        # Flushes are what decide runs' fates, so they come up most often.
        st.tuples(st.just("flush"), PRODUCER),
        st.tuples(st.just("flush"), PRODUCER),
        st.tuples(st.just("flush"), PRODUCER),
        st.tuples(st.just("kill"), PRODUCER),
        st.tuples(st.just("exit"), PRODUCER),
        st.tuples(st.just("login"), PRODUCER, st.sampled_from(CREDENTIALS)),
        # One service flushes while another's request is in flight, and may
        # then exit: the first service's list of pending runs goes stale.
        st.tuples(st.just("interleave"), PRODUCER, PRODUCER, st.booleans()),
    ),
    max_size=30,
)


def _start_build(host: Host, build: tuple[str | None, int]) -> Producer:
    credential, reuse = build
    shared = (
        host.producers[(reuse - 1) % len(host.producers)].run[0]
        if reuse and host.producers
        else None
    )
    return host.start(credential, run_id=shared)


def _operate(host, operation):
    kind = operation[0]
    if kind == "start":
        host.emit(_start_build(host, operation[1]))
        return
    live = [producer for producer in host.producers if producer.alive]
    if not live:
        return
    producer = live[operation[1] % len(live)]
    if kind == "emit":
        host.emit(producer, operation[2])
    elif kind == "flush":
        host.flush(producer)
    elif kind == "kill":
        host.kill(producer)
    elif kind == "exit":
        host.exit(producer)
    elif kind == "login":
        producer.credential = operation[2]
    elif kind == "interleave":
        _, _, other_index, exits = operation
        other = live[other_index % len(live)]
        if other is not producer:
            host.collector.during_next_request = lambda: _interrupt(host, other, exits)
        host.flush(producer)
        host.collector.during_next_request = None


def _interrupt(host, other, exits):
    host.flush(other)
    if exits:
        host.kill(other)


def _rescue_pending_runs(host, logins):
    # The next two services first try arbitrary logins, then Alice's and Bob's.
    # Once their original sessions expire every owner can reach the collector.
    for producer in host.producers:
        if producer.alive:
            host.kill(producer)
    before = host.states()
    pending = [p for p in host.producers if before[p.run][0] == "pending"]
    rescuers = [host.start(login) for login in logins]
    for rescuer in rescuers:
        host.flush(rescuer)
    _assert_own_credential_only(host)
    for rescuer, user in zip(rescuers, ("alice", "bob"), strict=True):
        rescuer.credential = MEMBER + user
    host.clock += SESSION_SECONDS
    for _ in range(3):
        for rescuer in rescuers:
            host.flush(rescuer)
    after = host.states()
    for producer in pending:
        run = producer.run
        if run[0] in host.collector.conflicted_run_ids:
            assert after[run] == ("local_only", LOCAL_ONLY_REJECTED_REGISTRATION)
        elif run[0] in host.collector.rejected_run_ids:
            assert after[run] == ("local_only", LOCAL_ONLY_REJECTED_EVENTS)
        else:
            assert after[run] == ("pending", None)
            assert host.queued(run) == 0
            assert host.collector.accepted[run] == set(producer.appended)


@settings(max_examples=50, deadline=None, database=None)
@given(
    builds=st.lists(BUILD, min_size=2, max_size=4),
    operations=OPERATIONS,
    refusals=st.tuples(st.sets(PRODUCER, max_size=2), st.sets(PRODUCER, max_size=2)),
    # The logins the two last services start under, before Alice's and Bob's.
    rescue_logins=st.tuples(st.sampled_from(CREDENTIALS), st.sampled_from(CREDENTIALS)),
)
# Shrunk in Microcosm from a 1,500-example run against a delivery that trusted
# its listed runs: B makes its own run local-only and exits while A's exchange
# is in flight, and A then uploaded B's run.
@example(
    builds=[(MEMBER + "alice", 0), (None, 0)],
    operations=[("interleave", 0, 1, True)],
    refusals=(set(), set()),
    rescue_logins=(MEMBER + "alice", MEMBER + "bob"),
)
# From review: a service refused for every pending run, whose own run is not
# pending either, never read its login again, so a new login went unseen.
@example(
    builds=[(MEMBER + "alice", 0), (MEMBER + "alice", 0)],
    operations=[],
    refusals=(set(), set()),
    rescue_logins=(OUTSIDER, EXPIRED),
)
def test_no_service_decides_another_producers_run_from_its_own_credential(
    tmp_path_factory, builds, operations, refusals, rescue_logins
):
    rejected, conflicted = refusals
    collector = FakeCollector(
        {f"run-{index}" for index in rejected},
        {f"run-{index}" for index in conflicted},
    )
    with closing(Host(tmp_path_factory.mktemp("foreign"), collector)) as host:
        for build in builds:
            host.emit(_start_build(host, build))
        for operation in operations:
            _operate(host, operation)
            _assert_own_credential_only(host)
        _rescue_pending_runs(host, rescue_logins)
        _label_paths(host)
        _assert_own_credential_only(host)
