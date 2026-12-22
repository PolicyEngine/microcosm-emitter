"""Builds that share one event queue file decide only their own runs."""

import contextlib
import os
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from sqlalchemy.orm import Session

from microcosm_emitter.core.auth import SessionCredential, UnreadableLoginError
from microcosm_emitter.core.models import TelemetryRunRecord
from microcosm_emitter.host.client import SocketClient
from microcosm_emitter.host.contracts import ModuleContext
from microcosm_emitter.host.runtime import ServiceRuntime
from microcosm_emitter.telemetry.client import TelemetryRun
from microcosm_emitter.telemetry.service import collector as collector_module
from microcosm_emitter.telemetry.service import module as module_module
from microcosm_emitter.telemetry.service.collector import CollectorDelivery
from microcosm_emitter.telemetry.service.module import TelemetryModule
from microcosm_emitter.telemetry.service.spool import EventSpool

COLLECTOR_URL = "http://127.0.0.1:1"


class Collector:
    """The collector's ownership rules, in memory.

    The user who registers a run first owns it. Only the owner may add
    producers or events, and only for a registered producer.
    """

    def __init__(self) -> None:
        self.owners: dict[str, str] = {}
        self.producers: set[tuple[str, str]] = set()
        self.events: dict[str, tuple[str, str]] = {}
        #: Each request, as (user, path).
        self.requests: list[tuple[str, str]] = []
        #: A status that replaces the answer to every request, or an error.
        self.outage: int | Exception | None = None
        #: Producers whose events the collector answers with a given status.
        self.refused_events: dict[str, int] = {}

    def post(self, url, payload, token, *, timeout=5.0):
        path = url.removeprefix(COLLECTOR_URL)
        self.requests.append((token, path))
        if isinstance(self.outage, Exception):
            raise self.outage
        if self.outage is not None:
            return self.outage, {}
        if path == "/v1/runs":
            return self._register(payload, token), {}
        return self._append(path.split("/")[3], payload["events"], token), {}

    def _register(self, registration, user) -> int:
        run_id = registration["run_id"]
        if self.owners.setdefault(run_id, user) != user:
            return 403
        self.producers.add((run_id, registration["producer_id"]))
        return 201

    def requests_for(self, run_id: str) -> int:
        """Return how many events requests named ``run_id``."""
        return [path for _, path in self.requests].count(f"/v1/runs/{run_id}/events")

    def _append(self, run_id, events, user) -> int:
        if run_id not in self.owners:
            return 404
        if self.owners[run_id] != user:
            return 403
        for event in events:
            if (run_id, event["producer_id"]) not in self.producers:
                return 403
            if event["producer_id"] in self.refused_events:
                return self.refused_events[event["producer_id"]]
        for event in events:
            self.events[event["event_id"]] = (run_id, event["producer_id"])
        return 202


class Login:
    """A collector session whose Hugging Face user, or answer, a test sets.

    ``answer`` is ``ok``, a session answer without a token, or ``unreadable``.
    """

    def __init__(self, user: str, answer: str = "ok") -> None:
        self.user = user
        self.answer = answer
        self.reads = 0
        self.invalidations = 0

    def credential(self) -> SessionCredential:
        self.reads += 1
        if self.answer == "unreadable":
            error_type = "PermissionError"
            raise UnreadableLoginError(error_type)
        if self.answer != "ok":
            return SessionCredential(self.answer)
        return SessionCredential("ok", self.user)

    def invalidate(self) -> None:
        """Count the call: the login's next answer is the test's."""
        self.invalidations += 1


def registration(run_id: str, producer_id: str = "producer") -> dict[str, object]:
    return TelemetryRun(run_id, "US", "test", producer_id=producer_id).as_registration()


def append(spool: EventSpool, run: dict[str, object]) -> str:
    return spool.append(run, {"event_type": "run", "status": "started"})["event_id"]


def service(spool, run, login) -> CollectorDelivery:
    """Register ``run`` in the queue with one event and return its delivery."""
    spool.register(run)
    append(spool, run)
    return CollectorDelivery(
        spool, run, development_collector_url=COLLECTOR_URL, session=login
    )


def flush(delivery: CollectorDelivery) -> bool:
    """Make a tick's calls in its order; return whether any batch was accepted."""
    other_accepted = delivery.flush_another_run()
    return delivery.flush_own_run() or other_accepted


def row(spool: EventSpool, run: dict[str, object]) -> tuple[object, ...]:
    """Return everything the queue stores about ``run`` but its events."""
    with Session(spool._engine) as session:
        record = session.get(TelemetryRunRecord, (run["run_id"], run["producer_id"]))
        return (
            record.registration,
            record.upload_state,
            record.local_only_reason,
            record.next_sequence,
            record.updated_at,
        )


def queued(spool: EventSpool, run: dict[str, object]) -> list[str]:
    return [
        event["event_id"] for event in spool.batch(run["run_id"], run["producer_id"])
    ]


@pytest.fixture
def collector(monkeypatch) -> Collector:
    fake = Collector()
    monkeypatch.setattr(collector_module, "_http_post", fake.post)
    return fake


@pytest.fixture
def clock(monkeypatch) -> list[float]:
    now = [100.0]
    monkeypatch.setattr(collector_module.time, "monotonic", lambda: now[0])
    return now


@pytest.fixture
def spool(tmp_path):
    queue = EventSpool(tmp_path / "events.sqlite3")
    yield queue
    queue.close()


@pytest.mark.parametrize("answer", ["missing", "rejected", "unsendable", "unreadable"])
def test_an_unusable_login_leaves_other_builds_runs_unchanged(
    spool, collector, clock, answer
) -> None:
    other = registration("run-other")
    spool.register(other)
    append(spool, other)
    before = row(spool, other), queued(spool, other)
    own = registration("run-own")
    login = Login("alice", answer)
    delivery = service(spool, own, login)

    for _ in range(3):
        assert not flush(delivery)

    assert (row(spool, other), queued(spool, other)) == before
    assert row(spool, own)[1] == ("pending" if answer == "unreadable" else "local_only")
    assert collector.requests == []
    # The login is not asked again on behalf of the other run.
    assert login.reads == 1


def test_another_builds_run_is_never_registered(spool, collector) -> None:
    other = registration("run-other")
    spool.register(other)
    append(spool, other)
    before = row(spool, other), queued(spool, other)
    delivery = service(spool, registration("run-own"), Login("alice"))

    assert flush(delivery)
    for _ in range(3):
        flush(delivery)

    assert collector.owners == {"run-own": "alice"}
    assert (row(spool, other), queued(spool, other)) == before
    # The collector did not know the run, so this service asked only once.
    assert collector.requests.count(("alice", "/v1/runs/run-other/events")) == 1

    # Its own build then registers it under its own login.
    theirs = CollectorDelivery(
        spool, other, development_collector_url=COLLECTOR_URL, session=Login("bob")
    )
    assert theirs.flush_own_run()
    assert collector.owners["run-other"] == "bob"
    assert queued(spool, other) == []


def test_a_registered_run_left_by_an_earlier_build_is_delivered(
    spool, collector
) -> None:
    earlier = registration("run-earlier")
    assert service(spool, earlier, Login("alice")).flush_own_run()
    left = [append(spool, earlier) for _ in range(150)]
    spool.record_pending_reason("run-earlier", "producer", "collector_token_expired")
    before = row(spool, earlier)
    delivery = service(spool, registration("run-own"), Login("alice"))

    assert flush(delivery)  # This service's own run.
    assert queued(spool, earlier) == left[:100]  # As many as one batch reads.
    # Then one batch of at most 100 events a pass.
    flush(delivery)
    assert queued(spool, earlier) == left[100:]
    flush(delivery)

    assert queued(spool, earlier) == []
    assert set(left) <= collector.events.keys()
    # The reason it waited is its own service's to record and to clear.
    assert row(spool, earlier) == before


def test_another_users_run_stays_pending_for_its_owner(spool, collector) -> None:
    earlier = registration("run-earlier")
    owner = service(spool, earlier, Login("bob"))
    assert owner.flush_own_run()
    left = append(spool, earlier)
    before = row(spool, earlier)
    delivery = service(spool, registration("run-own"), Login("alice"))

    for _ in range(3):
        flush(delivery)

    assert row(spool, earlier) == before
    assert queued(spool, earlier) == [left]
    assert owner.flush_own_run()
    assert queued(spool, earlier) == []


@pytest.mark.parametrize("status", [400, 403, 404, 409, 413, 422])
def test_a_refused_run_does_not_hold_back_the_next_one(
    spool, collector, status
) -> None:
    refused, accepted = (
        registration("run-refused", "refused"),
        registration("run-accepted"),
    )
    for run in (refused, accepted):
        assert service(spool, run, Login("alice")).flush_own_run()
    append(spool, refused)
    spool.record_pending_reason("run-refused", "refused", "collector_token_expired")
    append(spool, accepted)  # So the refused run has been idle longer.
    collector.refused_events["refused"] = status
    before = row(spool, refused), queued(spool, refused)
    delivery = service(spool, registration("run-own"), Login("alice"))
    assert flush(delivery)
    collector.requests.clear()

    flush(delivery)
    assert collector.requests == [("alice", "/v1/runs/run-refused/events")]
    for _ in range(3):
        flush(delivery)

    assert queued(spool, accepted) == []
    assert (row(spool, refused), queued(spool, refused)) == before
    assert collector.requests.count(("alice", "/v1/runs/run-refused/events")) == 1


@pytest.mark.parametrize("status", [401, 408, 429, 503])
def test_a_failure_for_another_run_never_delays_this_one(
    spool, collector, clock, status
) -> None:
    other = registration("run-other", "failing")
    assert service(spool, other, Login("alice")).flush_own_run()
    append(spool, other)
    collector.refused_events["failing"] = status
    spool.record_pending_reason("run-other", "failing", "collector_token_expired")
    before = row(spool, other), queued(spool, other)
    own = registration("run-own")
    login = Login("alice")
    delivery = service(spool, own, login)
    collector.requests.clear()

    assert flush(delivery)
    assert not flush(delivery)
    assert collector.requests_for("run-other") == 1
    assert (row(spool, other), queued(spool, other)) == before
    # A 401 refuses the token, so the next request needs a new one.
    assert login.invalidations == (1 if status == 401 else 0)
    append(spool, own)
    assert flush(delivery)  # This run is not in the other's backoff.
    assert not flush(delivery)  # The other run is, with nothing else to send.
    assert collector.requests_for("run-other") == 1
    assert queued(spool, own) == []

    clock[0] += 100.0
    collector.refused_events.clear()
    assert flush(delivery)
    assert queued(spool, other) == []


@pytest.mark.parametrize("status", [401, 408, 429, 500])
def test_a_run_that_keeps_failing_does_not_hold_back_the_rest(
    spool, collector, clock, status
) -> None:
    failing, others = (
        registration("run-failing", "failing"),
        [registration("run-second"), registration("run-third")],
    )
    for run in (failing, *others):
        assert service(spool, run, Login("alice")).flush_own_run()
        append(spool, run)
    collector.refused_events["failing"] = status
    delivery = service(spool, registration("run-own"), Login("alice"))
    assert flush(delivery)

    sent = []
    for _ in range(5):
        clock[0] += 100.0
        before = len(collector.requests)
        flush(delivery)
        sent.append([path for _, path in collector.requests[before:]])
        # A pass sends one other run's batch at most.
        assert len(sent[-1]) <= 1

    # The failing run is tried first, and again only after the others.
    failing_path = "/v1/runs/run-failing/events"
    assert sent[0] == sent[3] == [failing_path]
    assert queued(spool, others[0]) == queued(spool, others[1]) == []
    assert len(queued(spool, failing)) == 1


@pytest.mark.parametrize("run_id", ["données", "run with spaces", "a/../b", "a?b#c"])
def test_a_run_id_the_collector_cannot_know_is_refused_like_any_other(
    spool, monkeypatch, run_id
) -> None:
    paths: list[str] = []

    def post(url, payload, token, *, timeout=5.0):
        # What http.client needs of a request target.
        assert url.isascii()
        assert not set(url) & set(" ?#")
        paths.append(url.removeprefix(COLLECTOR_URL))
        return (201 if url.endswith("/v1/runs") else 202 if "own" in url else 404), {}

    monkeypatch.setattr(collector_module, "_http_post", post)
    left = registration("placeholder") | {"run_id": run_id}
    spool.register(left)
    append(spool, left)
    delivery = service(spool, registration("a:run-own"), Login("alice"))

    for _ in range(3):
        flush(delivery)

    assert len(paths) == 3
    assert paths[:2] == ["/v1/runs", "/v1/runs/a:run-own/events"]
    assert paths[2].count("/") == 4
    assert len(queued(spool, left)) == 1


def test_other_runs_wait_while_this_run_has_events(spool, collector) -> None:
    other = registration("run-other")
    assert service(spool, other, Login("alice")).flush_own_run()
    left = append(spool, other)  # So this run has been idle the longest.
    own = registration("run-own")
    delivery = service(spool, own, Login("alice"))
    waiting = [*queued(spool, own), *(append(spool, own) for _ in range(149))]

    assert flush(delivery)
    assert queued(spool, own) == waiting[100:]
    assert flush(delivery)
    assert queued(spool, own) == []
    assert queued(spool, other) == [left]

    assert flush(delivery)
    assert queued(spool, other) == []


def test_this_runs_new_event_is_never_sent_as_another_runs(spool, collector) -> None:
    own = registration("run-own")
    delivery = service(spool, own, Login("alice"))
    assert flush(delivery)
    collector.requests.clear()
    has_deliverable = spool.has_deliverable

    def answer_just_before_an_event(*run: str) -> bool:
        answer = has_deliverable(*run)
        append(spool, own)  # The build's request thread writes at any moment.
        return answer

    with patch.object(spool, "has_deliverable", answer_just_before_an_event):
        assert not delivery.flush_another_run()

    assert collector.requests == []
    assert delivery.flush_own_run()


def test_a_token_about_to_expire_goes_to_this_runs_events(spool, collector) -> None:
    other, own = registration("run-other"), registration("run-own")
    assert service(spool, other, Login("alice")).flush_own_run()
    login = Login("alice")
    delivery = service(spool, own, login)
    assert flush(delivery)
    left = append(spool, other)
    append(spool, own)

    def credential_for_one_request() -> SessionCredential:
        login.answer, answer = "token_expired", login.answer
        return SessionCredential(answer, "alice" if answer == "ok" else None)

    with patch.object(login, "credential", credential_for_one_request):
        assert flush(delivery)
        assert not flush(delivery)

    assert queued(spool, own) == []
    assert queued(spool, other) == [left]


@pytest.mark.parametrize("moment", ["pending_runs", "credential", "batch"])
def test_an_event_saved_before_another_runs_upload_goes_first(
    spool, collector, moment
) -> None:
    others = [registration("run-first"), registration("run-second")]
    for run in others:
        assert service(spool, run, Login("alice")).flush_own_run()
    own, login = registration("run-own"), Login("alice")
    delivery = service(spool, own, login)
    assert flush(delivery)
    for run in others:
        append(spool, run)
    collector.requests.clear()
    step = login if moment == "credential" else spool
    take_step = getattr(step, moment)

    def save_an_event_first(*arguments, **options):
        append(spool, own)  # The build's request thread writes at any moment.
        return take_step(*arguments, **options)

    with patch.object(step, moment, save_an_event_first):
        assert not delivery.flush_another_run()
    assert collector.requests == []

    assert delivery.flush_own_run()
    # The run that gave way is still the next one.
    for _ in others:
        assert flush(delivery)
    assert [path.split("/")[3] for _, path in collector.requests] == [
        "run-own",
        "run-first",
        "run-second",
    ]


def test_other_runs_wait_for_this_runs_retry_delay(spool, collector, clock) -> None:
    other, own = registration("run-other"), registration("run-own")
    others_service = service(spool, other, Login("alice"))
    assert others_service.flush_own_run()
    delivery = service(spool, own, Login("alice"))
    assert flush(delivery)
    append(spool, own)
    collector.outage = 429
    for _ in range(2):
        clock[0] += 100.0
        assert not flush(delivery)
    collector.outage = None
    # Another build's service delivers this run's event before the retry is due.
    assert others_service.flush_another_run()
    assert queued(spool, own) == []
    left = append(spool, other)
    collector.requests.clear()

    assert not flush(delivery)
    assert collector.requests == []
    clock[0] += 100.0
    assert flush(delivery)
    assert left in collector.events


@pytest.mark.parametrize("answer", ["ok", "unavailable"])
def test_a_repaired_login_clears_the_reason_even_if_another_run_goes_next(
    spool, collector, clock, answer
) -> None:
    other, own = registration("run-other"), registration("run-own")
    others_service = service(spool, other, Login("alice"))
    assert others_service.flush_own_run()
    login = Login("alice")
    delivery = service(spool, own, login)
    assert flush(delivery)
    append(spool, own)
    login.answer = "unreadable"
    assert not flush(delivery)
    assert row(spool, own)[2] == "huggingface_login_unreadable"
    assert delivery.waiting_for_credential
    # Another build's service delivers this run's event.
    assert others_service.flush_another_run()
    append(spool, other)

    login.answer = answer
    clock[0] += 100.0
    assert delivery.flush_another_run() == (answer == "ok")

    assert row(spool, own)[2] is None
    assert not delivery.waiting_for_credential


def test_an_outage_costs_one_request_a_pass(spool, collector, clock) -> None:
    """An event saved during another run's upload makes it two, tested below."""
    other, own = registration("run-other"), registration("run-own")
    assert service(spool, other, Login("alice")).flush_own_run()
    delivery = service(spool, own, Login("alice"))
    assert flush(delivery)
    append(spool, other)
    collector.outage = OSError("synthetic outage")
    collector.requests.clear()

    for _ in range(3):
        assert not flush(delivery)
    assert collector.requests == [("alice", "/v1/runs/run-other/events")]

    append(spool, own)  # This run doesn't wait for the other's delay.
    clock[0] += 100.0
    collector.requests.clear()
    for _ in range(3):
        assert not flush(delivery)
    assert collector.requests == [("alice", "/v1/runs/run-own/events")]

    collector.outage = None
    clock[0] += 100.0
    assert flush(delivery)
    assert flush(delivery)
    assert queued(spool, own) == queued(spool, other) == []


def test_a_service_whose_run_is_refused_stops_sending_other_runs(
    spool, collector
) -> None:
    other, own = registration("run-other"), registration("run-own", "refused")
    assert service(spool, other, Login("alice")).flush_own_run()
    delivery = service(spool, own, Login("alice"))
    assert delivery.flush_own_run()
    left = append(spool, other)
    append(spool, own)
    collector.refused_events["refused"] = 403

    assert not delivery.flush_own_run()
    assert row(spool, own)[1] == "local_only"
    for _ in range(2):
        assert not delivery.flush_another_run()

    assert queued(spool, other) == [left]
    assert collector.requests_for("run-other") == 1  # Its own service's.


def test_run_keys_do_not_join_run_and_producer_ids(spool, collector) -> None:
    # Joined with a colon, both keys would read "a:b:c".
    own, other = registration("a:b", "c"), registration("a", "b:c")
    assert service(spool, other, Login("alice")).flush_own_run()
    left = append(spool, other)
    delivery = service(spool, own, Login("alice"))

    assert flush(delivery)
    assert flush(delivery)

    assert collector.producers == {("a:b", "c"), ("a", "b:c")}
    assert left in collector.events


@pytest.mark.parametrize("status", [401, 503])
def test_a_run_that_failed_once_is_retried_while_another_stays_busy(
    spool, collector, clock, status
) -> None:
    failed, busy = registration("run-failed", "failing"), registration("run-busy")
    for run in (failed, busy):
        assert service(spool, run, Login("alice")).flush_own_run()
        append(spool, run)
    delivery = service(spool, registration("run-own"), Login("alice"))
    assert flush(delivery)
    collector.refused_events["failing"] = status
    collector.requests.clear()
    assert not flush(delivery)
    assert collector.requests == [("alice", "/v1/runs/run-failed/events")]
    assert len(queued(spool, failed)) == 1
    collector.refused_events.clear()

    for _ in range(2):
        clock[0] += 100.0
        append(spool, busy)
        flush(delivery)

    assert queued(spool, failed) == []


def test_a_failed_login_does_not_cost_a_run_its_turn(spool, collector, clock) -> None:
    refused, waiting = registration("run-refused", "refused"), registration("run-next")
    for run in (refused, waiting):
        assert service(spool, run, Login("alice")).flush_own_run()
        append(spool, run)
    collector.refused_events["refused"] = 401
    login = Login("alice")
    delivery = service(spool, registration("run-own"), login)
    assert flush(delivery)

    # The 401 drops the token, and the next pass fails to get another.
    tried = []
    for answer in ("ok", "unavailable", "ok"):
        clock[0] += 100.0
        login.answer = answer
        collector.requests.clear()
        reads = login.reads
        flush(delivery)
        assert login.reads == reads + 1
        tried.append([path.split("/")[3] for _, path in collector.requests])
        if answer == "unavailable":
            assert not flush(delivery)
            assert login.reads == reads + 1  # Asked again only after a delay.

    assert tried == [["run-refused"], [], ["run-next"]]
    assert queued(spool, waiting) == []


def test_a_run_made_local_only_during_the_login_is_not_sent(
    spool, collector, monkeypatch
) -> None:
    other = registration("run-other")
    assert service(spool, other, Login("alice")).flush_own_run()
    append(spool, other)
    login = Login("alice")
    delivery = service(spool, registration("run-own"), login)
    assert delivery.flush_own_run()
    collector.requests.clear()

    def credential_while_the_owner_loses_its_own() -> SessionCredential:
        spool.make_local_only("run-other", "producer", "missing_credential")
        append(spool, other)
        return SessionCredential("ok", "alice")

    monkeypatch.setattr(login, "credential", credential_while_the_owner_loses_its_own)
    assert not delivery.flush_another_run()

    assert collector.requests == []
    assert len(queued(spool, other)) == 2


@settings(max_examples=60, deadline=None, database=None)
@given(
    passes=st.lists(
        st.tuples(
            st.sampled_from([None, 401, 408, 429, 503, "network"]),
            st.sampled_from(["ok", "ok", "unavailable", "unreadable"]),
            st.sets(st.integers(0, 3)),
        ),
        min_size=8,
        max_size=30,
    )
)
def test_every_run_gets_its_turn(passes) -> None:
    """A waiting run is tried within one turn of each run, whatever fails.

    A pass without a login is nobody's turn. A run refused for good leaves the
    line, which another test covers.
    """
    now = [100.0]
    fake = Collector()
    others = [registration(f"run-{index}") for index in range(4)]
    with (
        tempfile.TemporaryDirectory() as directory,
        patch.object(collector_module, "_http_post", fake.post),
        patch.object(collector_module.time, "monotonic", lambda: now[0]),
        contextlib.closing(EventSpool(Path(directory) / "events.sqlite3")) as spool,
    ):
        for run in others:
            assert service(spool, run, Login("alice")).flush_own_run()
        login = Login("alice")
        delivery = service(spool, registration("run-own"), login)
        assert delivery.flush_own_run()
        waited = dict.fromkeys(range(4), 0)
        for outage, answer, written in passes:
            now[0] += 100.0
            login.answer = answer
            for index in written:
                append(spool, others[index])
            waiting = {index for index in range(4) if queued(spool, others[index])}
            fake.outage = OSError("outage") if outage == "network" else outage
            fake.requests.clear()
            delivery.flush_another_run()
            tried = {path.split("/")[3] for _, path in fake.requests}
            if answer != "ok":
                assert not tried
                continue
            assert len(tried) == min(1, len(waiting))
            for index in range(4):
                missed = index in waiting and f"run-{index}" not in tried
                waited[index] = waited[index] + 1 if missed else 0
                assert waited[index] < len(others)


def telemetry_module(path: Path, run: dict[str, object], monkeypatch):
    monkeypatch.setattr(
        module_module, "shared_session", lambda *_arguments: Login("alice")
    )
    return TelemetryModule(
        {
            "registration": run,
            "spool_path": str(path),
            "development_collector_url": COLLECTOR_URL,
        },
        ModuleContext(os.getpid()),
    )


def test_a_finished_run_sends_no_other_runs_events(
    tmp_path, collector, monkeypatch
) -> None:
    path = tmp_path / "events.sqlite3"
    spool = EventSpool(path)
    other = registration("run-other")
    assert service(spool, other, Login("alice")).flush_own_run()
    module = telemetry_module(path, registration("run-own"), monkeypatch)
    module.initialize()
    try:
        module.tick(time.monotonic())  # Registers this service's run.
        append(spool, other)
        module.tick(time.monotonic())
        assert queued(spool, other) == []

        append(spool, other)
        module.handle_message({"command": "complete"})
        module.tick(time.monotonic())  # Sends this run's last events.
        module.tick(time.monotonic())

        assert len(queued(spool, other)) == 1
        assert queued(spool, registration("run-own")) == []
    finally:
        module.close(time.monotonic())
        spool.close()


@pytest.mark.parametrize("outage", [False, True])
def test_an_event_saved_during_another_runs_upload_follows_it(
    tmp_path, collector, monkeypatch, outage
) -> None:
    path = tmp_path / "events.sqlite3"
    spool = EventSpool(path)
    other, own = registration("run-other"), registration("run-own")
    assert service(spool, other, Login("alice")).flush_own_run()
    module = telemetry_module(path, own, monkeypatch)
    module.initialize()

    def post(url, payload, token, *, timeout=5.0):
        if "run-other" in url:
            append(spool, own)
        return collector.post(url, payload, token, timeout=timeout)

    try:
        module.tick(time.monotonic())  # Registers this service's run.
        assert queued(spool, own) == []
        append(spool, other)
        monkeypatch.setattr(collector_module, "_http_post", post)
        collector.outage = OSError("synthetic outage") if outage else None
        collector.requests.clear()
        module.tick(time.monotonic())

        # So such a pass makes two requests, in an outage too.
        assert [path.split("/")[3] for _, path in collector.requests] == [
            "run-other",
            "run-own",
        ]
        waiting = 1 if outage else 0
        assert len(queued(spool, own)) == len(queued(spool, other)) == waiting
    finally:
        module.close(time.monotonic())
        spool.close()


@pytest.mark.parametrize("finishes", [True, False])
def test_a_host_that_stops_during_this_runs_upload_sends_no_other_run(
    tmp_path, collector, monkeypatch, finishes
) -> None:
    path = tmp_path / "events.sqlite3"
    spool = EventSpool(path)
    other = registration("run-other")
    assert service(spool, other, Login("alice")).flush_own_run()
    append(spool, other)
    collector.requests.clear()
    uploading, release = threading.Event(), threading.Event()

    def post(url, payload, token, *, timeout=5.0):
        if url.endswith("/run-own/events"):
            uploading.set()
            assert release.wait(20)
        return collector.post(url, payload, token)

    monkeypatch.setattr(collector_module, "_http_post", post)
    with tempfile.TemporaryDirectory(prefix="pe-test-", dir="/tmp") as directory:
        runtime = ServiceRuntime(
            Path(directory) / "socket",
            telemetry_module(path, registration("run-own"), monkeypatch),
            is_parent_alive=lambda: True,
            tick_seconds=0.01,
        )
        host = threading.Thread(target=runtime.run)
        host.start()
        try:
            assert uploading.wait(20)
            client = SocketClient(runtime.socket_path, timeout=20)
            if finishes:
                client.send({"command": "complete"})
            client.close()
        finally:
            runtime.stop()
            release.set()
            host.join(timeout=20)
    try:
        assert not host.is_alive()
        assert collector.requests_for("run-other") == 0
        assert len(queued(spool, other)) == 1
        assert queued(spool, registration("run-own")) == []
    finally:
        spool.close()


def test_shutdown_delivers_only_this_run(tmp_path, collector, monkeypatch) -> None:
    path = tmp_path / "events.sqlite3"
    spool = EventSpool(path)
    other = registration("run-other")
    service(spool, other, Login("alice"))
    own = registration("run-own")
    module = telemetry_module(path, own, monkeypatch)
    module.initialize()
    try:
        started = time.monotonic()
        module.close(started + 10)

        # The other run is still pending, and shutdown does not wait for it.
        assert time.monotonic() - started < 8
        assert {path for _, path in collector.requests} == {
            "/v1/runs",
            "/v1/runs/run-own/events",
        }
        assert queued(spool, own) == []
        assert len(queued(spool, other)) == 1
    finally:
        spool.close()


# Run and producer IDs that collide when joined, and one run with two producers.
RUNS = [
    registration("a:b", "c"),
    registration("a", "b:c"),
    registration("shared", "one"),
    registration("shared", "two"),
]
ANSWERS = [
    "ok",
    "ok",
    "missing",
    "rejected",
    "unsendable",
    "unavailable",
    "unreadable",
    "token_expired",
]
SERVICES = st.integers(0, len(RUNS) - 1)
STEPS = st.one_of(
    st.tuples(st.just("append"), SERVICES),
    st.tuples(st.just("flush"), SERVICES),
    st.tuples(st.just("flush"), SERVICES),
    st.tuples(st.just("drain"), SERVICES),
    st.tuples(st.just("restart"), SERVICES),
    st.tuples(st.just("login"), SERVICES, st.sampled_from(ANSWERS)),
    st.tuples(st.just("outage"), st.sampled_from([None, 401, 429, 503, "network"])),
    st.tuples(st.just("refuse"), SERVICES, st.sampled_from([403, 413, 503])),
)


def change(step, spool, fake, logins, services) -> None:
    """Take a step that no delivery makes: an event, a login or a restart."""
    match step:
        case ("append", index):
            append(spool, RUNS[index])
        case ("login", index, answer):
            logins[index].answer = answer
        case ("restart", index):
            services[index] = service(spool, RUNS[index], logins[index])
        case ("outage", outage):
            fake.outage = OSError("outage") if outage == "network" else outage
        case ("refuse", index, status):
            fake.refused_events = {str(RUNS[index]["producer_id"]): status}


def assert_other_runs_kept(before, after, accepted, *, may_send: bool) -> None:
    """Compare other runs, each as (row, queued event IDs), around one delivery."""
    for (stored, events), (now_stored, left) in zip(before, after, strict=True):
        assert now_stored == stored
        assert set(left) <= set(events)
        sent = set(events) - set(left)
        assert sent <= accepted
        _, upload_state, *_ = stored
        assert not sent or (may_send and upload_state == "pending")


@settings(
    max_examples=60,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
@given(
    users=st.lists(
        st.sampled_from(["alice", "bob"]), min_size=len(RUNS), max_size=len(RUNS)
    ),
    steps=st.lists(STEPS, min_size=1, max_size=30),
)
def test_a_service_changes_only_its_own_run(users, steps) -> None:
    """Whatever the logins, answers and order, services keep to their own runs.

    After every delivery by one service, each other run's record is as it was.
    No run loses an event that the collector did not accept, and a local-only
    run loses none. The collector registers a run only for that run's own
    service.
    """
    fake = Collector()
    logins = [Login(user) for user in users]
    now = [100.0]
    with (
        tempfile.TemporaryDirectory() as directory,
        patch.object(collector_module, "_http_post", fake.post),
        patch.object(collector_module.time, "monotonic", lambda: now[0]),
        contextlib.closing(EventSpool(Path(directory) / "events.sqlite3")) as spool,
    ):
        services = [
            service(spool, run, login) for run, login in zip(RUNS, logins, strict=True)
        ]
        for step in steps:
            now[0] += 100.0
            if step[0] not in {"flush", "drain"}:
                change(step, spool, fake, logins, services)
                continue
            action, index = step
            others = [run for run in RUNS if run != RUNS[index]]
            before = [(row(spool, run), queued(spool, run)) for run in others]
            own_events = set(queued(spool, RUNS[index]))
            producers = set(fake.producers)
            if action == "flush":
                flush(services[index])
            else:
                services[index].flush_own_run()
            own = (RUNS[index]["run_id"], RUNS[index]["producer_id"])
            assert fake.producers - producers <= {own}
            assert own_events - set(queued(spool, RUNS[index])) <= fake.events.keys()
            assert_other_runs_kept(
                before,
                [(row(spool, run), queued(spool, run)) for run in others],
                fake.events.keys(),
                may_send=action == "flush",
            )
