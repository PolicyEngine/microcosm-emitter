"""Collector refusals and byte limits on ordered event delivery."""

import json
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlsplit

import pytest
from given_token import given_token_variables, set_variables
from telemetry_events import COLLECTOR_BODY_LIMIT, largest_stage_event

from microcosm_emitter.core.constants import (
    BATCH_SIZE,
    REJECTED_CREDENTIAL_MESSAGE,
    RUN_REGISTRATION_PATH,
    TOKEN_EXCHANGE_PATH,
)
from microcosm_emitter.telemetry.client import TelemetryRun
from microcosm_emitter.telemetry.service import collector
from microcosm_emitter.telemetry.service.collector import CollectorDelivery
from microcosm_emitter.telemetry.service.spool import EventSpool

ORIGIN = "http://127.0.0.1:8080"
RUN = TelemetryRun("run-a", "US", "contract", producer_id="producer-a")
REGISTRATION = RUN.as_registration()
EVENTS_PATH = f"/v1/runs/{RUN.run_id}/events"
SMALL_EVENT = {
    "timestamp": "2026-10-09T00:00:00+00:00",
    "event_type": "stage",
    "stage_id": "compile",
    "status": "progress",
    "message": 'café \U0001f600 \x01 "quoted"',
    "details": {"values": [1.5, None, True]},
}


@pytest.fixture
def spool(tmp_path):
    with closing(EventSpool(tmp_path / "events.sqlite3")) as queue:
        queue.register(REGISTRATION)
        yield queue


@pytest.mark.parametrize(
    ("endpoint", "status"),
    [
        ("exchange", 401),
        ("exchange", 403),
        *[
            (endpoint, status)
            for endpoint in ("registration", "events")
            for status in (400, 403, 404, 409, 413, 422, 499)
        ],
    ],
)
def test_every_refusal_prints_one_warning_about_the_request_refused(
    spool, monkeypatch, capsys, endpoint, status
):
    answers = {
        TOKEN_EXCHANGE_PATH: (200, {"access_token": "synthetic", "expires_in": 3600}),
        RUN_REGISTRATION_PATH: (201, {}),
        EVENTS_PATH: (202, {}),
    }
    paths = {
        "exchange": TOKEN_EXCHANGE_PATH,
        "registration": RUN_REGISTRATION_PATH,
        "events": EVENTS_PATH,
    }
    refused = paths[endpoint]
    answers[refused] = (status, {})
    requests = []

    def post(url, payload, token):
        path = urlsplit(url).path
        requests.append(path)
        return answers[path]

    monkeypatch.setenv("HF_TOKEN", "hf_test_member")
    monkeypatch.setattr(collector, "_http_post", post)
    queued = spool.append(REGISTRATION, SMALL_EVENT)
    delivery = CollectorDelivery(spool, development_collector_url=ORIGIN)
    assert not delivery.flush_once()
    assert not delivery.flush_once()
    assert requests[-1] == refused
    assert requests.count(refused) == 1
    assert requests[0] == TOKEN_EXCHANGE_PATH
    assert not spool.has_deliverable()
    assert spool.batch(RUN.run_id, RUN.producer_id) == [queued]

    warning = capsys.readouterr().err
    assert warning.count("local-only for this run") == 1
    if endpoint == "exchange":
        # The session reports both 401 and 403 as a rejected credential.
        assert warning == REJECTED_CREDENTIAL_MESSAGE + "\n"
        return
    assert f"HTTP {status}" in warning
    assert "credential" not in warning
    assert "organization member" not in warning
    assert "ambient" not in warning
    if status == 403:
        assert f"{endpoint} request" in warning
        assert "user is not authorized for this run" in warning
    elif endpoint == "events" and status == 404:
        assert "could not find the registered run" in warning
        assert "Queued events will stay local" in warning
    else:
        assert f"rejected its {endpoint}" in warning
        assert "will not be retried" in warning


def _body(events):
    """Measure the whole compact JSON independently of the fitting algorithm."""
    return json.dumps({"events": events}, separators=(",", ":")).encode()


@pytest.mark.parametrize(("over", "counts"), [(0, [2]), (1, [1, 1])])
def test_exact_limit_together_and_one_byte_over_apart_on_the_wire(
    spool, monkeypatch, over, counts
):
    first = spool.append(REGISTRATION, SMALL_EVENT)
    # Both sequences are one digit, with equal-length IDs and fixed timestamps.
    second = {**first, "details": {"pad": ""}}
    spare = COLLECTOR_BODY_LIMIT + over - len(_body([first, second]))
    spool.append(REGISTRATION, {**SMALL_EVENT, "details": {"pad": "x" * spare}})
    queued = spool.batch(RUN.run_id, RUN.producer_id)
    assert len(_body(queued)) == COLLECTOR_BODY_LIMIT + over
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = self.headers["Content-Length"]
            body = self.rfile.read(int(length))
            if self.path == EVENTS_PATH:
                received.append((length, body))
                self.send_response(202 if len(body) <= COLLECTOR_BODY_LIMIT else 413)
            else:
                self.send_response(201)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        set_variables(monkeypatch, given_token_variables(origin))
        delivery = CollectorDelivery(spool, development_collector_url=origin)
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            for count in counts:
                assert delivery.flush_once()
                sent, queued = queued[:count], queued[count:]
                assert spool.batch(RUN.run_id, RUN.producer_id) == queued
                expected = _body(sent)
                assert received[-1] == (str(len(expected)), expected)
            assert not delivery.flush_once()
        finally:
            server.shutdown()
            thread.join()
    assert len(received) == len(counts)
    assert not spool.has_pending()


def _record_batches(spool, monkeypatch, *, oversized_status=413):
    batches = []

    def post(url, payload, token):
        if url.endswith(RUN_REGISTRATION_PATH):
            return 201, {}
        assert url.endswith(EVENTS_PATH)
        events = payload["events"]
        batches.append(events)
        if len(_body(events)) > COLLECTOR_BODY_LIMIT:
            return oversized_status, {}
        return 202, {}

    set_variables(monkeypatch, given_token_variables(ORIGIN))
    monkeypatch.setattr(collector, "_http_post", post)
    delivery = CollectorDelivery(spool, development_collector_url=ORIGIN)
    while delivery.flush_once():
        assert len(batches) <= 10, "delivery did not drain the queue"
    assert not delivery.flush_once()
    return batches


@pytest.mark.parametrize(
    ("pattern", "count", "requests"),
    [
        ("m", 100, 1),
        ("é", 100, 2),
        ("\U0001f600", 100, 2),
        ("\U0001f600", 230, 4),
        ("\U0001f600é", 215, 3),
        ("\U0001f600-", 200, 2),
    ],
)
def test_every_request_fits_and_events_arrive_in_order(
    spool, monkeypatch, pattern, count, requests
):
    shapes = [
        SMALL_EVENT if character == "-" else largest_stage_event(character)
        for character in pattern
    ]
    queued = spool.append_many(
        REGISTRATION, [shapes[index % len(shapes)] for index in range(count)]
    )
    batches = _record_batches(spool, monkeypatch)

    assert len(batches) == requests
    start = 0
    for batch in batches:
        assert 0 < len(batch) <= BATCH_SIZE
        assert len(_body(batch)) <= COLLECTOR_BODY_LIMIT
        end = start + len(batch)
        assert batch == queued[start:end]
        if len(batch) < BATCH_SIZE and end < count:
            assert len(_body(queued[start : end + 1])) > COLLECTOR_BODY_LIMIT
        start = end
    assert start == count
    assert not spool.has_pending()


@pytest.mark.parametrize("status", [202, 413])
def test_oversized_event_is_sent_alone(spool, monkeypatch, capsys, status):
    oversized = {**SMALL_EVENT, "details": {"blob": "x" * COLLECTOR_BODY_LIMIT}}
    queued = spool.append_many(
        REGISTRATION, [SMALL_EVENT, oversized, SMALL_EVENT, SMALL_EVENT]
    )
    batches = _record_batches(spool, monkeypatch, oversized_status=status)

    assert [[event["sequence"] for event in batch] for batch in batches] == (
        [[1], [2], [3, 4]] if status == 202 else [[1], [2]]
    )
    assert len(_body(batches[1])) > COLLECTOR_BODY_LIMIT
    assert not spool.has_deliverable()
    warning = capsys.readouterr().err
    if status == 202:
        assert not spool.has_pending()
        assert "local-only" not in warning
    else:
        assert spool.batch(RUN.run_id, RUN.producer_id) == queued[1:]
        assert warning.count("rejected its events (HTTP 413)") == 1
