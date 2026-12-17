"""A second host must leave the live producer's run alone even on startup."""

import json
import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from microcosm_emitter.telemetry.constants import OWN_LEASE_UNAVAILABLE_MESSAGE
from microcosm_emitter.telemetry.service.leases import ProducerLeases
from microcosm_emitter.telemetry.service.spool import EventSpool
from microcosm_emitter_interface import launcher
from microcosm_emitter_interface.client import EmitterClient, RequestFailure
from microcosm_emitter_interface.orrery import OrrerySettings
from microcosm_emitter_interface.staging import HuggingFaceSettings
from microcosm_emitter_interface.telemetry import TelemetryRun, TelemetrySettings
from microcosm_emitter_interface.transport import LocalEmitterError

COMMAND = Path(sys.executable).with_name("microcosm-emitter")
RUN = TelemetryRun("private-run", "UK", "second-build", producer_id="private-producer")
TELEMETRY = TelemetrySettings(run=RUN, development_collector_url="http://127.0.0.1:1")
STARTUP_FAILURE = "Service startup failed (startup_failure)."


@pytest.fixture
def contested_spool(tmp_path, monkeypatch):
    # Relative socket paths stay within macOS's length limit, even in a deep
    # checkout. The child inherits the test's private working directory.
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "events.sqlite3"
    lease = ProducerLeases.beside(path).try_acquire(
        RUN.run_id, RUN.producer_id, create=True
    )
    assert lease is not None
    with lease, closing(EventSpool(path)) as spool:
        registration = {**RUN.as_registration(), "pipeline": "first-build"}
        spool.register(registration)
        event = spool.append(registration, {"event_type": "run", "status": "started"})
        updated = spool.last_updated(RUN.run_id, RUN.producer_id)
        yield path
        # Refreshing the registration, appending, delivering and making the
        # run local-only would each leave a different trace here.
        assert spool.pending_runs() == [registration]
        assert spool.batch(RUN.run_id, RUN.producer_id) == [event]
        assert spool.last_updated(RUN.run_id, RUN.producer_id) == updated


def test_combined_host_serves_hugging_face_without_telemetry(
    contested_spool, monkeypatch, capfd
):
    Path("runtime").mkdir()
    monkeypatch.setattr(
        launcher, "tempfile", SimpleNamespace(mkdtemp=lambda **kwargs: "runtime")
    )
    client = EmitterClient.start(
        telemetry=TELEMETRY,
        orrery=OrrerySettings(),
        hugging_face=HuggingFaceSettings(),
        spool_path=contested_spool,
        command=COMMAND,
        startup_timeout=60,
    )
    assert client.available, client.startup_error
    try:
        assert client.modules == {"huggingface"}
        assert client._process.description["skipped_modules"] == ["orrery", "telemetry"]
        assert not client.telemetry.complete()
        assert client.last_failure == RequestFailure("telemetry", "emitter_unavailable")
        with pytest.raises(LocalEmitterError, match="refused"):
            client._process.transport.send("telemetry", {"command": "complete"})
        receipt = client.run_files_receipt("test/staging", RUN.run_id)
        assert receipt["status"] == "recorded"
    finally:
        client.close()
    assert client._process.process.wait(timeout=60) == 0
    assert capfd.readouterr().err.splitlines() == [OWN_LEASE_UNAVAILABLE_MESSAGE]


def _failed_start(modules, *options):
    result = subprocess.run(
        [
            COMMAND,
            "host",
            "--socket",
            "service.sock",
            "--parent-pid",
            str(os.getpid()),
            *options,
        ],
        input=json.dumps(modules),
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 1
    assert not Path("service.sock").exists()
    return result.stderr.splitlines()


def test_combined_host_requires_the_skip_flag(contested_spool):
    errors = _failed_start(
        {
            "huggingface": HuggingFaceSettings().configuration(contested_spool),
            "telemetry": TELEMETRY.configuration(contested_spool),
        },
    )
    assert errors == [OWN_LEASE_UNAVAILABLE_MESSAGE, STARTUP_FAILURE]


def test_host_fails_if_skipping_telemetry_leaves_no_modules(contested_spool):
    errors = _failed_start(
        {"telemetry": TELEMETRY.configuration(contested_spool)},
        "--skip-unavailable-modules",
    )
    assert errors == [OWN_LEASE_UNAVAILABLE_MESSAGE, STARTUP_FAILURE]


def test_invalid_telemetry_configuration_still_stops_the_host(contested_spool):
    settings = TELEMETRY.configuration(contested_spool)
    settings["heartbeat_seconds"] = "invalid-private-value"
    errors = _failed_start(
        {
            "telemetry": settings,
            "huggingface": HuggingFaceSettings().configuration(contested_spool),
        },
        "--skip-unavailable-modules",
    )
    assert errors == [STARTUP_FAILURE]
