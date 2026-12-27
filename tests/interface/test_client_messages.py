"""Each typed call sends exactly the message its protocol fixture records."""

import dataclasses
import importlib.util
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from earlier_interface import NO_EXPECTED_CURRENT_BUILD

import microcosm_emitter_interface
from microcosm_emitter_interface.bundles import (
    BundleFile,
    DeleteStagedBundle,
    StageDatasetBundle,
)
from microcosm_emitter_interface.client import EmitterClient
from microcosm_emitter_interface.launcher import EmitterProcess
from microcosm_emitter_interface.orrery import OrrerySettings
from microcosm_emitter_interface.protocol_fixtures import (
    ProtocolFixture,
    materialize,
    protocol_fixtures,
)
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
    WithdrawBuild,
)
from microcosm_emitter_interface.staging import (
    HuggingFaceSettings,
    RunFile,
    StageRunFiles,
)
from microcosm_emitter_interface.submissions import CollectorProvenance
from microcosm_emitter_interface.telemetry import (
    OuterProgress,
    TelemetryRun,
    TelemetrySettings,
)

FIXTURE_STAGING_REPOSITORY = "policyengine/fixture-staging"
FIXTURE_PRIVATE_REPOSITORY = "policyengine/fixture-private"


def fixture_publication(
    directory: Path,
    *,
    fixture_name: str = "huggingface-publish-release",
    build: str = "fixture-build",
    request_id: str = "fixture-request",
    collector: CollectorProvenance | None = None,
) -> PublishRelease:
    """Return the publication recorded in the ``fixture_name`` publication fixture.

    By default, that fixture is huggingface-publish-release.json.
    """
    fixture = fixtures_by_name()[fixture_name]
    recorded = materialize(fixture, directory=directory, spool_path=Path("unused"))
    described: dict[str, Any] = {} if collector is None else {"collector": collector}
    return PublishRelease(
        repository=FIXTURE_PRIVATE_REPOSITORY,
        release="fixture-release",
        build=build,
        release_role="national_default",
        make_current=True,
        request_id=request_id,
        **described,
        files=tuple(
            ReleaseFile(
                name=entry["name"],
                role=entry["role"],
                local_path=Path(entry["local_path"]),
                sha256=entry["sha256"],
                bytes=entry["bytes"],
            )
            for entry in recorded["files"]
        ),
        **NO_EXPECTED_CURRENT_BUILD,
    )


def described_record_change(
    change_type: type[PromoteBuild] | type[WithdrawBuild],
) -> PromoteBuild | WithdrawBuild:
    """Return the promotion or withdrawal its ``-with-collector`` fixture records."""
    assert "collector" in {field.name for field in dataclasses.fields(change_type)}
    earlier = NO_EXPECTED_CURRENT_BUILD if change_type is PromoteBuild else {}
    return change_type(
        **earlier,
        repository=FIXTURE_PRIVATE_REPOSITORY,
        release="fixture-release",
        build="fixture-build",
        request_id="fixture-request-described",
        collector=CollectorProvenance(
            country_code="UK",
            build_id="fixture-build",
            licensed_data=True,
            release="fixture-release",
        ),
    )


#: The SHA-256 of the verification report the ``-with-report`` fixtures hand
#: over, ``{"kind":"verification_report"}``, which the promotion fixtures name.
FIXTURE_REPORT_SHA256 = (
    "bd3ba542519766a77754c2da128f62ca06cde025ec92632edb80e92acba9505b"
)
FIXTURE_FORCED_REASON = "Approved by the release owner after review."


def reported_promotion(*, forced: bool) -> PromoteBuild:
    """Return the promotion its ``-with-report`` or ``-forced`` fixture records.

    Both name the report's SHA-256; the forced one also gives a reason, and
    the other names collector provenance.
    """
    if forced:
        return PromoteBuild(
            repository=FIXTURE_PRIVATE_REPOSITORY,
            release="fixture-release",
            build="fixture-build-reported",
            request_id="fixture-request-forced",
            verification_report_sha256=FIXTURE_REPORT_SHA256,
            forced_reason=FIXTURE_FORCED_REASON,
            **NO_EXPECTED_CURRENT_BUILD,
        )
    return PromoteBuild(
        repository=FIXTURE_PRIVATE_REPOSITORY,
        release="fixture-release",
        build="fixture-build-reported",
        request_id="fixture-request-reported",
        verification_report_sha256=FIXTURE_REPORT_SHA256,
        collector=CollectorProvenance(
            country_code="UK",
            build_id="fixture-build-reported",
            licensed_data=True,
            release="fixture-release",
        ),
        **NO_EXPECTED_CURRENT_BUILD,
    )


def fixture_bundle(
    directory: Path,
    *,
    fixture_name: str = "huggingface-stage-dataset-bundle",
    run_id: str = "fixture-run",
    collector: CollectorProvenance | None = None,
) -> StageDatasetBundle:
    """Return the bundle recorded in the ``fixture_name`` bundle fixture.

    By default, that fixture is huggingface-stage-dataset-bundle.json.
    """
    fixture = fixtures_by_name()[fixture_name]
    recorded = materialize(fixture, directory=directory, spool_path=Path("unused"))
    return StageDatasetBundle(
        repository=FIXTURE_PRIVATE_REPOSITORY,
        run_id=run_id,
        collector=collector,
        files=tuple(
            BundleFile(
                name=entry["name"],
                role=entry["role"],
                local_path=Path(entry["local_path"]),
                sha256=entry["sha256"],
                bytes=entry["bytes"],
            )
            for entry in recorded["files"]
        ),
    )


class RecordingTransport:
    """Records requests and answers queries like an emitter that queued nothing."""

    def __init__(self):
        self.requests: list[tuple[str, str, dict[str, Any]]] = []

    def send(self, module, message, *, timeout=None):
        self.requests.append(("message", module, dict(message)))

    def query(self, module, message, *, timeout=None):
        self.requests.append(("query", module, dict(message)))
        if module == "huggingface":
            return {
                "receipt": {
                    "status": "recorded",
                    "pending_files": 0,
                    "handover_id": "fixture-handover",
                },
                "access": {
                    "status": "checked",
                    "credential": "present",
                    "reachable": True,
                    "can_write": True,
                    "error_type": None,
                },
                "read_back": {
                    "status": "passed",
                    "files": 0,
                    "mismatched_paths": [],
                    "error_code": None,
                },
            }
        if message.get("command") == "inventory":
            return {"inventory": None}
        return {
            "receipt": {
                "version": 1,
                "publication_id": message.get("publication_id")
                or message["inventory"]["publication_id"],
                "status": "pending",
                "error_code": None,
                "attempts": 1,
            }
        }

    def close(self):
        pass


@pytest.fixture
def recording_client():
    transport = RecordingTransport()
    process = EmitterProcess(
        process=None,
        transport=transport,
        runtime_directory=Path("/nonexistent"),
        description={
            "modules": ["huggingface", "orrery", "telemetry"],
            "protocol_versions": [1],
        },
    )
    return EmitterClient(process), transport


def fixture_run() -> TelemetryRun:
    return TelemetryRun(
        "fixture-run", "UK", "fixture-pipeline", producer_id="fixture-producer"
    )


def fixture_inventory(directory: Path) -> dict[str, Any]:
    fixture = fixtures_by_name()["orrery-enqueue"]
    return materialize(fixture, directory=directory, spool_path=Path("unused"))[
        "inventory"
    ]


def fixtures_by_name() -> dict[str, ProtocolFixture]:
    return {fixture.name: fixture for fixture in protocol_fixtures()}


SENT_BY: dict[str, Callable[[EmitterClient, Path], Any]] = {
    "telemetry-emit": lambda client, directory: client.telemetry.emit(
        event_type="progress",
        status="progress",
        stage_id="compile",
        message="Compiling.",
        details={"step": 1},
    ),
    "telemetry-stage": lambda client, directory: client.telemetry.stage(
        "compile", rows=3
    ),
    "telemetry-transition-stage": lambda client, directory: (
        client.telemetry.transition_stage("calibrating", message="Calibrating.")
    ),
    "telemetry-progress": lambda client, directory: client.telemetry.progress(
        "calibrating", done=2, total=10, unit="epochs", phase="solve"
    ),
    "telemetry-progress-with-outer": lambda client, directory: (
        client.telemetry.progress(
            "post_export_scoring",
            done=74,
            total=177,
            unit="scoring_batch",
            outer=OuterProgress(57, 101, "pass"),
            pass_name="reform_validation",
        )
    ),
    "telemetry-calibration-progress": lambda client, directory: (
        client.telemetry.calibration_progress(
            {"kind": "calibration_epoch", "epoch": 10, "epochs": 100, "loss": 0.25}
        )
    ),
    "telemetry-transition-calibration-progress": lambda client, directory: (
        client.telemetry.transition_calibration_progress(
            {"kind": "calibration_epoch", "epoch": 20, "epochs": 100, "loss": 0.125}
        )
    ),
    "telemetry-fail": lambda client, directory: client.telemetry.fail(
        RuntimeError("Synthetic failure."),
        failed_during="calibrating",
        error_code="BUILD_FAILED",
    ),
    "telemetry-fail-without-code": lambda client, directory: client.telemetry.fail(
        MemoryError("Synthetic failure."), failure_class="oom"
    ),
    "telemetry-refusal": lambda client, directory: client.telemetry.refuse(
        phase="preflight",
        refusing_check_ids=["fixture-check"],
        refusing_check_count=1,
        check_statuses={"fixture-check": "failed"},
    ),
    "telemetry-complete": lambda client, directory: client.telemetry.complete(),
    "orrery-inventory": lambda client, directory: client.orrery_inventory(
        directory,
        {"graph.orrery.json": "graph", "graph.schema.json": "schema"},
        publication_id="fixture-publication",
    ),
    "orrery-enqueue": lambda client, directory: client.hand_over_orrery_inputs(
        directory, fixture_inventory(directory), wait_seconds=0
    ),
    "orrery-receipt": lambda client, directory: client.orrery_receipt(
        "fixture-publication"
    ),
    "orrery-retry": lambda client, directory: client.retry_orrery_inputs(
        "fixture-publication"
    ),
    "huggingface-stage-run-files": lambda client, directory: client.stage_run_files(
        StageRunFiles(
            repository=FIXTURE_STAGING_REPOSITORY,
            run_id="fixture-run",
            files=(
                RunFile("progress.json", directory / "progress.json"),
                RunFile("artifacts/fit_summary.json", directory / "fit_summary.json"),
            ),
            flush=True,
        )
    ),
    "huggingface-stage-run-files-with-index": lambda client, directory: (
        client.stage_run_files(
            StageRunFiles(
                repository=FIXTURE_STAGING_REPOSITORY,
                run_id="fixture-run",
                files=(RunFile("progress.json", directory / "progress.json"),),
                latest_pointer=directory / "latest_staging.json",
                run_index_entry={"run_id": "fixture-run", "status": "running"},
                commit_interval_seconds=300,
            )
        )
    ),
    "huggingface-run-files-receipt": lambda client, directory: client.run_files_receipt(
        FIXTURE_STAGING_REPOSITORY, "fixture-run"
    ),
    "huggingface-stage-dataset-bundle": lambda client, directory: (
        client.stage_dataset_bundle(fixture_bundle(directory))
    ),
    "huggingface-stage-dataset-bundle-with-collector": lambda client, directory: (
        client.stage_dataset_bundle(
            fixture_bundle(
                directory,
                fixture_name="huggingface-stage-dataset-bundle-with-collector",
                run_id="fixture-run-described",
                collector=CollectorProvenance(
                    country_code="UK",
                    build_id="fixture-run-described",
                    licensed_data=True,
                ),
            )
        )
    ),
    "huggingface-stage-dataset-bundle-with-report": lambda client, directory: (
        client.stage_dataset_bundle(
            fixture_bundle(
                directory,
                fixture_name="huggingface-stage-dataset-bundle-with-report",
                run_id="fixture-run-reported",
            )
        )
    ),
    # Its run ID is no bundle fixture's, so the module, which answers every
    # query fixture in order, finds no pending bundle for its folder.
    "huggingface-delete-staged-bundle": lambda client, directory: (
        client.delete_staged_bundle(
            DeleteStagedBundle(
                repository=FIXTURE_PRIVATE_REPOSITORY,
                run_id="fixture-run-deleted",
                request_id="fixture-request",
            )
        )
    ),
    "huggingface-handover-receipt": lambda client, directory: (
        client.dataset_bundle_receipt("fixture-handover")
    ),
    "huggingface-collector-submission-receipt": lambda client, directory: (
        client.collector_submission_receipt("fixture-handover")
    ),
    "huggingface-check-write-access": lambda client, directory: (
        client.check_write_access(FIXTURE_PRIVATE_REPOSITORY)
    ),
    "huggingface-publish-release": lambda client, directory: client.publish_release(
        fixture_publication(directory), wait_seconds=0
    ),
    "huggingface-publish-release-with-collector": lambda client, directory: (
        client.publish_release(
            fixture_publication(
                directory,
                fixture_name="huggingface-publish-release-with-collector",
                build="fixture-build-described",
                request_id="fixture-request-described",
                collector=CollectorProvenance(
                    country_code="UK",
                    build_id="fixture-build-described",
                    licensed_data=True,
                    release="fixture-release",
                ),
            ),
            wait_seconds=0,
        )
    ),
    "huggingface-publish-release-with-report": lambda client, directory: (
        client.publish_release(
            dataclasses.replace(
                fixture_publication(
                    directory,
                    fixture_name="huggingface-publish-release-with-report",
                    build="fixture-build-reported",
                    request_id="fixture-request-reported",
                ),
                forced_reason=FIXTURE_FORCED_REASON,
            ),
            wait_seconds=0,
        )
    ),
    "huggingface-promote-build": lambda client, directory: client.promote_build(
        PromoteBuild(
            repository=FIXTURE_PRIVATE_REPOSITORY,
            release="fixture-release",
            build="fixture-build",
            request_id="fixture-request",
            **NO_EXPECTED_CURRENT_BUILD,
        ),
        wait_seconds=0,
    ),
    "huggingface-withdraw-build": lambda client, directory: client.withdraw_build(
        WithdrawBuild(
            repository=FIXTURE_PRIVATE_REPOSITORY,
            release="fixture-release",
            build="fixture-build",
            request_id="fixture-request",
        ),
        wait_seconds=0,
    ),
    "huggingface-promote-build-with-collector": lambda client, directory: (
        client.promote_build(described_record_change(PromoteBuild), wait_seconds=0)
    ),
    "huggingface-withdraw-build-with-collector": lambda client, directory: (
        client.withdraw_build(described_record_change(WithdrawBuild), wait_seconds=0)
    ),
    "huggingface-promote-build-with-report": lambda client, directory: (
        client.promote_build(reported_promotion(forced=False), wait_seconds=0)
    ),
    "huggingface-promote-build-forced": lambda client, directory: client.promote_build(
        reported_promotion(forced=True), wait_seconds=0
    ),
    "huggingface-publish-release-with-expected-current": lambda client, directory: (
        client.publish_release(
            dataclasses.replace(
                fixture_publication(
                    directory,
                    fixture_name="huggingface-publish-release-with-expected-current",
                    build="fixture-build-expecting",
                    request_id="fixture-request-expecting",
                ),
                expected_current_build="fixture-build",
                names_expected_current_build=True,
            ),
            wait_seconds=0,
        )
    ),
    "huggingface-promote-build-with-expected-current": lambda client, directory: (
        client.promote_build(
            PromoteBuild(
                repository=FIXTURE_PRIVATE_REPOSITORY,
                release="fixture-release",
                build="fixture-build",
                request_id="fixture-request-expecting",
                expected_current_build=None,
            ),
            wait_seconds=0,
        )
    ),
    "huggingface-read-back-run-files": lambda client, directory: (
        client.read_back_run_files(
            FIXTURE_STAGING_REPOSITORY, "fixture-run", wait_seconds=0
        )
    ),
}

CONFIGURED_BY: dict[str, Callable[[Path], dict[str, Any]]] = {
    "telemetry-configuration": lambda spool_path: TelemetrySettings(
        run=fixture_run(),
        identity={"host": "fixture"},
        development_collector_url="http://127.0.0.1:1",
        heartbeat_seconds=60.0,
    ).configuration(spool_path),
    "orrery-configuration": lambda spool_path: OrrerySettings(
        development_collector_url="http://127.0.0.1:1",
        publication_origin="http://127.0.0.1:1",
    ).configuration(spool_path),
    "huggingface-configuration": lambda spool_path: HuggingFaceSettings().configuration(
        spool_path
    ),
    "huggingface-configuration-with-collector-submissions": lambda spool_path: (
        HuggingFaceSettings(
            collector_submissions=True,
            development_collector_url="http://127.0.0.1:1",
        ).configuration(spool_path)
    ),
}


#: Host fixtures: the launch and each socket envelope, sent in
#: test_host_protocol.py.
HOST_FIXTURES = {
    "host-close",
    "host-hello",
    "host-launch",
    "host-message-envelope",
    "host-ping",
    "host-query-envelope",
}


def test_every_fixture_has_a_typed_call_that_produces_it():
    covered = set(SENT_BY) | set(CONFIGURED_BY) | HOST_FIXTURES
    assert {fixture.name for fixture in protocol_fixtures()} == covered


@pytest.mark.parametrize("name", sorted(SENT_BY))
def test_typed_call_sends_the_recorded_message(recording_client, tmp_path, name):
    client, transport = recording_client
    fixture = fixtures_by_name()[name]
    directory = tmp_path / "inputs"
    SENT_BY[name](client, directory)
    expected = materialize(fixture, directory=directory.resolve(), spool_path=tmp_path)
    # A call may send other requests first (read-back first commits pending
    # files), but it must send the recorded message.
    assert (fixture.kind, fixture.module, expected) in transport.requests


@pytest.mark.parametrize("name", sorted(CONFIGURED_BY))
def test_module_settings_produce_the_recorded_configuration(tmp_path, name):
    fixture = fixtures_by_name()[name]
    spool_path = tmp_path / "events.sqlite3"
    assert CONFIGURED_BY[name](spool_path) == materialize(
        fixture, directory=tmp_path, spool_path=spool_path
    )


def test_the_interface_has_no_drift_report_request():
    """Only interface 0.21.0 could ask for a drift report; nothing called it."""
    client_calls = {"write_drift_report", "drift_report_receipt"}
    request_types = {"WriteDriftReport", "DriftFile"}
    assert client_calls.isdisjoint(dir(EmitterClient))
    assert request_types.isdisjoint(microcosm_emitter_interface.__all__)
    assert request_types.isdisjoint(dir(microcosm_emitter_interface))
    assert importlib.util.find_spec("microcosm_emitter_interface.drift") is None


def test_calls_for_a_module_the_emitter_did_not_load_are_not_sent(tmp_path):
    transport = RecordingTransport()
    client = EmitterClient(
        EmitterProcess(
            process=None,
            transport=transport,
            runtime_directory=Path("/nonexistent"),
            description={"modules": ["orrery"], "protocol_versions": [1]},
        )
    )
    assert client.telemetry.complete() is False
    assert client.collector_submission_receipt("fixture-handover") is None
    assert transport.requests == []
    receipt = client.orrery_receipt("fixture-publication")
    assert receipt["status"] == "pending"
