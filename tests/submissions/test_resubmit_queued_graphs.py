"""`microcosm-emitter resubmit-queued-graphs`: graph uploads queued before 0.20.0.

Emitters before 0.20.0 uploaded graph documents to microcosm-runs directly,
from jobs in the event queue file's ``graph_publication_jobs`` table. Builds
made before microcosm#1590 queued such uploads, which can never succeed. The
command re-submits each pending job to the collector as one ``orrery-inputs``
submission with no Hugging Face location: it runs Microcosm's inputs command
on the job's preserved schema and evidence index with the build's content
store, three directories above the preserved files, and names the build from
the attempt's ``request.json``. Here ``--python`` is the test interpreter and
``PYTHONPATH`` points it at the stand-in Microcosm in
``tests/fixtures/stand_in_microcosm``; the collector is the loopback fake.
"""

import hashlib
import json
import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from given_token import given_token_variables, set_variables

from microcosm_emitter import cli
from microcosm_emitter.core import auth as auth_module
from microcosm_emitter.core.database import (
    create_spool_engine,
    create_spool_session_factory,
)
from microcosm_emitter.core.migrations import upgrade_spool_database
from microcosm_emitter.core.models import GraphPublicationJob

STAND_IN_MICROCOSM = Path(__file__).resolve().parents[1] / (
    "fixtures/stand_in_microcosm"
)
SYNTHETIC_HUGGING_FACE_TOKEN = "hf_synthetic_resubmission_token"
BUILD_ID = "uk-full-20261015T101500Z-1a2b3c4d"
RUN_ID = "uk-frs-calibration-attempt-20261015T101500Z-1a2b3c4d"
ATTEMPT = "0f1e2d3c4b5a69788796a5b4c3d2e1f0"
PUBLICATION_ID = "queued-upload-one"
OTHER_PUBLICATION_ID = "queued-upload-two"
UNREACHABLE_COLLECTOR_URL = "http://127.0.0.1:1"
#: Short enough that a test never waits for a status check, which comes at
#: the earliest 10 seconds after the last.
TIMEOUT_SECONDS = "5"
SUCCEEDED = ("succeeded", {"processed_by": "orrery-graph"})
UNUSABLE = (
    "rejected",
    {"code": "orrery_inputs_unusable", "message": "The schema is not usable."},
)

# The command's exit codes.
EXIT_SUCCEEDED = 0
EXIT_USAGE_ERROR = 2
EXIT_MISSING_CREDENTIAL = 3
EXIT_REJECTED_CREDENTIAL = 4
EXIT_COLLECTOR_UNAVAILABLE = 5
EXIT_NO_EVENT_QUEUE_FILE = 8
EXIT_UNUSABLE_EVENT_QUEUE_FILE = 9
EXIT_MICROCOSM_FAILED = 11
EXIT_SUBMISSION_NOT_SUCCEEDED = 12


def sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


@pytest.fixture
def microcosm(tmp_path, monkeypatch):
    """Make ``--python`` run the stand-in Microcosm; read the runs it recorded."""
    log = tmp_path / "microcosm-runs.jsonl"
    monkeypatch.setenv("PYTHONPATH", str(STAND_IN_MICROCOSM))
    monkeypatch.setenv("STAND_IN_MICROCOSM_LOG", str(log))
    monkeypatch.delenv("STAND_IN_MICROCOSM_FAULT", raising=False)

    def runs():
        if not log.exists():
            return []
        return [json.loads(entry) for entry in log.read_text().splitlines()]

    def fault(name):
        monkeypatch.setenv("STAND_IN_MICROCOSM_FAULT", name)

    return SimpleNamespace(runs=runs, fault=fault)


@pytest.fixture
def no_login(monkeypatch):
    """Leave the machine without a Hugging Face login."""
    monkeypatch.delenv("HF_TOKEN", raising=False)
    monkeypatch.delenv("HUGGINGFACE_TOKEN", raising=False)
    monkeypatch.setattr(auth_module, "get_token", lambda: None)


@pytest.fixture
def operator_login(monkeypatch, no_login):
    """Give the machine a synthetic Hugging Face login, and nothing ambient."""
    monkeypatch.setenv("HF_TOKEN", SYNTHETIC_HUGGING_FACE_TOKEN)


def queued_upload(
    tmp_path,
    *,
    publication_id=PUBLICATION_ID,
    attempt=None,
    recorded_execution=True,
    attempts_directory="uk-full-attempts",
):
    """Make the preserved files of one upload a build queued, as Microcosm left them.

    The build's content store is ``<build>/.graph-store``; the attempt's
    directory is ``<store>/<attempts_directory>/<attempt hex>``, holding
    ``request.json`` and the preserved ``orrery-publication`` directory.
    ``attempt`` is ``request.json``'s ``attempt`` object, by default naming
    ``BUILD_ID`` and ``RUN_ID``. Without ``recorded_execution`` the upload
    holds only the graph, the schema and its upstream file, as for a build
    that recorded no execution.
    """
    store = tmp_path / publication_id / "build" / ".graph-store"
    attempt_directory = store / attempts_directory / ATTEMPT
    preserved = attempt_directory / "orrery-publication"
    preserved.mkdir(parents=True)
    upstream = b'{"nodes": ["household"]}'
    upstream_name = f"upstream-{sha256(upstream)}.json"
    schema = {"extensions": {"presentation": {"url": f"{upstream_name}#nodes"}}}
    files = {
        "graph.orrery.json": ("graph", b'{"projected": true}'),
        "graph.schema.json": ("schema", json.dumps(schema).encode()),
        upstream_name: ("upstream", upstream),
    }
    if recorded_execution:
        files.update(
            {
                "execution.evidence.json": ("index", b'{"runs": ["spine"]}'),
                "evidence-spine-graph.json": ("declaration", b'{"graph": 1}'),
                "evidence-spine-manifest.json": ("manifest", b'{"manifest": 1}'),
                "evidence-spine-binding.json": ("binding", b'{"binding": 1}'),
                "evidence-spine-summaries.json": ("summaries", b"[]"),
            }
        )
    for name, (_, payload) in files.items():
        (preserved / name).write_bytes(payload)
    inventory = {
        "version": 1,
        "publication_id": publication_id,
        "files": [
            {
                "name": name,
                "role": role,
                "bytes": len(payload),
                "sha256": sha256(payload),
            }
            for name, (role, payload) in sorted(files.items())
        ],
    }
    (preserved / "orrery.upload.json").write_text(json.dumps(inventory))
    if attempt is None:
        attempt = {"build_id": BUILD_ID, "run_id": RUN_ID}
    (attempt_directory / "request.json").write_text(
        json.dumps({"bindings": {"sample_fraction": 1.0}, "attempt": attempt})
    )
    return SimpleNamespace(
        publication_id=publication_id,
        preserved=preserved,
        store=store,
        attempt_directory=attempt_directory,
        inventory=inventory,
        upstream_name=upstream_name,
        contents={name: payload for name, (_, payload) in files.items()},
    )


def event_queue_file(tmp_path, *uploads, statuses=None):
    """Make an event queue file through real migrations, holding the uploads' jobs.

    Each job is ``pending`` after three failed attempts, as microcosm-runs
    refused it, unless ``statuses`` maps its publication ID to another status.
    """
    path = tmp_path / "events.sqlite3"
    statuses = statuses or {}
    engine = create_spool_engine(path)
    try:
        upgrade_spool_database(engine)
        with create_spool_session_factory(engine).begin() as session:
            for upload in uploads:
                status = statuses.get(upload.publication_id, "pending")
                session.add(
                    GraphPublicationJob(
                        publication_id=upload.publication_id,
                        inventory=upload.inventory,
                        directory=str(upload.preserved.resolve()),
                        status=status,
                        attempts=3,
                        next_attempt_at=0,
                        lease_until=0,
                        receipt={
                            "version": 1,
                            "publication_id": upload.publication_id,
                            "status": status,
                            "error_code": "publication_http_403",
                        },
                    )
                )
    finally:
        engine.dispose()
    return path


def job(path, publication_id):
    """Return a job's status, receipt and attempt count from the event queue file."""
    engine = create_spool_engine(path)
    try:
        with create_spool_session_factory(engine)() as session:
            row = session.get(GraphPublicationJob, publication_id)
            return SimpleNamespace(
                status=row.status, receipt=dict(row.receipt), attempts=row.attempts
            )
    finally:
        engine.dispose()


def resubmit(path, *arguments, collector=None, python=sys.executable):
    """Run the command for the test; return its exit code.

    The test's own ``arguments`` come last, so they win over the defaults.
    """
    command = ["resubmit-queued-graphs", "--python", str(python)]
    command += ["--event-queue-file", str(path), "--timeout", TIMEOUT_SECONDS]
    if collector is not None:
        command += ["--development-collector-url", collector.origin]
    command += map(str, arguments)
    try:
        return cli.main(command)
    except SystemExit as usage_error:
        return usage_error.code


def reports(output):
    """Return the JSON object the command printed for each job, in order."""
    return [json.loads(entry) for entry in output.splitlines()]


def option_values(arguments):
    """Return the options of a recorded run, ``{"--name": value}``."""
    return dict(zip(arguments[::2], arguments[1::2], strict=True))


def assert_files_unchanged(upload):
    """Check the preserved files are as the build left them, with nothing added."""
    names = {entry.name for entry in upload.preserved.iterdir()}
    assert names == {*upload.contents, "orrery.upload.json"}
    for name, payload in upload.contents.items():
        assert (upload.preserved / name).read_bytes() == payload


# --------------------------------------------------------------------------- #
# Re-submitted jobs                                                           #
# --------------------------------------------------------------------------- #


def test_a_queued_upload_is_resubmitted_with_the_overlay_microcosm_computes(
    tmp_path, collector, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    collector.finish_on_completion = SUCCEEDED

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    [run] = microcosm.runs()
    assert run["module"] == "orrery_inputs"
    options = option_values(run["arguments"])
    assert options.pop("--output")
    preserved = upload.preserved.resolve()
    assert options == {
        "--schema": str(preserved / "graph.schema.json"),
        "--evidence": str(preserved / "execution.evidence.json"),
        "--store": str(upload.store.resolve()),
    }
    [submission_id] = collector.submissions
    body = collector.submissions[submission_id]["body"]
    assert body["kind"] == "orrery-inputs"
    assert body["licensed_data"] is True
    assert body["provenance"] == {
        "run_id": RUN_ID,
        "build_id": BUILD_ID,
        "country_code": "UK",
        "release": None,
        "huggingface": None,
    }
    # The collector makes its own graph file, and the evidence stays local.
    assert {file["name"]: file["role"] for file in body["files"]} == {
        "graph.schema.json": "schema",
        "graph.execution.json": "execution_overlay",
        upload.upstream_name: "upstream",
    }
    prefix = f"submissions/{submission_id}"
    assert (
        collector.objects[f"{prefix}/graph.schema.json"]
        == upload.contents["graph.schema.json"]
    )
    overlay = json.loads(collector.objects[f"{prefix}/graph.execution.json"])
    assert overlay == {
        "evidence_sha256": sha256(upload.contents["execution.evidence.json"])
    }
    [report] = reports(captured.out)
    assert report["publication_id"] == PUBLICATION_ID
    assert report["status"] == "resubmitted"
    assert report["reason"] is None
    assert report["submission_id"] == submission_id
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "resubmitted"
    assert recorded.receipt["status"] == "resubmitted"
    assert recorded.receipt["error_code"] is None
    assert recorded.receipt["submission_id"] == submission_id
    assert recorded.attempts == 3
    assert_files_unchanged(upload)


@pytest.mark.parametrize(
    ("attempt", "named"),
    [
        ({"build_id": BUILD_ID, "run_id": None}, (BUILD_ID, BUILD_ID)),
        ({"build_id": None, "run_id": RUN_ID}, (RUN_ID, RUN_ID)),
    ],
    ids=["run-id-from-build-id", "build-id-from-run-id"],
)
@pytest.mark.usefixtures("operator_login")
def test_the_run_and_build_ids_stand_in_for_each_other(
    tmp_path, collector, microcosm, attempt, named
):
    upload = queued_upload(tmp_path, attempt=attempt)
    path = event_queue_file(tmp_path, upload)
    collector.finish_on_completion = SUCCEEDED

    assert resubmit(path, collector=collector) == EXIT_SUCCEEDED

    [submission] = collector.submissions.values()
    provenance = submission["body"]["provenance"]
    assert (provenance["run_id"], provenance["build_id"]) == named
    assert job(path, PUBLICATION_ID).status == "resubmitted"


def test_each_pending_job_is_resubmitted_in_turn(
    tmp_path, collector, microcosm, operator_login, capsys
):
    first = queued_upload(tmp_path)
    second = queued_upload(tmp_path, publication_id=OTHER_PUBLICATION_ID)
    path = event_queue_file(tmp_path, first, second)
    collector.finish_on_completion = SUCCEEDED

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    assert len(microcosm.runs()) == 2
    assert {report["publication_id"] for report in reports(captured.out)} == {
        PUBLICATION_ID,
        OTHER_PUBLICATION_ID,
    }
    assert job(path, PUBLICATION_ID).status == "resubmitted"
    assert job(path, OTHER_PUBLICATION_ID).status == "resubmitted"


# --------------------------------------------------------------------------- #
# Jobs that cannot be re-submitted                                            #
# --------------------------------------------------------------------------- #


def remove_preserved_directory(upload):
    shutil.rmtree(upload.preserved)


def rewrite_the_schema(upload):
    (upload.preserved / "graph.schema.json").write_text('{"rewritten": true}')


def remove_the_attempt_record(upload):
    (upload.attempt_directory / "request.json").unlink()


@pytest.mark.parametrize(
    "case",
    [
        ({}, remove_preserved_directory, "preserved_files_missing"),
        ({}, rewrite_the_schema, "preserved_bytes_changed"),
        ({"recorded_execution": False}, None, "no_recorded_execution"),
        ({}, remove_the_attempt_record, "attempt_record_unusable"),
        (
            {"attempt": {"build_id": None, "run_id": None}},
            None,
            "build_not_named",
        ),
        (
            {"attempt": {"build_id": "not a build id", "run_id": None}},
            None,
            "attempt_record_unusable",
        ),
        ({"attempts_directory": "copied"}, None, "content_store_missing"),
    ],
    ids=[
        "preserved-directory-removed",
        "schema-rewritten",
        "no-recorded-execution",
        "attempt-record-removed",
        "build-not-named",
        "build-id-unaccepted",
        "not-in-a-graph-store",
    ],
)
@pytest.mark.usefixtures("operator_login")
def test_a_job_that_cannot_be_resubmitted_is_marked_with_its_reason(
    tmp_path, collector, microcosm, capsys, case
):
    setup, change, reason = case
    upload = queued_upload(tmp_path, **setup)
    path = event_queue_file(tmp_path, upload)
    if change is not None:
        change(upload)

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    assert microcosm.runs() == []
    assert collector.submissions == {}
    [report] = reports(captured.out)
    assert (report["status"], report["reason"]) == ("not_resubmitted", reason)
    assert report["message"]
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "not_resubmitted"
    assert recorded.receipt["error_code"] == reason
    assert recorded.receipt["submission_id"] is None
    if upload.preserved.exists() and change is None:
        assert_files_unchanged(upload)


def test_microcosm_refusing_the_inputs_marks_the_job_not_resubmitted(
    tmp_path, collector, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    microcosm.fault("refuse")

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    assert collector.submissions == {}
    [report] = reports(captured.out)
    assert (report["status"], report["reason"]) == (
        "not_resubmitted",
        "microcosm_refused",
    )
    assert "target row's figures" in captured.err
    assert job(path, PUBLICATION_ID).status == "not_resubmitted"
    assert_files_unchanged(upload)


def test_a_rejected_submission_marks_the_job_not_resubmitted(
    tmp_path, collector, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    collector.finish_on_completion = UNUSABLE

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    [submission_id] = collector.submissions
    [report] = reports(captured.out)
    assert (report["status"], report["reason"]) == (
        "not_resubmitted",
        "submission_not_succeeded",
    )
    assert "orrery_inputs_unusable" in report["message"]
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "not_resubmitted"
    assert recorded.receipt["submission_id"] == submission_id


# --------------------------------------------------------------------------- #
# Failures that leave jobs pending                                            #
# --------------------------------------------------------------------------- #


def test_without_a_login_the_command_stops_and_every_job_stays_pending(
    tmp_path, collector, microcosm, no_login, capsys
):
    first = queued_upload(tmp_path)
    second = queued_upload(tmp_path, publication_id=OTHER_PUBLICATION_ID)
    path = event_queue_file(tmp_path, first, second)

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert "HF_TOKEN" in captured.err
    # The login is checked before Microcosm's command runs for any job.
    assert microcosm.runs() == []
    assert collector.submissions == {}
    for publication_id in (PUBLICATION_ID, OTHER_PUBLICATION_ID):
        recorded = job(path, publication_id)
        assert recorded.status == "pending"
        assert recorded.receipt["error_code"] == "publication_http_403"


def test_an_unreachable_collector_leaves_the_job_pending(
    tmp_path, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)

    exit_code = resubmit(path, "--development-collector-url", UNREACHABLE_COLLECTOR_URL)

    captured = capsys.readouterr()
    assert exit_code == EXIT_COLLECTOR_UNAVAILABLE
    [report] = reports(captured.out)
    assert report["status"] == "pending"
    assert job(path, PUBLICATION_ID).status == "pending"


def test_an_interpreter_that_cannot_run_leaves_the_job_pending(
    tmp_path, collector, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)

    exit_code = resubmit(path, collector=collector, python=tmp_path / "no-such-python")

    captured = capsys.readouterr()
    assert exit_code == EXIT_MICROCOSM_FAILED
    assert "could not be run" in captured.err
    [report] = reports(captured.out)
    assert report["status"] == "pending"
    assert collector.submissions == {}
    assert job(path, PUBLICATION_ID).status == "pending"


# --------------------------------------------------------------------------- #
# Dry runs, chosen jobs and the event queue file                              #
# --------------------------------------------------------------------------- #


def test_a_dry_run_runs_microcosm_and_changes_nothing(
    tmp_path, collector, microcosm, no_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)

    exit_code = resubmit(path, "--dry-run", collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    assert len(microcosm.runs()) == 1
    assert collector.submissions == {}
    [report] = reports(captured.out)
    assert report["status"] == "planned"
    assert report["submission"]["kind"] == "orrery-inputs"
    assert report["submission"]["provenance"]["build_id"] == BUILD_ID
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "pending"
    assert recorded.receipt["error_code"] == "publication_http_403"


def test_a_dry_run_reports_a_job_it_would_not_resubmit_without_recording_it(
    tmp_path, microcosm, no_login, capsys
):
    upload = queued_upload(tmp_path, recorded_execution=False)
    path = event_queue_file(tmp_path, upload)

    assert resubmit(path, "--dry-run") == EXIT_SUCCEEDED

    [report] = reports(capsys.readouterr().out)
    assert (report["status"], report["reason"]) == (
        "not_resubmitted",
        "no_recorded_execution",
    )
    assert job(path, PUBLICATION_ID).status == "pending"


def test_only_pending_jobs_are_tried_unless_one_is_named(
    tmp_path, collector, microcosm, operator_login, capsys
):
    refused = queued_upload(tmp_path)
    finished = queued_upload(tmp_path, publication_id=OTHER_PUBLICATION_ID)
    path = event_queue_file(
        tmp_path,
        refused,
        finished,
        statuses={
            PUBLICATION_ID: "not_resubmitted",
            OTHER_PUBLICATION_ID: "resubmitted",
        },
    )
    collector.finish_on_completion = SUCCEEDED

    assert resubmit(path, collector=collector) == EXIT_SUCCEEDED
    assert reports(capsys.readouterr().out) == []
    assert microcosm.runs() == []

    # A job named by its publication ID is tried again after a refusal.
    assert resubmit(path, "--publication-id", PUBLICATION_ID, collector=collector) == 0
    [report] = reports(capsys.readouterr().out)
    assert report["status"] == "resubmitted"
    assert job(path, PUBLICATION_ID).status == "resubmitted"

    # A re-submitted job is reported as it is and sent again by nothing.
    exit_code = resubmit(
        path, "--publication-id", OTHER_PUBLICATION_ID, collector=collector
    )
    assert exit_code == EXIT_SUCCEEDED
    [report] = reports(capsys.readouterr().out)
    assert report["status"] == "resubmitted"
    assert len(microcosm.runs()) == 1
    assert len(collector.submissions) == 1


def test_an_unknown_publication_id_is_a_usage_error(
    tmp_path, collector, microcosm, operator_login
):
    path = event_queue_file(tmp_path, queued_upload(tmp_path))

    exit_code = resubmit(path, "--publication-id", "no-such-job", collector=collector)

    assert exit_code == EXIT_USAGE_ERROR
    assert microcosm.runs() == []
    assert job(path, PUBLICATION_ID).status == "pending"


def test_a_missing_event_queue_file_exits_8_and_creates_nothing(
    tmp_path, microcosm, operator_login, capsys
):
    path = tmp_path / "cache" / "events.sqlite3"

    exit_code = resubmit(path)

    assert exit_code == EXIT_NO_EVENT_QUEUE_FILE
    assert str(path) in capsys.readouterr().err
    assert not path.exists()
    assert not path.parent.exists()


@pytest.mark.usefixtures("operator_login")
def test_a_refused_login_stops_the_command_and_every_job_stays_pending(
    tmp_path, collector, microcosm, capsys
):
    first = queued_upload(tmp_path)
    second = queued_upload(tmp_path, publication_id=OTHER_PUBLICATION_ID)
    path = event_queue_file(tmp_path, first, second)
    collector.exchange_status = 403

    exit_code = resubmit(path, collector=collector)

    assert exit_code == EXIT_REJECTED_CREDENTIAL
    # The collector answers for the login only when it is exchanged, after
    # Microcosm's command ran for the first job; the second is not tried.
    assert len(microcosm.runs()) == 1
    [report] = reports(capsys.readouterr().out)
    assert (report["status"], report["reason"]) == ("pending", "credential_rejected")
    for publication_id in (PUBLICATION_ID, OTHER_PUBLICATION_ID):
        assert job(path, publication_id).status == "pending"


def test_a_named_job_that_meets_a_failure_that_may_pass_keeps_its_record(
    tmp_path, microcosm, operator_login, capsys
):
    """A job recorded not_resubmitted and named again stays so after such a failure.

    The report names the status its row keeps, so a later run without
    --publication-id, which tries only pending jobs, is not expected to try it.
    """
    upload = queued_upload(tmp_path)
    path = event_queue_file(
        tmp_path, upload, statuses={PUBLICATION_ID: "not_resubmitted"}
    )

    exit_code = resubmit(
        path,
        "--publication-id",
        PUBLICATION_ID,
        "--development-collector-url",
        UNREACHABLE_COLLECTOR_URL,
    )

    assert exit_code == EXIT_COLLECTOR_UNAVAILABLE
    [report] = reports(capsys.readouterr().out)
    assert (report["status"], report["reason"]) == (
        "not_resubmitted",
        "collector_unavailable",
    )
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "not_resubmitted"
    assert recorded.receipt["error_code"] == "publication_http_403"


def test_unexpected_microcosm_output_leaves_the_job_pending(
    tmp_path, collector, microcosm, operator_login, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    microcosm.fault("extra-file")

    exit_code = resubmit(path, collector=collector)

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert collector.submissions == {}
    [report] = reports(capsys.readouterr().out)
    assert (report["status"], report["reason"]) == ("pending", "microcosm_failed")
    assert job(path, PUBLICATION_ID).status == "pending"


def test_a_national_builds_upload_is_resubmitted_from_its_own_attempts_directory(
    tmp_path, collector, microcosm, operator_login
):
    upload = queued_upload(tmp_path, attempts_directory="uk-national-attempts")
    path = event_queue_file(tmp_path, upload)
    collector.finish_on_completion = SUCCEEDED

    assert resubmit(path, collector=collector) == EXIT_SUCCEEDED

    [run] = microcosm.runs()
    assert option_values(run["arguments"])["--store"] == str(upload.store.resolve())
    assert job(path, PUBLICATION_ID).status == "resubmitted"


@pytest.mark.usefixtures("operator_login")
def test_a_preserved_file_replaced_by_a_link_is_not_resubmitted(
    tmp_path, collector, microcosm, capsys
):
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    schema = upload.preserved / "graph.schema.json"
    copy = tmp_path / "schema-copy.json"
    copy.write_bytes(schema.read_bytes())
    schema.unlink()
    schema.symlink_to(copy)

    assert resubmit(path, collector=collector) == EXIT_SUCCEEDED

    assert microcosm.runs() == []
    [report] = reports(capsys.readouterr().out)
    assert (report["status"], report["reason"]) == (
        "not_resubmitted",
        "preserved_files_missing",
    )


def skip_as_root():
    if os.geteuid() == 0:
        pytest.skip("root may write any file")


def test_a_dry_run_reads_an_event_queue_file_it_may_not_write(
    tmp_path, microcosm, no_login, capsys
):
    skip_as_root()
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    path.chmod(0o444)
    try:
        exit_code = resubmit(path, "--dry-run")
    finally:
        path.chmod(0o644)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    [report] = reports(captured.out)
    assert report["status"] == "planned"


def test_an_event_queue_file_it_may_not_write_exits_9_and_says_so(
    tmp_path, collector, microcosm, operator_login, capsys
):
    skip_as_root()
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    path.chmod(0o444)
    try:
        exit_code = resubmit(path, collector=collector)
    finally:
        path.chmod(0o644)

    assert exit_code == EXIT_UNUSABLE_EVENT_QUEUE_FILE
    error = capsys.readouterr().err
    assert str(path) in error
    assert "cannot be written" in error
    assert microcosm.runs() == []


def test_an_event_queue_file_in_a_directory_it_may_not_write_exits_9_first(
    tmp_path, collector, microcosm, operator_login, capsys
):
    """Each write makes a journal beside the file, so its directory must be writable.

    The command refuses before any job is tried, not after a submission.
    """
    skip_as_root()
    upload = queued_upload(tmp_path)
    directory = tmp_path / "cache"
    directory.mkdir()
    path = event_queue_file(directory, upload)
    directory.chmod(0o555)
    try:
        exit_code = resubmit(path, collector=collector)
    finally:
        directory.chmod(0o755)

    assert exit_code == EXIT_UNUSABLE_EVENT_QUEUE_FILE
    assert "cannot be written" in capsys.readouterr().err
    assert microcosm.runs() == []
    assert collector.submissions == {}
    assert job(path, PUBLICATION_ID).status == "pending"


@pytest.mark.usefixtures("no_login")
def test_nothing_to_send_needs_no_login(tmp_path, collector, microcosm, capsys):
    finished = queued_upload(tmp_path)
    path = event_queue_file(
        tmp_path, finished, statuses={PUBLICATION_ID: "resubmitted"}
    )

    # No pending job, and a named job that is already re-submitted.
    assert resubmit(path, collector=collector) == EXIT_SUCCEEDED
    exit_code = resubmit(path, "--publication-id", PUBLICATION_ID, collector=collector)

    assert exit_code == EXIT_SUCCEEDED
    [report] = reports(capsys.readouterr().out)
    assert report["status"] == "resubmitted"
    assert microcosm.runs() == []


@pytest.mark.usefixtures("operator_login")
def test_a_telemetry_only_collector_token_stops_the_command_before_microcosm(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    path = event_queue_file(tmp_path, queued_upload(tmp_path))
    set_variables(monkeypatch, given_token_variables(collector.origin))

    exit_code = resubmit(path, collector=collector)

    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert capsys.readouterr().err
    assert microcosm.runs() == []
    assert job(path, PUBLICATION_ID).status == "pending"


def test_a_refused_status_request_leaves_the_job_as_it_was(
    tmp_path, collector, microcosm, operator_login, capsys
):
    """The collector accepted the submission but gave no final status for it.

    Only a final receipt that rejects or fails the submission records the job
    not_resubmitted; without one its row stays as it was, for a later run.
    """
    upload = queued_upload(tmp_path)
    path = event_queue_file(tmp_path, upload)
    collector.status_answers = [422]

    exit_code = resubmit(path, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED
    [submission_id] = collector.submissions
    assert submission_id in captured.err
    assert "not known" in captured.err
    [report] = reports(captured.out)
    assert (report["status"], report["reason"]) == (
        "pending",
        "submission_not_confirmed",
    )
    recorded = job(path, PUBLICATION_ID)
    assert recorded.status == "pending"
    assert recorded.receipt["error_code"] == "publication_http_403"
