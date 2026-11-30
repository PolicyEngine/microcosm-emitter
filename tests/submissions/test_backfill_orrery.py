"""`microcosm-emitter backfill-orrery`: Orrery inputs of builds on one machine.

The command runs Microcosm's command for one build directory with the
interpreter ``--python`` names, then submits what it wrote to the collector
as one ``orrery-inputs`` submission with no Hugging Face location, and waits
for the final status. Here ``--python`` is the test interpreter and
``PYTHONPATH`` points it at the stand-in Microcosm in
``tests/fixtures/stand_in_microcosm``; the collector is the loopback fake.
"""

import hashlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from given_token import GIVEN_TOKEN_VARIABLES, given_token_variables, set_variables

from microcosm_emitter import cli
from microcosm_emitter.core import auth as auth_module

STAND_IN_MICROCOSM = Path(__file__).resolve().parents[1] / (
    "fixtures/stand_in_microcosm"
)
SYNTHETIC_HUGGING_FACE_TOKEN = "hf_synthetic_backfill_token"
BUILD_ID = "uk-dense-f100-s42-20260930T101500Z-1a2b3c4d"
REVISION = "0123456789abcdef0123456789abcdef01234567"
UNREACHABLE_COLLECTOR_URL = "http://127.0.0.1:1"
#: Short enough that a test never waits for a status check, which comes at
#: the earliest 10 seconds after the last, and long enough for a loopback
#: submission on a slow CI machine.
TIMEOUT_SECONDS = "9"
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
EXIT_UNEXPECTED_FAILURE = 7
EXIT_BUILD_UNUSABLE = 10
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


def finished_build(tmp_path, *, records=None):
    """Make a finished UK build's directory: schema, evidence, store, upstream file.

    ``records`` maps a record's file name to its JSON; by default ``build.json``
    names ``BUILD_ID``.
    """
    build = tmp_path / "build"
    (build / ".graph-store").mkdir(parents=True)
    upstream = b'{"nodes": ["household"]}'
    upstream_name = f"upstream-{sha256(upstream)}.json"
    (build / upstream_name).write_bytes(upstream)
    schema = {"extensions": {"presentation": {"url": f"{upstream_name}#nodes"}}}
    (build / "graph.schema.json").write_bytes(json.dumps(schema).encode())
    (build / "execution.evidence.json").write_bytes(b'{"runs": []}')
    if records is None:
        records = {"build.json": {"build_id": BUILD_ID}}
    for name, record in records.items():
        (build / name).write_text(json.dumps(record))
    return build


def build_before_1144(tmp_path, *, records=None):
    """Make a UK build from before microcosm#1144: a graph declaration, no schema."""
    build = tmp_path / "old-build"
    build.mkdir()
    (build / "graph.json").write_bytes(b'{"nodes": [], "sources": []}')
    if records is None:
        records = {
            "rowwise_candidate_manifest.json": {
                "build_id": BUILD_ID,
                "git_commit": REVISION,
            }
        }
    for name, record in records.items():
        (build / name).write_text(json.dumps(record))
    return build


def backfill(*arguments, collector=None, python=sys.executable):
    """Run the command for the test; return its exit code.

    The test's own ``arguments`` come last, so they win over the defaults.
    """
    command = ["backfill-orrery", "--python", str(python)]
    command += ["--timeout", TIMEOUT_SECONDS]
    if collector is not None:
        command += ["--development-collector-url", collector.origin]
    command += map(str, arguments)
    try:
        return cli.main(command)
    except SystemExit as usage_error:
        return usage_error.code


def option_values(arguments):
    """Return the options of a recorded run, ``{"--name": value}``."""
    return dict(zip(arguments[::2], arguments[1::2], strict=True))


def only_submission(collector):
    [submission_id] = collector.submissions
    return submission_id, collector.submissions[submission_id]["body"]


# --------------------------------------------------------------------------- #
# Builds that recorded execution: Microcosm's inputs command                  #
# --------------------------------------------------------------------------- #


def test_a_finished_build_submits_its_schema_overlay_and_upstream_files(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    [run] = microcosm.runs()
    assert run["module"] == "orrery_inputs"
    options = option_values(run["arguments"])
    assert options.pop("--output")
    assert options == {
        "--schema": str(build.resolve() / "graph.schema.json"),
        "--evidence": str(build.resolve() / "execution.evidence.json"),
        "--store": str(build.resolve() / ".graph-store"),
    }
    submission_id, body = only_submission(collector)
    assert body["contract_version"] == 1
    assert body["kind"] == "orrery-inputs"
    assert body["licensed_data"] is True
    assert body["provenance"] == {
        "run_id": BUILD_ID,
        "build_id": BUILD_ID,
        "country_code": "UK",
        "release": None,
        "huggingface": None,
    }
    [upstream] = build.glob("upstream-*.json")
    assert {file["name"]: file["role"] for file in body["files"]} == {
        "graph.schema.json": "schema",
        "graph.execution.json": "execution_overlay",
        upstream.name: "upstream",
    }
    for file in body["files"]:
        stored = collector.objects[f"submissions/{submission_id}/{file['name']}"]
        assert (len(stored), sha256(stored)) == (file["size"], file["sha256"])
    stored = collector.objects
    prefix = f"submissions/{submission_id}"
    assert (
        stored[f"{prefix}/graph.schema.json"]
        == (build / "graph.schema.json").read_bytes()
    )
    assert stored[f"{prefix}/{upstream.name}"] == upstream.read_bytes()
    overlay = json.loads(stored[f"{prefix}/graph.execution.json"])
    assert overlay == {
        "evidence_sha256": sha256((build / "execution.evidence.json").read_bytes())
    }
    receipt = json.loads(captured.out)
    assert receipt == collector.receipt_document(submission_id)
    assert receipt["status"] == "succeeded"


def test_running_again_sends_the_same_submission_and_uploads_nothing_again(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.finish_on_completion = SUCCEEDED
    assert backfill(build, collector=collector) == EXIT_SUCCEEDED
    uploads = list(collector.uploads)
    capsys.readouterr()

    assert backfill(build, collector=collector) == EXIT_SUCCEEDED

    first, second = collector.created
    assert first == second
    assert len(collector.submissions) == 1
    assert collector.uploads == uploads
    assert json.loads(capsys.readouterr().out)["status"] == "succeeded"


#: An interrupted attempt's build ID, which only its attempt directory's
#: ``request.json`` records.
INTERRUPTED_BUILD_ID = "uk-full-20261001T090000Z-5e6f7a8b"


def interrupted_attempt(tmp_path):
    """Make a build directory whose finished attempt is not the interrupted one.

    ``build.json`` names ``BUILD_ID``, a finished attempt; the interrupted
    attempt's files and ``request.json`` are in the store's attempt directory.
    """
    build = tmp_path / "build"
    build.mkdir()
    (build / "build.json").write_text(json.dumps({"build_id": BUILD_ID}))
    attempt = tmp_path / "store" / "uk-full-attempts" / "a1"
    (attempt / "graph-evidence").mkdir(parents=True)
    (attempt / "graph.schema.json").write_bytes(b'{"extensions": {}}')
    (attempt / "graph-evidence/execution.evidence.json").write_bytes(b'{"runs": []}')
    request = {"attempt": {"build_id": INTERRUPTED_BUILD_ID, "run_id": "uk-run-9"}}
    (attempt / "request.json").write_text(json.dumps(request))
    return build, attempt


def attempt_paths(tmp_path, attempt):
    return [
        "--schema",
        attempt / "graph.schema.json",
        "--evidence",
        attempt / "graph-evidence/execution.evidence.json",
        "--store",
        tmp_path / "store",
    ]


def test_path_options_name_the_schema_evidence_and_store_of_an_interrupted_build(
    tmp_path, collector, microcosm, operator_login
):
    build, attempt = interrupted_attempt(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    exit_code = backfill(
        build,
        *attempt_paths(tmp_path, attempt),
        "--build-id",
        INTERRUPTED_BUILD_ID,
        collector=collector,
    )

    assert exit_code == EXIT_SUCCEEDED
    [run] = microcosm.runs()
    options = option_values(run["arguments"])
    assert options["--schema"] == str((attempt / "graph.schema.json").resolve())
    assert options["--evidence"] == str(
        (attempt / "graph-evidence/execution.evidence.json").resolve()
    )
    assert options["--store"] == str((tmp_path / "store").resolve())
    _, body = only_submission(collector)
    assert {file["role"] for file in body["files"]} == {"schema", "execution_overlay"}
    # The build directory's record names another attempt, so it isn't read.
    assert body["provenance"]["build_id"] == INTERRUPTED_BUILD_ID


def test_path_options_need_the_attempts_build_id_given(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build, attempt = interrupted_attempt(tmp_path)

    exit_code = backfill(build, *attempt_paths(tmp_path, attempt), collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "--build-id" in error
    assert "request.json" in error
    assert microcosm.runs() == []
    assert collector.created == []


def test_a_schema_without_recorded_execution_is_refused_before_microcosm_runs(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    (build / "execution.evidence.json").unlink()

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "execution.evidence.json" in capsys.readouterr().err
    assert microcosm.runs() == []
    assert collector.exchange_requests == []
    assert collector.created == []


def test_a_build_whose_content_store_is_gone_is_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    (build / ".graph-store").rmdir()

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert ".graph-store" in capsys.readouterr().err
    assert microcosm.runs() == []
    assert collector.created == []


def test_a_directory_that_does_not_exist_is_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    exit_code = backfill(tmp_path / "missing", collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "missing" in capsys.readouterr().err
    assert microcosm.runs() == []


@pytest.mark.parametrize(
    "linked_name", ["graph.schema.json", "execution.evidence.json"]
)
@pytest.mark.usefixtures("operator_login")
def test_a_linked_schema_or_evidence_index_is_refused(
    tmp_path, collector, microcosm, capsys, linked_name
):
    build = finished_build(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / linked_name).write_bytes((build / linked_name).read_bytes())
    (build / linked_name).unlink()
    (build / linked_name).symlink_to(elsewhere / linked_name)

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert linked_name in capsys.readouterr().err
    assert microcosm.runs() == []
    assert collector.created == []


def test_revision_is_refused_for_a_build_that_recorded_its_schema(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, "--revision", REVISION, collector=collector)

    assert exit_code == EXIT_USAGE_ERROR
    assert "--revision" in capsys.readouterr().err
    assert microcosm.runs() == []


# --------------------------------------------------------------------------- #
# Builds before microcosm#1144: Microcosm's reconstruction tool               #
# --------------------------------------------------------------------------- #


def test_a_build_before_1144_submits_its_reconstructed_schema_without_overlay(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = build_before_1144(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    exit_code = backfill(build, "--revision", REVISION, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    [run] = microcosm.runs()
    assert run["module"] == "orrery_reconstruction"
    options = option_values(run["arguments"])
    assert options.pop("--output")
    assert options == {"--build": str(build.resolve()), "--revision": REVISION}
    submission_id, body = only_submission(collector)
    [schema] = body["files"]
    assert (schema["name"], schema["role"]) == ("graph.schema.json", "schema")
    stored = collector.objects[f"submissions/{submission_id}/graph.schema.json"]
    assert "microcosm.reconstruction" in json.loads(stored)["extensions"]
    assert body["provenance"]["build_id"] == BUILD_ID
    assert body["provenance"]["huggingface"] is None
    assert body["licensed_data"] is True
    # Microcosm's summary is relayed on standard error; only the receipt is on
    # standard output.
    assert "reconstructed graph schema" in captured.err
    assert json.loads(captured.out)["status"] == "succeeded"


def test_the_reconstruction_tool_runs_without_revision_when_none_is_given(
    tmp_path, collector, microcosm, operator_login
):
    build = build_before_1144(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    assert backfill(build, collector=collector) == EXIT_SUCCEEDED

    [run] = microcosm.runs()
    assert "--revision" not in run["arguments"]


def test_an_evidence_index_without_a_schema_is_refused_before_microcosm_runs(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = build_before_1144(tmp_path)
    (build / "execution.evidence.json").write_bytes(b'{"runs": []}')

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "--schema" in capsys.readouterr().err
    assert microcosm.runs() == []


def test_evidence_and_store_are_refused_for_a_build_without_a_schema(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = build_before_1144(tmp_path)

    exit_code = backfill(
        build, "--evidence", build / "execution.evidence.json", collector=collector
    )

    assert exit_code == EXIT_USAGE_ERROR
    assert "--evidence" in capsys.readouterr().err
    assert microcosm.runs() == []


def test_microcosm_refusing_a_directory_without_a_declaration_fails_the_command(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = tmp_path / "empty-build"
    build.mkdir()

    exit_code = backfill(build, "--build-id", BUILD_ID, collector=collector)

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert "graph.json" in capsys.readouterr().err
    assert collector.created == []


# --------------------------------------------------------------------------- #
# Provenance                                                                  #
# --------------------------------------------------------------------------- #


def test_the_build_id_recorded_in_the_candidate_manifest_is_used(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(
        tmp_path, records={"rowwise_candidate_manifest.json": {"build_id": BUILD_ID}}
    )
    collector.finish_on_completion = SUCCEEDED

    assert backfill(build, collector=collector) == EXIT_SUCCEEDED

    _, body = only_submission(collector)
    assert body["provenance"]["build_id"] == BUILD_ID


def test_a_given_build_id_must_agree_with_the_recorded_one(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, "--build-id", "uk-other-build", collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    error = capsys.readouterr().err
    assert "uk-other-build" in error
    assert BUILD_ID in error
    assert microcosm.runs() == []
    assert collector.created == []


def test_a_build_that_recorded_no_build_id_needs_one_given(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path, records={})

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "--build-id" in capsys.readouterr().err
    assert microcosm.runs() == []


def test_a_given_build_id_names_a_build_that_recorded_none(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(tmp_path, records={"build.json": {"kind": "old"}})
    collector.finish_on_completion = SUCCEEDED

    exit_code = backfill(build, "--build-id", "uk-early-build-7", collector=collector)

    assert exit_code == EXIT_SUCCEEDED
    _, body = only_submission(collector)
    assert body["provenance"]["build_id"] == "uk-early-build-7"
    assert body["provenance"]["run_id"] == "uk-early-build-7"


def test_records_naming_different_builds_are_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(
        tmp_path,
        records={
            "build.json": {"build_id": BUILD_ID},
            "rowwise_candidate_manifest.json": {"build_id": "uk-another-build"},
        },
    )

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    error = capsys.readouterr().err
    assert BUILD_ID in error
    assert "uk-another-build" in error
    assert microcosm.runs() == []


@pytest.mark.parametrize(
    "record_text",
    [
        "[]",
        "{not json",
        json.dumps({"build_id": "not a safe id"}),
        "[" * 100_000 + "]" * 100_000,
    ],
    ids=["not an object", "not JSON", "unsafe build ID", "nested too deeply"],
)
@pytest.mark.usefixtures("operator_login")
def test_a_record_that_cannot_be_read_is_refused(
    tmp_path, collector, microcosm, capsys, record_text
):
    build = finished_build(tmp_path, records={})
    (build / "build.json").write_text(record_text)

    exit_code = backfill(build, "--build-id", BUILD_ID, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "build.json" in capsys.readouterr().err
    assert microcosm.runs() == []


def test_a_linked_build_record_is_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path, records={})
    record = tmp_path / "record-elsewhere.json"
    record.write_text(json.dumps({"build_id": BUILD_ID}))
    (build / "build.json").symlink_to(record)

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_BUILD_UNUSABLE
    assert "build.json" in capsys.readouterr().err
    assert microcosm.runs() == []


def test_run_id_and_release_options_are_sent(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    exit_code = backfill(
        build,
        "--run-id",
        "uk-staging-run:7",
        "--release",
        "microcosm-uk-2024-25-national",
        collector=collector,
    )

    assert exit_code == EXIT_SUCCEEDED
    _, body = only_submission(collector)
    assert body["provenance"] == {
        "run_id": "uk-staging-run:7",
        "build_id": BUILD_ID,
        "country_code": "UK",
        "release": "microcosm-uk-2024-25-national",
        "huggingface": None,
    }


@pytest.mark.parametrize(
    "option_and_value",
    [
        ("--build-id", "uk build"),
        ("--run-id", "-starts-with-a-dash"),
        ("--release", "release/with/slashes"),
        ("--timeout", "0"),
    ],
    ids=["build ID", "run ID", "release", "timeout"],
)
@pytest.mark.usefixtures("operator_login")
def test_unusable_option_values_are_usage_errors(
    tmp_path, collector, microcosm, capsys, option_and_value
):
    option, value = option_and_value
    build = finished_build(tmp_path)

    exit_code = backfill(build, f"{option}={value}", collector=collector)

    assert exit_code == EXIT_USAGE_ERROR
    assert option in capsys.readouterr().err
    assert microcosm.runs() == []


# --------------------------------------------------------------------------- #
# What Microcosm's command does                                               #
# --------------------------------------------------------------------------- #


def test_a_refusal_by_microcosm_is_relayed_and_nothing_is_submitted(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    microcosm.fault("refuse")

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert "target row's figures" in capsys.readouterr().err
    assert collector.exchange_requests == []
    assert collector.created == []


def test_an_interpreter_that_cannot_run_fails_the_command(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, collector=collector, python=tmp_path / "no-python")

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert "no-python" in capsys.readouterr().err
    assert collector.created == []


@pytest.mark.parametrize(
    "unwritten_output",
    [
        (finished_build, "extra-file", "graph.orrery.json"),
        (finished_build, "no-overlay", "graph.execution.json"),
        (finished_build, "no-schema", "graph.schema.json"),
        (build_before_1144, "overlay", "graph.execution.json"),
        (build_before_1144, "no-schema", "graph.schema.json"),
    ],
    ids=[
        "unknown file",
        "inputs without overlay",
        "inputs without schema",
        "reconstruction with overlay",
        "reconstruction without schema",
    ],
)
@pytest.mark.usefixtures("operator_login")
def test_output_microcosm_never_writes_is_refused(
    tmp_path, collector, microcosm, capsys, unwritten_output
):
    make_build, fault, named = unwritten_output
    build = make_build(tmp_path)
    microcosm.fault(fault)

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert named in capsys.readouterr().err
    assert collector.created == []


def test_microcosm_writing_no_output_directory_fails_the_command(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    microcosm.fault("no-output")

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_MICROCOSM_FAILED
    assert "nothing was submitted" in capsys.readouterr().err
    assert collector.created == []


def test_microcosm_writes_into_a_temporary_directory_removed_at_exit(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(tmp_path)
    collector.finish_on_completion = SUCCEEDED

    assert backfill(build, collector=collector) == EXIT_SUCCEEDED

    [run] = microcosm.runs()
    output = Path(option_values(run["arguments"])["--output"])
    assert build.resolve() not in output.parents
    assert not output.exists()
    assert not output.parent.exists()


def test_the_temporary_directory_is_removed_when_microcosm_fails(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(tmp_path)
    microcosm.fault("extra-file")

    assert backfill(build, collector=collector) == EXIT_MICROCOSM_FAILED

    [run] = microcosm.runs()
    output = Path(option_values(run["arguments"])["--output"])
    assert not output.parent.exists()


def test_keep_inputs_keeps_what_microcosm_wrote(
    tmp_path, collector, microcosm, operator_login
):
    build = finished_build(tmp_path)
    kept = tmp_path / "kept-inputs"
    collector.finish_on_completion = SUCCEEDED

    assert backfill(build, "--keep-inputs", kept, collector=collector) == EXIT_SUCCEEDED

    [run] = microcosm.runs()
    assert option_values(run["arguments"])["--output"] == str(kept.resolve())
    [upstream] = build.glob("upstream-*.json")
    assert sorted(path.name for path in kept.iterdir()) == sorted(
        ["graph.execution.json", "graph.schema.json", upstream.name]
    )


def test_keep_inputs_inside_the_build_directory_is_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(
        build, "--keep-inputs", build / "kept-inputs", collector=collector
    )

    assert exit_code == EXIT_USAGE_ERROR
    assert "--keep-inputs" in capsys.readouterr().err
    assert microcosm.runs() == []
    assert not (build / "kept-inputs").exists()


@pytest.mark.usefixtures("operator_login")
def test_keep_inputs_inside_the_build_directory_spelled_in_other_case_is_refused(
    tmp_path, collector, microcosm, capsys
):
    build = finished_build(tmp_path)
    other_case = build.parent / build.name.upper()
    if not other_case.exists():
        pytest.skip("The file system tells names apart by case.")

    exit_code = backfill(
        build, "--keep-inputs", other_case / "kept-inputs", collector=collector
    )

    assert exit_code == EXIT_USAGE_ERROR
    assert "--keep-inputs" in capsys.readouterr().err
    assert microcosm.runs() == []
    assert not (build / "kept-inputs").exists()


def test_keep_inputs_naming_an_existing_path_is_refused(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    kept = tmp_path / "kept-inputs"
    kept.mkdir()

    exit_code = backfill(build, "--keep-inputs", kept, collector=collector)

    assert exit_code == EXIT_USAGE_ERROR
    assert "--keep-inputs" in capsys.readouterr().err
    assert microcosm.runs() == []


# --------------------------------------------------------------------------- #
# A dry run                                                                   #
# --------------------------------------------------------------------------- #


def test_a_dry_run_prints_the_planned_submission_and_sends_nothing(
    tmp_path, collector, microcosm, no_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, "--dry-run", collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUCCEEDED, captured.err
    planned = json.loads(captured.out)
    assert planned["kind"] == "orrery-inputs"
    assert planned["provenance"]["build_id"] == BUILD_ID
    assert planned["provenance"]["huggingface"] is None
    assert {file["role"] for file in planned["files"]} == {
        "schema",
        "execution_overlay",
        "upstream",
    }
    schema = next(file for file in planned["files"] if file["role"] == "schema")
    assert schema["sha256"] == sha256((build / "graph.schema.json").read_bytes())
    assert len(microcosm.runs()) == 1
    assert collector.exchange_requests == []
    assert collector.created == []


# --------------------------------------------------------------------------- #
# What the collector answers                                                  #
# --------------------------------------------------------------------------- #


def test_a_rejected_submission_prints_its_receipt_and_names_the_reason(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.finish_on_completion = UNUSABLE

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED
    receipt = json.loads(captured.out)
    assert receipt["status"] == "rejected"
    assert receipt["rejection"]["code"] == "orrery_inputs_unusable"
    assert "orrery_inputs_unusable" in captured.err


def test_a_submission_the_collector_refuses_fails_the_command(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.create_statuses = [422]

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED
    assert "422" in captured.err
    assert captured.out == ""


def test_no_final_status_within_the_timeout_names_the_submission(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_COLLECTOR_UNAVAILABLE
    [submission_id] = collector.submissions
    assert collector.completed == [submission_id]
    assert submission_id in captured.err
    # It never waited the whole timeout: the next check was due after it.
    assert "--timeout" in captured.err
    assert "within" not in captured.err
    assert captured.out == ""


def test_a_refused_status_request_leaves_the_final_status_unknown(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.status_answers = [422]

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED
    [submission_id] = collector.submissions
    assert submission_id in captured.err
    assert "COLLECTOR_REFUSED_422" in captured.err
    assert "not known" in captured.err
    assert "final status for" not in captured.err
    assert captured.out == ""


def test_a_submission_another_user_created_is_not_called_unsent(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.create_statuses = [(403, "submission_owned_by_another_user")]

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_SUBMISSION_NOT_SUCCEEDED
    assert "another Hugging Face user" in error
    assert "nothing was submitted" not in error.lower()


def test_a_collector_without_intake_leaves_the_command_unfinished(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.intake = "off"

    exit_code = backfill(build, collector=collector)

    assert exit_code == EXIT_COLLECTOR_UNAVAILABLE
    error = capsys.readouterr().err
    assert "COLLECTOR_INTAKE_NOT_ENABLED" in error
    # The collector asks for an hour; the command stopped at once.
    assert "--timeout" in error
    assert "within" not in error
    assert collector.created == []


def test_an_unreachable_collector_leaves_the_command_unfinished(
    tmp_path, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(
        build, "--development-collector-url", UNREACHABLE_COLLECTOR_URL
    )

    assert exit_code == EXIT_COLLECTOR_UNAVAILABLE
    assert "COLLECTOR_UNAVAILABLE" in capsys.readouterr().err


def test_a_machine_without_a_login_cannot_submit(
    tmp_path, collector, microcosm, no_login, capsys
):
    build = finished_build(tmp_path)

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert "HF_TOKEN" in captured.err
    # The login is checked before Microcosm's command spends its time.
    assert microcosm.runs() == []
    assert collector.created == []


def test_a_refused_login_cannot_submit(
    tmp_path, collector, microcosm, operator_login, capsys
):
    build = finished_build(tmp_path)
    collector.exchange_status = 403

    exit_code = backfill(build, collector=collector)

    captured = capsys.readouterr()
    assert exit_code == EXIT_REJECTED_CREDENTIAL
    assert SYNTHETIC_HUGGING_FACE_TOKEN not in captured.err
    assert collector.created == []


@pytest.mark.usefixtures("operator_login")
def test_a_login_that_cannot_be_sent_says_so(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    build = finished_build(tmp_path)
    monkeypatch.setenv("HF_TOKEN", f"{SYNTHETIC_HUGGING_FACE_TOKEN}\nsecond-part")

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_REJECTED_CREDENTIAL
    assert "cannot be sent" in error
    assert SYNTHETIC_HUGGING_FACE_TOKEN not in error
    assert collector.exchange_requests == []


@pytest.mark.usefixtures("operator_login")
def test_a_given_collector_token_is_named_as_what_stops_the_submission(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    build = finished_build(tmp_path)
    set_variables(monkeypatch, given_token_variables(collector.origin))

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert GIVEN_TOKEN_VARIABLES[0] in error
    assert "only writes telemetry" in error
    assert "synthetic-telemetry-token" not in error
    assert microcosm.runs() == []
    assert collector.created == []


@pytest.mark.usefixtures("operator_login")
def test_a_given_collector_token_for_another_collector_is_named(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    build = finished_build(tmp_path)
    set_variables(monkeypatch, given_token_variables("https://collector.example"))

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert "another collector" in error
    assert "module settings" not in error
    assert microcosm.runs() == []


@pytest.mark.usefixtures("operator_login")
def test_unusable_given_token_variables_are_named(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    build = finished_build(tmp_path)
    monkeypatch.setenv(GIVEN_TOKEN_VARIABLES[0], "synthetic-telemetry-token")

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_MISSING_CREDENTIAL
    assert "must be set together" in error
    assert GIVEN_TOKEN_VARIABLES[1] in error
    assert "synthetic-telemetry-token" not in error
    assert microcosm.runs() == []


@pytest.mark.usefixtures("operator_login")
def test_an_unexpected_error_names_only_its_type_and_removes_the_inputs(
    tmp_path, collector, microcosm, monkeypatch, capsys
):
    from microcosm_emitter.submissions import backfill as backfill_module

    def fail_with_the_credential(*arguments, **options):
        error_message = f"an error quoting {SYNTHETIC_HUGGING_FACE_TOKEN}"
        raise RuntimeError(error_message)

    monkeypatch.setattr(
        backfill_module, "deliver_to_collector", fail_with_the_credential
    )
    build = finished_build(tmp_path)

    exit_code = backfill(build, collector=collector)

    error = capsys.readouterr().err
    assert exit_code == EXIT_UNEXPECTED_FAILURE
    assert "RuntimeError" in error
    assert SYNTHETIC_HUGGING_FACE_TOKEN not in error
    [run] = microcosm.runs()
    assert not Path(option_values(run["arguments"])["--output"]).parent.exists()


def test_the_help_says_a_staged_build_gets_a_second_document(capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["backfill-orrery", "--help"])

    assert exit_info.value.code == 0
    assert "second" in capsys.readouterr().out
