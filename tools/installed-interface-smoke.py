"""Start the separately installed emitter from a build environment without it."""

import sys
from importlib.metadata import distribution
from importlib.util import find_spec
from pathlib import Path


def main(emitter_command: str) -> None:
    """Start the emitter at ``emitter_command`` from a build environment and use it.

    The environment must lack the emitter package, and the interface package must
    have no dependencies and ship its protocol fixtures. Asked for the telemetry,
    Orrery and Hugging Face modules, the started emitter must run the telemetry
    and Hugging Face modules at the interface's version (it has no Orrery module
    since 0.20.0, so the interface's Orrery calls answer as unavailable), accept
    telemetry and a run file, create its hand-over database, and exit with 0 once
    the client closes. The interface's command calls then read the same emitter:
    ``version`` reports the interface's version and protocol version 1, and
    ``status`` lists the run the client recorded.
    """
    assert find_spec("microcosm_emitter") is None, "the build must not hold it"
    interface = distribution("microcosm-emitter-interface")
    assert not interface.requires, interface.requires
    from microcosm_emitter_interface import (
        EmitterClient,
        EmitterStatus,
        EmitterVersion,
        HuggingFaceSettings,
        OrrerySettings,
        RunFile,
        StageRunFiles,
        TelemetryRun,
        TelemetrySettings,
        emitter_status,
        emitter_version,
    )
    from microcosm_emitter_interface.protocol_fixtures import protocol_fixtures

    assert protocol_fixtures(1), "protocol fixtures must ship in the wheel"
    directory = Path.cwd() / "interface-graph"
    directory.mkdir()
    (directory / "graph.schema.json").write_text('{"synthetic":true}')
    client = EmitterClient.start(
        telemetry=TelemetrySettings(
            run=TelemetryRun("interface-wheel", "UK", "installed"),
            development_collector_url="http://127.0.0.1:1",
        ),
        orrery=OrrerySettings(
            development_collector_url="http://127.0.0.1:1",
            publication_origin="http://127.0.0.1:1",
        ),
        # Without a credential (removed by check-installed.py) the module
        # queues hand-overs and never contacts the Hub.
        hugging_face=HuggingFaceSettings(),
        spool_path=Path.cwd() / "interface.sqlite3",
        command=emitter_command,
        # A clean install compiles dependency bytecode on first use.
        startup_timeout=15,
    )
    assert client.available, client.startup_error
    try:
        assert client.modules == {"telemetry", "huggingface"}
        assert client.emitter_version == interface.version
        assert client.telemetry.transition_stage("compile")
        assert client.telemetry.complete()
        roles = {"graph.schema.json": "schema"}
        assert client.orrery_inventory(directory, roles) is None
        receipt = client.hand_over_orrery_inputs(
            directory,
            {"version": 1, "publication_id": "interface-wheel", "files": []},
            wait_seconds=0,
        )
        assert receipt["status"] == "failed", receipt
        assert receipt["error_code"] == "local_service_unavailable", receipt
        progress = Path.cwd() / "progress.json"
        progress.write_text('{"stage":"created"}')
        staged = client.stage_run_files(
            StageRunFiles(
                repository="policyengine/installed-check",
                run_id="interface-wheel",
                files=(RunFile("progress.json", progress),),
                flush=True,
            )
        )
        assert staged["status"] == "recorded"
        assert staged["pending_files"] == 1
        # The installed module keeps hand-overs in their own database, created
        # from the migrations shipped in the wheel, next to the spool database.
        assert (Path.cwd() / "interface.handovers.sqlite3").is_file()
    finally:
        process = client._process
        client.close()
    assert process is not None
    assert process.process.wait(timeout=20) == 0
    # A clean install compiles dependency bytecode on first use.
    described = emitter_version(command=emitter_command, timeout=60)
    assert isinstance(described, EmitterVersion), described
    assert described.emitter_version == interface.version, described
    assert described.protocol_versions is not None, described
    assert 1 in described.protocol_versions, described
    status = emitter_status(
        command=emitter_command,
        event_queue_file=Path.cwd() / "interface.sqlite3",
        timeout=60,
    )
    assert isinstance(status, EmitterStatus), status
    assert [run.run_id for run in status.runs] == ["interface-wheel"], status


if __name__ == "__main__":
    main(sys.argv[1])
