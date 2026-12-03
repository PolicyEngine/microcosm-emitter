"""The drift writer: one write-once folder per report, beside the build folders."""

import hashlib
import json

import pytest
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError

from microcosm_emitter.huggingface.service.drift import (
    apply_drift_report,
    deliver_drift_report,
)
from microcosm_emitter.huggingface.service.hub import DatasetRepository
from microcosm_emitter.huggingface.service.releases import (
    RELEASE_CHANGE_EXPIRY_SECONDS,
    apply_release_change,
)
from microcosm_emitter_interface.drift import DriftFile, WriteDriftReport
from microcosm_emitter_interface.publication import (
    PublishRelease,
    ReleaseFile,
    WithdrawBuild,
)

NATIONAL = "microcosm-uk-2024-25-national"
BUILD = "uk-frs-calibration-attempt-20261014T214443Z-d12ff9b3"
OTHER_BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
MODEL = "policyengine-uk"
VERSION = "2.50.0"
FOLDER = f"drift/{NATIONAL}/{BUILD}/{MODEL}_{VERSION}"


def files_in(directory, contents, file_type):
    directory.mkdir(parents=True, exist_ok=True)
    files = []
    for name, (role, content) in contents.items():
        (directory / name).write_bytes(content)
        files.append(
            file_type(
                name=name,
                role=role,
                local_path=directory / name,
                sha256=hashlib.sha256(content).hexdigest(),
                bytes=len(content),
            )
        )
    return tuple(files)


def publish(hub, tmp_path, build, *, make_current=True):
    manifest = json.dumps({"release": NATIONAL, "build": build}).encode()
    request = PublishRelease(
        repository=PRIVATE_REPOSITORY,
        release=NATIONAL,
        build=build,
        release_role="national_default",
        make_current=make_current,
        files=files_in(
            tmp_path / "release" / build,
            {
                "release_manifest.json": ("release_manifest", manifest),
                "dataset.h5": ("dataset", b"rows"),
            },
            ReleaseFile,
        ),
    )
    outcome = apply(hub, request)
    assert outcome.status == "published"
    return outcome


def apply(hub, request):
    repository = DatasetRepository(PRIVATE_REPOSITORY, hub)
    if isinstance(request, WriteDriftReport):
        return apply_drift_report(repository, request)
    return apply_release_change(
        repository, request, published_at="2026-12-03T00:00:00+00:00"
    )


def drift_report(tmp_path, *, targets=b'{"targets": []}', manifest=None, **changes):
    values = {
        "repository": PRIVATE_REPOSITORY,
        "release": NATIONAL,
        "build": BUILD,
        "model": MODEL,
        "model_version": VERSION,
    }
    values.update(changes)
    named = {
        "release": values["release"],
        "build": values["build"],
        "model": values["model"],
        "model_version": values["model_version"],
    }
    contents = {
        "drift_manifest.json": (
            "drift_manifest",
            json.dumps(manifest or named, indent=2).encode(),
        ),
        "calibration_targets.json": ("calibration_targets", targets),
        "headline_totals.json": ("headline_totals", b'{"net_income": 1}'),
    }
    directory = tmp_path / "drift" / values["build"] / values["model_version"]
    return WriteDriftReport(files=files_in(directory, contents, DriftFile), **values)


def written(request):
    return {
        f"{request.folder}/{item.name}": item.local_path.read_bytes()
        for item in request.files
    }


def test_a_report_is_written_once_beside_the_build_folders_in_one_commit(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    before = hub.files(PRIVATE_REPOSITORY)
    head_before = hub.repositories[PRIVATE_REPOSITORY].head.oid
    request = drift_report(tmp_path)

    outcome = apply(hub, request)

    assert (outcome.status, outcome.error_code) == ("published", None)
    commit = hub.commits(PRIVATE_REPOSITORY)[-1]
    assert outcome.commit == commit.oid
    assert commit.parent == head_before
    assert commit.added == written(request)
    assert all(path.startswith(f"{FOLDER}/") for path in commit.added)
    assert commit.message == (
        f"Write the drift report of build {BUILD} of {NATIONAL} under {MODEL} {VERSION}"
    )
    after = hub.files(PRIVATE_REPOSITORY)
    assert {path: after[path] for path in before} == before
    (create_commit,) = [
        arguments
        for method, arguments in hub.calls
        if method == "create_commit"
        and arguments["commit_message"].startswith("Write the drift report")
    ]
    assert create_commit["parent_commit"] == head_before


def test_a_report_for_a_build_that_is_not_listed_is_refused(hub, tmp_path):
    outcome = apply(hub, drift_report(tmp_path))
    assert (outcome.status, outcome.error_code) == ("refused", "BUILD_NOT_LISTED")
    publish(hub, tmp_path, OTHER_BUILD)
    outcome = apply(hub, drift_report(tmp_path))
    assert (outcome.status, outcome.error_code) == ("refused", "BUILD_NOT_LISTED")
    assert not any(path.startswith("drift/") for path in hub.files(PRIVATE_REPOSITORY))


def test_a_report_for_a_withdrawn_build_is_refused(hub, tmp_path):
    publish(hub, tmp_path, BUILD, make_current=False)
    publish(hub, tmp_path, OTHER_BUILD)
    withdrawal = WithdrawBuild(
        repository=PRIVATE_REPOSITORY, release=NATIONAL, build=BUILD
    )
    assert apply(hub, withdrawal).status == "published"
    outcome = apply(hub, drift_report(tmp_path))
    assert (outcome.status, outcome.error_code) == ("refused", "BUILD_WITHDRAWN")
    assert not any(path.startswith("drift/") for path in hub.files(PRIVATE_REPOSITORY))


def test_a_report_of_a_listed_build_that_is_not_current_is_written(hub, tmp_path):
    publish(hub, tmp_path, BUILD, make_current=False)
    assert apply(hub, drift_report(tmp_path)).status == "published"


def test_writing_the_same_report_again_reports_the_commit_that_added_it(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    first = apply(hub, drift_report(tmp_path))
    # Another commit moves the head on, so the receipt must name the report's.
    publish(hub, tmp_path, OTHER_BUILD, make_current=False)
    commits = len(hub.commits(PRIVATE_REPOSITORY))
    again = apply(hub, drift_report(tmp_path / "again"))
    assert (again.status, again.commit) == ("published", first.commit)
    assert len(hub.commits(PRIVATE_REPOSITORY)) == commits


def test_another_report_for_a_written_folder_is_refused(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    first = drift_report(tmp_path)
    assert apply(hub, first).status == "published"
    files_before = hub.files(PRIVATE_REPOSITORY)
    outcome = apply(hub, drift_report(tmp_path / "other", targets=b"[1]"))
    assert (outcome.status, outcome.error_code) == ("refused", "DRIFT_FOLDER_EXISTS")
    assert hub.files(PRIVATE_REPOSITORY) == files_before


def test_a_folder_holding_other_file_names_is_refused(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    hub.write_directly(PRIVATE_REPOSITORY, {f"{FOLDER}/drift_manifest.json": b"{}"})
    outcome = apply(hub, drift_report(tmp_path))
    assert (outcome.status, outcome.error_code) == ("refused", "DRIFT_FOLDER_EXISTS")


def test_reports_under_other_model_versions_are_separate_folders(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    assert apply(hub, drift_report(tmp_path)).status == "published"
    later = drift_report(tmp_path, model_version="2.51.0")
    assert apply(hub, later).status == "published"
    assert f"drift/{NATIONAL}/{BUILD}/{MODEL}_2.51.0/drift_manifest.json" in hub.files(
        PRIVATE_REPOSITORY
    )


def test_a_manifest_naming_another_report_is_refused(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    request = drift_report(
        tmp_path,
        manifest={
            "release": NATIONAL,
            "build": BUILD,
            "model": MODEL,
            "model_version": "2.49.0",
        },
    )
    outcome = apply(hub, request)
    assert (outcome.status, outcome.error_code) == (
        "refused",
        "DRIFT_MANIFEST_MISMATCH",
    )
    assert not any(path.startswith("drift/") for path in hub.files(PRIVATE_REPOSITORY))


@pytest.mark.parametrize("build", [BUILD, OTHER_BUILD], ids=["existing", "new"])
def test_the_writer_refuses_a_path_inside_a_build_folder(
    hub, tmp_path, monkeypatch, build
):
    publish(hub, tmp_path, BUILD)
    files_before = hub.files(PRIVATE_REPOSITORY)
    # Only a defect could point a report into a build folder; the writer's own
    # check refuses it, whether or not that build folder exists.
    monkeypatch.setattr(
        WriteDriftReport,
        "folder",
        property(lambda request: f"releases/{NATIONAL}/{build}"),
    )
    outcome = apply(hub, drift_report(tmp_path))
    assert (outcome.status, outcome.error_code) == ("refused", "INSIDE_RELEASES_FOLDER")
    assert hub.files(PRIVATE_REPOSITORY) == files_before


def test_a_report_that_loses_a_race_is_written_on_the_new_head(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    other = drift_report(tmp_path / "other", model_version="2.49.0")
    hub.run_before_next_commit(lambda: apply(hub, other))
    outcome = apply(hub, drift_report(tmp_path))
    assert outcome.status == "published"
    commits = hub.commits(PRIVATE_REPOSITORY)
    assert commits[-1].oid == outcome.commit
    assert commits[-1].parent == commits[-2].oid
    assert commits[-2].message.endswith(f"{MODEL} 2.49.0")


@pytest.mark.parametrize(
    ("method", "error_code"),
    [("repo_info", "REPOSITORY_UNAVAILABLE"), ("create_commit", "UPLOAD_FAILED")],
)
def test_hub_failures_leave_the_report_pending_for_a_retry(
    hub, tmp_path, method, error_code
):
    publish(hub, tmp_path, BUILD)
    hub.fail_next(method, FakeHubHTTPError(503))
    request = drift_report(tmp_path)
    outcome = apply(hub, request)
    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "pending",
        error_code,
        True,
    )
    assert apply(hub, request).status == "published"


def test_a_written_report_is_reported_after_its_build_is_withdrawn(hub, tmp_path):
    publish(hub, tmp_path, BUILD, make_current=False)
    publish(hub, tmp_path, OTHER_BUILD)
    first = apply(hub, drift_report(tmp_path))
    assert first.status == "published"
    # A retry whose earlier commit landed finds its folder, even once the
    # build has been withdrawn since.
    withdrawal = WithdrawBuild(
        repository=PRIVATE_REPOSITORY, release=NATIONAL, build=BUILD
    )
    assert apply(hub, withdrawal).status == "published"
    again = apply(hub, drift_report(tmp_path / "again"))
    assert (again.status, again.commit) == ("published", first.commit)


def test_a_written_report_waits_until_the_hub_names_the_commit_that_added_it(
    hub, tmp_path, monkeypatch
):
    publish(hub, tmp_path, BUILD)
    first = apply(hub, drift_report(tmp_path))
    publish(hub, tmp_path, OTHER_BUILD, make_current=False)
    with monkeypatch.context() as patched:
        patched.setattr(hub, "get_paths_info", lambda *_, **__: [])
        unknown = apply(hub, drift_report(tmp_path / "again"))
    assert (unknown.status, unknown.error_code, unknown.commit, unknown.retry) == (
        "pending",
        "REPOSITORY_UNAVAILABLE",
        None,
        True,
    )
    again = apply(hub, drift_report(tmp_path / "again"))
    assert (again.status, again.commit) == ("published", first.commit)


@pytest.mark.parametrize(
    ("failure", "written_first", "error_code"),
    [
        (("repo_info", AttributeError("sha")), False, "REPOSITORY_UNAVAILABLE"),
        (("get_paths_info", KeyError("path")), True, "REPOSITORY_UNAVAILABLE"),
        (("create_commit", KeyError("oid")), False, "UPLOAD_FAILED"),
    ],
    ids=["head", "existing-folder", "commit"],
)
def test_unexpected_hub_answers_leave_the_report_pending(
    hub, tmp_path, failure, written_first, error_code
):
    publish(hub, tmp_path, BUILD)
    if written_first:
        assert apply(hub, drift_report(tmp_path / "first")).status == "published"
    method, error = failure
    hub.fail_next(method, error)
    request = drift_report(tmp_path)
    outcome = apply(hub, request)
    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "pending",
        error_code,
        True,
    )
    assert apply(hub, request).status == "published"


def test_after_an_hour_only_a_report_that_landed_is_published(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    landed = drift_report(tmp_path)
    first = apply(hub, landed)
    repository = DatasetRepository(PRIVATE_REPOSITORY, hub)
    late = RELEASE_CHANGE_EXPIRY_SECONDS + 1

    def deliver(request):
        return deliver_drift_report(
            repository, request.message(), {}, requested_at=0.0, now=late
        )

    # Its commit landed though the answer was lost: the receipt names it.
    assert (deliver(landed).status, deliver(landed).commit) == (
        "published",
        first.commit,
    )
    never_written = drift_report(tmp_path / "never", model_version="2.51.0")
    assert deliver(never_written).error_code == "REQUEST_EXPIRED"
    missing = drift_report(tmp_path / "missing", model_version="2.52.0")
    missing.files[1].local_path.unlink()
    assert deliver(missing).error_code == "REQUEST_EXPIRED"


def test_a_written_report_is_reported_when_releases_json_is_unreadable(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    first = apply(hub, drift_report(tmp_path))
    hub.write_directly(PRIVATE_REPOSITORY, {"releases.json": b"not json"})
    again = apply(hub, drift_report(tmp_path / "again"))
    assert (again.status, again.commit) == ("published", first.commit)


def test_a_landed_report_is_published_after_its_uncopied_files_change(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    request = drift_report(tmp_path)
    first = apply(hub, request)
    # Its commit landed though the answer was lost; then the caller rewrote
    # one file and deleted another, which were not copied at hand-over.
    totals = next(item for item in request.files if item.name == "headline_totals.json")
    totals.local_path.write_bytes(b"X" * totals.bytes)
    rewritten = apply(hub, request)
    assert (rewritten.status, rewritten.commit) == ("published", first.commit)
    totals.local_path.unlink()
    deleted = apply(hub, request)
    assert (deleted.status, deleted.commit) == ("published", first.commit)


def test_a_file_changed_after_the_hand_over_is_refused(hub, tmp_path):
    publish(hub, tmp_path, BUILD)
    request = drift_report(tmp_path)
    totals = next(item for item in request.files if item.name == "headline_totals.json")
    totals.local_path.write_bytes(b"X" * totals.bytes)
    outcome = apply(hub, request)
    assert (outcome.status, outcome.error_code) == (
        "refused",
        "PRESERVED_BYTES_CHANGED",
    )


def queue(controls, request):
    return controls.module.query(request.message())["receipt"]


def receipt_of(controls, handover_id):
    """Return the hand-over's latest receipt, or an empty dict if it has none."""
    receipt = controls.module.query(
        {
            "protocol_version": 1,
            "command": "handover_receipt",
            "handover_id": handover_id,
        }
    )["receipt"]
    return receipt or {}


def test_module_queues_a_report_and_reports_its_receipt(hugging_face_module):
    controls = hugging_face_module
    publish(controls.hub, controls.tmp_path, BUILD)
    request = drift_report(controls.tmp_path)
    contents = written(request)

    receipt = queue(controls, request)
    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "pending",
        "error_code": None,
        "message": None,
        "commit": None,
        "repository": PRIVATE_REPOSITORY,
        "release": NATIONAL,
        "build": BUILD,
        "model": MODEL,
        "model_version": VERSION,
        "folder": FOLDER,
        "attempts": 0,
    }
    # The small files were copied at hand-over: the caller may delete them.
    for item in request.files:
        item.local_path.unlink()
    controls.module.delivery.run_cycle()

    receipt = receipt_of(controls, request.handover_id())
    commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1]
    assert (receipt.get("status"), receipt.get("commit"), receipt.get("attempts")) == (
        "published",
        commit.oid,
        1,
    )
    assert commit.added == contents
    # Sending it again, after its copied files were deleted, returns its receipt.
    assert queue(controls, request) == receipt


def test_module_refuses_a_manifest_naming_another_report_without_queueing_it(
    hugging_face_module,
):
    controls = hugging_face_module
    publish(controls.hub, controls.tmp_path, BUILD)
    request = drift_report(
        controls.tmp_path,
        manifest={
            "release": NATIONAL,
            "build": OTHER_BUILD,
            "model": MODEL,
            "model_version": VERSION,
        },
    )
    receipt = queue(controls, request)
    assert (
        receipt.get("status"),
        receipt.get("error_code"),
        receipt.get("handover_id"),
    ) == ("refused", "DRIFT_MANIFEST_MISMATCH", "")
    commits = len(controls.hub.commits(PRIVATE_REPOSITORY))
    controls.module.delivery.run_cycle()
    assert len(controls.hub.commits(PRIVATE_REPOSITORY)) == commits


def test_module_refuses_a_malformed_report_without_queueing_it(hugging_face_module):
    controls = hugging_face_module
    message = drift_report(controls.tmp_path).message()
    message["model_version"] = "2.50.0+local"
    receipt = controls.module.query(message)["receipt"]
    assert (
        receipt.get("status"),
        receipt.get("error_code"),
        receipt.get("model_version"),
        receipt.get("folder"),
    ) == ("refused", "INVALID_REQUEST", "2.50.0+local", "")


def test_a_report_still_pending_after_an_hour_is_refused(hugging_face_module):
    controls = hugging_face_module
    publish(controls.hub, controls.tmp_path, BUILD)
    commits = len(controls.hub.commits(PRIVATE_REPOSITORY))
    controls.remove_credential()
    request = drift_report(controls.tmp_path)
    queue(controls, request)
    controls.module.delivery.run_cycle()
    pending = receipt_of(controls, request.handover_id())
    assert (pending.get("status"), pending.get("error_code")) == (
        "pending",
        "CREDENTIAL_MISSING",
    )
    controls.clock.advance(RELEASE_CHANGE_EXPIRY_SECONDS + 1)
    controls.module.delivery.run_cycle()
    expired = receipt_of(controls, request.handover_id())
    assert (expired.get("status"), expired.get("error_code")) == (
        "refused",
        "REQUEST_EXPIRED",
    )
    controls.restore_credential()
    controls.module.delivery.run_cycle()
    assert len(controls.hub.commits(PRIVATE_REPOSITORY)) == commits


def test_a_refused_report_is_written_when_requested_again_after_its_cause_is_gone(
    hugging_face_module,
):
    controls = hugging_face_module
    request = drift_report(controls.tmp_path)
    queue(controls, request)
    controls.module.delivery.run_cycle()
    refused = receipt_of(controls, request.handover_id())
    assert (refused.get("status"), refused.get("error_code")) == (
        "refused",
        "BUILD_NOT_LISTED",
    )
    publish(controls.hub, controls.tmp_path, BUILD)
    assert queue(controls, request) == refused
    again = drift_report(controls.tmp_path / "again")
    assert again.handover_id() != request.handover_id()
    queue(controls, again)
    controls.module.delivery.run_cycle()
    assert receipt_of(controls, again.handover_id()).get("status") == "published"


def test_a_report_goes_at_the_next_cycle_without_waiting_for_commit_spacing(
    hugging_face_module,
):
    controls = hugging_face_module
    publish(controls.hub, controls.tmp_path, BUILD)
    first = drift_report(controls.tmp_path)
    second = drift_report(controls.tmp_path / "later", model_version="2.51.0")
    queue(controls, first)
    queue(controls, second)
    controls.module.delivery.run_cycle()
    controls.clock.advance(1)
    controls.module.delivery.run_cycle()
    assert receipt_of(controls, first.handover_id()).get("status") == "published"
    assert receipt_of(controls, second.handover_id()).get("status") == "published"
