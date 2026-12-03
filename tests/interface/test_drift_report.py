"""The drift report request: its folder, files and path rules."""

import hashlib
import json
from pathlib import Path

import pytest

from microcosm_emitter_interface.drift import (
    DriftFile,
    WriteDriftReport,
    drift_manifest_violation,
    drift_path_violations,
    unavailable_drift_receipt,
)
from microcosm_emitter_interface.identifiers import (
    RESERVED_PREFIXES,
    repository_prefix,
)

REPOSITORY = "policyengine/fixture-private"
RELEASE = "fixture-release"
BUILD = "fixture-build"
MODEL = "policyengine-uk"
VERSION = "2.50.0"
FOLDER = f"drift/{RELEASE}/{BUILD}/{MODEL}_{VERSION}"


def drift_file(directory: Path, name: str, role: str, content: bytes) -> DriftFile:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_bytes(content)
    return DriftFile(
        name=name,
        role=role,
        local_path=directory / name,
        sha256=hashlib.sha256(content).hexdigest(),
        bytes=len(content),
    )


def manifest_file(directory: Path, **names: str) -> DriftFile:
    content = json.dumps(
        {"release": RELEASE, "build": BUILD, "model": MODEL, "model_version": VERSION}
        | names
    ).encode()
    return drift_file(directory, "drift_manifest.json", "drift_manifest", content)


def report(directory: Path, **changes) -> WriteDriftReport:
    values = {
        "repository": REPOSITORY,
        "release": RELEASE,
        "build": BUILD,
        "model": MODEL,
        "model_version": VERSION,
        "files": (
            manifest_file(directory),
            drift_file(directory, "targets.json", "calibration_targets", b"[]"),
        ),
    }
    values.update(changes)
    return WriteDriftReport(**values)


def test_the_folder_joins_the_model_and_its_version_with_an_underscore(tmp_path):
    request = report(tmp_path)
    assert request.folder == FOLDER


@pytest.mark.parametrize("version", ["2.50.0", "2.0rc1", "1.0.post1.dev2", "3"])
def test_normalized_versions_are_accepted(tmp_path, version):
    assert report(tmp_path, model_version=version).folder.endswith(f"_{version}")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("model", "PolicyEngine-UK"),
        ("model", "policyengine_uk"),
        ("model", "policyengine--uk"),
        ("model", "policyengine-uk==2.50.0"),
        ("model_version", "2.050.0"),
        ("model_version", "1!2.0"),
        ("model_version", "2.0+local"),
        ("model_version", "v2.0"),
        ("model_version", "2.0-rc1"),
        ("model_version", ""),
        ("release", "../releases"),
        ("build", "a/b"),
    ],
)
def test_names_that_are_not_normalized_are_refused(tmp_path, field, value):
    with pytest.raises(ValueError, match=field.split("_")[0]):
        report(tmp_path, **{field: value})


def test_a_report_has_exactly_one_drift_manifest(tmp_path):
    targets = drift_file(tmp_path, "targets.json", "calibration_targets", b"[]")
    with pytest.raises(ValueError, match="drift_manifest"):
        report(tmp_path, files=(targets,))
    wrong_role = drift_file(
        tmp_path, "drift_manifest.json", "calibration_targets", b"{}"
    )
    with pytest.raises(ValueError, match="drift_manifest"):
        report(tmp_path, files=(wrong_role, targets))
    second = drift_file(tmp_path, "other.json", "drift_manifest", b"{}")
    with pytest.raises(ValueError, match="drift_manifest"):
        report(tmp_path, files=(manifest_file(tmp_path), second))
    with pytest.raises(ValueError, match="once"):
        report(tmp_path, files=(manifest_file(tmp_path), targets, targets))


@pytest.mark.parametrize(
    "name", ["tables/targets.json", "latest.json", "../x.json", ".git", ".cache"]
)
def test_drift_files_are_bare_names_and_never_pointer_files(tmp_path, name):
    with pytest.raises(ValueError, match=r"drift file name|pointer"):
        DriftFile(
            name=name,
            role="calibration_targets",
            local_path=tmp_path / "targets.json",
            sha256="0" * 64,
            bytes=0,
        )


def test_the_message_names_the_report_and_each_file_by_absolute_path(tmp_path):
    request = report(tmp_path, request_id="fixture-request")
    message = request.message()
    assert message == {
        "protocol_version": 1,
        "command": "write_drift_report",
        "request_id": "fixture-request",
        "repository": REPOSITORY,
        "release": RELEASE,
        "build": BUILD,
        "model": MODEL,
        "model_version": VERSION,
        "files": [
            {
                "name": item.name,
                "role": item.role,
                "local_path": str(item.local_path.resolve()),
                "sha256": item.sha256,
                "bytes": item.bytes,
            }
            for item in request.files
        ],
    }
    assert request.handover_id()
    assert report(tmp_path).request_id != report(tmp_path).request_id


def test_drift_paths_inside_the_releases_folder_or_outside_the_report_are_refused():
    violations = drift_path_violations(
        [
            f"releases/{RELEASE}/{BUILD}/targets.json",
            "releases.json",
            f"drift/{RELEASE}/{BUILD}/other_1.0/targets.json",
            f"{FOLDER}/latest.json",
            f"{FOLDER}/targets.json",
        ],
        folder=FOLDER,
    )
    assert [
        (violation.code, violation.message.split(" ")[0]) for violation in violations
    ] == [
        ("OUTSIDE_DRIFT_FOLDER", f"drift/{RELEASE}/{BUILD}/other_1.0/targets.json"),
        ("POINTER_FILE_WRITE", f"{FOLDER}/latest.json"),
        ("OUTSIDE_DRIFT_FOLDER", "releases.json"),
        ("INSIDE_RELEASES_FOLDER", f"releases/{RELEASE}/{BUILD}/targets.json"),
    ]


def test_a_report_folder_outside_the_drift_folder_is_refused():
    violations = drift_path_violations(["reports/x/targets.json"], folder="reports/x")
    assert [violation.code for violation in violations] == ["OUTSIDE_DRIFT_FOLDER"]


def test_a_manifest_must_name_the_report(tmp_path):
    request = report(tmp_path)
    assert (
        drift_manifest_violation(request.files[0].local_path.read_bytes(), request)
        is None
    )
    for content in (
        json.dumps({"release": RELEASE, "build": BUILD, "model": MODEL}).encode(),
        json.dumps(
            {
                "release": RELEASE,
                "build": "other",
                "model": MODEL,
                "model_version": VERSION,
            }
        ).encode(),
        b"[]",
        b"not json",
    ):
        violation = drift_manifest_violation(content, request)
        assert violation is not None
        assert violation.code == "DRIFT_MANIFEST_MISMATCH"


def test_staging_requests_may_not_write_under_drift():
    assert "drift" in RESERVED_PREFIXES
    with pytest.raises(ValueError, match="drift"):
        repository_prefix("drift/fixture-run")
    assert repository_prefix("drifting") == "drifting"


def test_an_unavailable_receipt_names_the_report(tmp_path):
    request = report(tmp_path)
    receipt = unavailable_drift_receipt(request)
    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "unavailable",
        "error_code": None,
        "message": None,
        "commit": None,
        "repository": REPOSITORY,
        "release": RELEASE,
        "build": BUILD,
        "model": MODEL,
        "model_version": VERSION,
        "folder": FOLDER,
        "attempts": 0,
    }
