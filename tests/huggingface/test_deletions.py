"""Deleting a staged bundle's folder: one commit on the head it read, and no other file.

A deletion is a commit only: the bundle's files stay in the repository's
history and in its storage.
"""

import hashlib
import json

import pytest
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError
from sqlalchemy import select
from sqlalchemy.orm import Session

from microcosm_emitter.core.handover_models import HandoverJob
from microcosm_emitter_interface.bundles import (
    STAGED_BUNDLE_DELETION,
    BundleFile,
    DeleteStagedBundle,
    StageDatasetBundle,
)

#: The files a staged bundle leaves in the repository, by name.
BUNDLE_CONTENTS = {
    "microcosm_uk_2024_25.h5": b"synthetic h5 bytes",
    "microcosm_uk_2024_25.diagnostics.json": b'{"schema_version":8}',
    "staged_manifest.json": b'{"files":{}}',
    "sha256sums.txt": b"fixture  microcosm_uk_2024_25.h5\n",
}


def staged_folder_files(folder, names=tuple(BUNDLE_CONTENTS)):
    """Return a staged bundle's files under ``folder``, by repository path."""
    return {f"{folder}/{name}": BUNDLE_CONTENTS[name] for name in names}


def write_bundle(controls, folder="staged/uk-run-1", names=tuple(BUNDLE_CONTENTS)):
    """Commit a bundle's files under ``folder`` as another writer would."""
    controls.hub.write_directly(
        PRIVATE_REPOSITORY, staged_folder_files(folder, names), "Stage a bundle"
    )


def hand_over(controls, request):
    return controls.module.query(request.message())["receipt"]


def receipt_of(controls, handover_id):
    return controls.module.query(
        {
            "protocol_version": 1,
            "command": "handover_receipt",
            "handover_id": handover_id,
        }
    )["receipt"]


def cycle(controls):
    controls.module.delivery.run_cycle()


def head(controls):
    return controls.hub.repositories[PRIVATE_REPOSITORY].head


def commits_since(controls, oid):
    commits = controls.hub.commits(PRIVATE_REPOSITORY)
    oids = [commit.oid for commit in commits]
    return commits[oids.index(oid) + 1 :]


def deletion_jobs(controls):
    with Session(controls.module.queue._engine) as session:
        return list(
            session.scalars(
                select(HandoverJob).where(HandoverJob.kind == STAGED_BUNDLE_DELETION)
            )
        )


def create_commit_calls(controls):
    return [
        arguments
        for method, arguments in controls.hub.calls
        if method == "create_commit"
    ]


def test_a_deletion_removes_only_its_bundle_folder_in_one_commit(hugging_face_module):
    controls = hugging_face_module
    write_bundle(controls)
    # A folder whose name starts with the same run ID, another run's bundle,
    # and the run's own progress files all stay.
    write_bundle(controls, "staged/uk-run-10")
    write_bundle(controls, "staged/uk-run-2")
    controls.hub.write_directly(
        PRIVATE_REPOSITORY,
        {"runs/uk-run-1/progress.json": b"{}", "releases.json": b"{}"},
    )
    before = head(controls)
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")

    receipt = hand_over(controls, request)

    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "pending",
        "error_code": None,
        "attempts": 0,
        "repository": PRIVATE_REPOSITORY,
        "folder": "staged/uk-run-1",
        "revision": None,
        "deleted_files": 0,
    }
    cycle(controls)
    (commit,) = commits_since(controls, before.oid)
    removed = sorted(staged_folder_files("staged/uk-run-1"))
    assert commit.parent == before.oid
    assert commit.message == "Delete staged bundle staged/uk-run-1"
    assert commit.deleted == removed
    assert commit.added == {}
    assert commit.files == {
        path: content for path, content in before.files.items() if path not in removed
    }
    (call,) = create_commit_calls(controls)
    assert call["operations"] == ["staged/uk-run-1/"]
    assert call["parent_commit"] == before.oid
    assert receipt_of(controls, request.handover_id()) == {
        **receipt,
        "status": "deleted",
        "attempts": 1,
        "revision": commit.oid,
        "deleted_files": len(removed),
    }


def test_a_deletion_uses_its_commit_message_and_inventory_name(hugging_face_module):
    controls = hugging_face_module
    controls.hub.write_directly(
        PRIVATE_REPOSITORY,
        {
            "staged/uk-run-1/bundle_inventory.json": b"{}",
            "staged/uk-run-1/microcosm_uk_2024_25.h5": b"rows",
        },
    )
    request = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY,
        run_id="uk-run-1",
        inventory_name="bundle_inventory.json",
        commit_message="Delete an expired bundle",
    )
    hand_over(controls, request)
    cycle(controls)
    assert head(controls).message == "Delete an expired bundle"
    assert receipt_of(controls, request.handover_id())["deleted_files"] == 2


def test_a_deletion_on_a_moved_head_is_retried_on_the_new_head(hugging_face_module):
    controls = hugging_face_module
    write_bundle(controls)
    staged = head(controls)
    controls.hub.run_before_next_commit(
        lambda: controls.hub.write_directly(PRIVATE_REPOSITORY, {"other.json": b"{}"})
    )
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    hand_over(controls, request)
    cycle(controls)
    other, deletion = commits_since(controls, staged.oid)
    assert deletion.parent == other.oid
    assert [call["parent_commit"] for call in create_commit_calls(controls)] == [
        staged.oid,
        other.oid,
    ]
    assert "other.json" in deletion.files
    assert not any(path.startswith("staged/uk-run-1/") for path in deletion.files)
    receipt = receipt_of(controls, request.handover_id())
    assert (receipt["status"], receipt["revision"], receipt["attempts"]) == (
        "deleted",
        deletion.oid,
        1,
    )


@pytest.mark.parametrize("prefix", ["releases", "runs", "staged/older"])
def test_a_deletion_refuses_every_prefix_but_staged(hugging_face_module, prefix):
    controls = hugging_face_module
    write_bundle(controls, f"{prefix}/uk-run-1")
    before = head(controls)
    with pytest.raises(ValueError, match="prefix"):
        DeleteStagedBundle(
            repository=PRIVATE_REPOSITORY, run_id="uk-run-1", prefix=prefix
        )
    # An emitter refuses the same request from a client that skips the check.
    message = {
        **DeleteStagedBundle(
            repository=PRIVATE_REPOSITORY, run_id="uk-run-1"
        ).message(),
        "prefix": prefix,
    }

    receipt = controls.module.query(message)["receipt"]

    assert receipt == {
        "handover_id": "",
        "status": "refused",
        "error_code": "INVALID_REQUEST",
        "attempts": 0,
        "repository": PRIVATE_REPOSITORY,
        "folder": "",
        "revision": None,
        "deleted_files": 0,
    }
    assert deletion_jobs(controls) == []
    cycle(controls)
    assert head(controls) == before


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("repository", "not a repository"),
        ("run_id", "../uk-run-1"),
        ("run_id", None),
        ("inventory_name", "folder/staged_manifest.json"),
        ("request_id", ""),
        ("commit_message", "   "),
        ("protocol_version", 99),
    ],
)
def test_a_deletion_with_an_invalid_field_is_refused(hugging_face_module, key, value):
    controls = hugging_face_module
    write_bundle(controls)
    message = {
        **DeleteStagedBundle(
            repository=PRIVATE_REPOSITORY, run_id="uk-run-1"
        ).message(),
        key: value,
    }
    receipt = controls.module.query(message)["receipt"]
    assert (receipt["status"], receipt["handover_id"]) == ("refused", "")
    assert receipt["error_code"] == (
        "UNSUPPORTED_PROTOCOL_VERSION"
        if key == "protocol_version"
        else "INVALID_REQUEST"
    )
    assert deletion_jobs(controls) == []


@pytest.mark.parametrize(
    ("names", "inventory_name"),
    [
        (("microcosm_uk_2024_25.h5", "sha256sums.txt"), "staged_manifest.json"),
        (tuple(BUNDLE_CONTENTS), "other_manifest.json"),
    ],
    ids=["no-inventory", "another-inventory-name"],
)
def test_a_folder_without_its_inventory_is_not_deleted(
    hugging_face_module, names, inventory_name
):
    controls = hugging_face_module
    write_bundle(controls, names=names)
    before = head(controls)
    request = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY, run_id="uk-run-1", inventory_name=inventory_name
    )
    assert hand_over(controls, request)["status"] == "pending"
    cycle(controls)
    assert head(controls) == before
    assert create_commit_calls(controls) == []
    receipt = receipt_of(controls, request.handover_id())
    assert (receipt["status"], receipt["error_code"], receipt["attempts"]) == (
        "refused",
        "NOT_A_STAGED_BUNDLE",
        1,
    )
    assert (receipt["revision"], receipt["deleted_files"]) == (None, 0)
    # Final: never attempted again.
    controls.clock.advance(3_600)
    cycle(controls)
    assert receipt_of(controls, request.handover_id())["attempts"] == 1


def bundle_request(controls, run_id):
    """Return a bundle hand-over for ``staged/<run_id>``, with its files on disk."""
    directory = controls.tmp_path / run_id
    directory.mkdir()
    roles = {
        "microcosm_uk_2024_25.h5": "dataset",
        "staged_manifest.json": "staged_manifest",
    }
    files = []
    for name, role in roles.items():
        content = json.dumps({"run_id": run_id, "name": name}).encode()
        (directory / name).write_bytes(content)
        files.append(
            BundleFile(
                name=name,
                role=role,
                local_path=directory / name,
                sha256=hashlib.sha256(content).hexdigest(),
                bytes=len(content),
            )
        )
    return StageDatasetBundle(
        repository=PRIVATE_REPOSITORY, run_id=run_id, files=tuple(files)
    )


def test_a_deletion_waits_for_no_pending_bundle(hugging_face_module):
    """A bundle still being handed over on this machine refuses the deletion.

    Otherwise the deletion could land first and the bundle be uploaded after
    it. A pending bundle of another folder refuses nothing.
    """
    controls = hugging_face_module
    bundle = bundle_request(controls, "uk-run-1")
    assert hand_over(controls, bundle)["status"] == "pending"
    other = bundle_request(controls, "uk-run-2")
    assert hand_over(controls, other)["status"] == "pending"
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")

    receipt = hand_over(controls, request)

    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "refused",
        "error_code": "BUNDLE_HAND_OVER_PENDING",
        "attempts": 0,
        "repository": PRIVATE_REPOSITORY,
        "folder": "staged/uk-run-1",
        "revision": None,
        "deleted_files": 0,
    }
    assert deletion_jobs(controls) == []
    assert receipt_of(controls, request.handover_id()) is None
    # The other folder's deletion is not held back by uk-run-2's bundle.
    unrelated = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-3")
    assert hand_over(controls, unrelated)["status"] == "pending"
    # Once the bundle has landed, the same request is accepted and deletes it.
    cycle(controls)
    assert receipt_of(controls, bundle.handover_id())["status"] == "uploaded"
    assert hand_over(controls, request)["status"] == "pending"
    # One job per repository per cycle: uk-run-2's bundle, uk-run-3's
    # deletion, then this one, each after the spacing between commits.
    for _ in range(5):
        controls.clock.advance(11)
        cycle(controls)
    assert receipt_of(controls, request.handover_id())["status"] == "deleted"
    assert not any(path.startswith("staged/uk-run-1/") for path in head(controls).files)


def test_deleting_an_absent_bundle_makes_no_commit(hugging_face_module):
    controls = hugging_face_module
    write_bundle(controls, "staged/uk-run-2")
    before = head(controls)
    request = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY, run_id="uk-run-1", request_id="cleanup-1"
    )
    hand_over(controls, request)
    cycle(controls)
    assert head(controls) == before
    assert create_commit_calls(controls) == []
    first = receipt_of(controls, request.handover_id())
    assert (first["status"], first["error_code"], first["attempts"]) == (
        "already_absent",
        None,
        1,
    )
    assert (first["revision"], first["deleted_files"]) == (None, 0)

    # The same request again, as after a lost answer, returns the first
    # receipt and queues nothing.
    again = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY, run_id="uk-run-1", request_id="cleanup-1"
    )
    assert hand_over(controls, again) == first
    controls.clock.advance(3_600)
    cycle(controls)
    assert receipt_of(controls, request.handover_id()) == first
    assert len(deletion_jobs(controls)) == 1


@pytest.mark.parametrize(
    ("method", "error_code"),
    [
        ("repo_info", "REPOSITORY_UNAVAILABLE"),
        ("list_repo_files", "REPOSITORY_UNAVAILABLE"),
        ("create_commit", "UPLOAD_FAILED"),
    ],
)
def test_hub_failures_keep_a_deletion_pending_and_are_retried(
    hugging_face_module, method, error_code
):
    controls = hugging_face_module
    write_bundle(controls)
    before = head(controls)
    controls.hub.fail_next(method, FakeHubHTTPError(503))
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    hand_over(controls, request)
    cycle(controls)
    receipt = receipt_of(controls, request.handover_id())
    assert (receipt["status"], receipt["error_code"], receipt["attempts"]) == (
        "pending",
        error_code,
        1,
    )
    assert head(controls) == before
    controls.clock.advance(2)
    cycle(controls)
    receipt = receipt_of(controls, request.handover_id())
    assert (receipt["status"], receipt["error_code"]) == ("deleted", None)


def test_a_deletion_without_a_credential_stays_pending(hugging_face_module):
    controls = hugging_face_module
    write_bundle(controls)
    controls.remove_credential()
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    hand_over(controls, request)
    cycle(controls)
    receipt = receipt_of(controls, request.handover_id())
    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "pending",
        "error_code": "CREDENTIAL_MISSING",
        "attempts": 1,
        "repository": PRIVATE_REPOSITORY,
        "folder": "staged/uk-run-1",
        "revision": None,
        "deleted_files": 0,
    }
    controls.restore_credential()
    controls.clock.advance(2)
    cycle(controls)
    assert receipt_of(controls, request.handover_id())["status"] == "deleted"


def test_a_deletion_whose_commit_answer_was_lost_is_already_absent(
    hugging_face_module,
):
    # The commit lands, but its answer is lost: the retry finds the folder
    # empty, so the receipt is already_absent and names no commit.
    controls = hugging_face_module
    write_bundle(controls)
    before = head(controls)
    controls.hub.fail_after_next_commit(FakeHubHTTPError(503))
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    hand_over(controls, request)
    cycle(controls)
    (deletion_commit,) = commits_since(controls, before.oid)
    receipt = receipt_of(controls, request.handover_id())
    assert (receipt["status"], receipt["error_code"]) == ("pending", "UPLOAD_FAILED")

    controls.clock.advance(11)
    cycle(controls)
    receipt = receipt_of(controls, request.handover_id())
    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "already_absent",
        "error_code": None,
        "attempts": 2,
        "repository": PRIVATE_REPOSITORY,
        "folder": "staged/uk-run-1",
        "revision": None,
        "deleted_files": 0,
    }
    assert head(controls) == deletion_commit
    assert len(create_commit_calls(controls)) == 1


def test_a_queued_deletion_that_cannot_be_read_back_fails(hugging_face_module):
    # A queued request that no longer passes the rules (here, a row whose
    # prefix was changed to releases) is never delivered.
    controls = hugging_face_module
    write_bundle(controls, "releases/uk-run-1")
    before = head(controls)
    request = {
        **DeleteStagedBundle(
            repository=PRIVATE_REPOSITORY, run_id="uk-run-1"
        ).message(),
        "prefix": "releases",
    }
    controls.module.queue.enqueue_job(
        handover_id="queued-deletion",
        kind=STAGED_BUNDLE_DELETION,
        target=PRIVATE_REPOSITORY,
        request=request,
        receipt={"handover_id": "queued-deletion", "status": "pending"},
        now=controls.module.clock(),
    )
    cycle(controls)
    receipt = receipt_of(controls, "queued-deletion")
    assert (receipt["status"], receipt["error_code"], receipt["attempts"]) == (
        "failed",
        "INVALID_REQUEST",
        1,
    )
    assert head(controls) == before
    assert create_commit_calls(controls) == []


@pytest.mark.parametrize(
    ("change", "folder"),
    [
        ({"prefix": None}, ""),
        ({"run_id": None}, ""),
        ({"repository": "policyengine/another-repository"}, "staged/uk-run-1"),
    ],
    ids=["no-prefix", "no-run-id", "another-repository"],
)
def test_a_queued_deletion_that_does_not_match_its_row_fails(
    hugging_face_module, change, folder
):
    # A queued row missing a folder field, or whose request names another
    # repository than the row's, settles as failed and deletes nothing.
    controls = hugging_face_module
    write_bundle(controls)
    before = head(controls)
    message = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY, run_id="uk-run-1"
    ).message()
    request = {
        key: value for key, value in {**message, **change}.items() if value is not None
    }
    controls.module.queue.enqueue_job(
        handover_id="queued-deletion",
        kind=STAGED_BUNDLE_DELETION,
        target=PRIVATE_REPOSITORY,
        request=request,
        receipt={"handover_id": "queued-deletion", "status": "pending"},
        now=controls.module.clock(),
    )
    cycle(controls)
    assert receipt_of(controls, "queued-deletion") == {
        "handover_id": "queued-deletion",
        "status": "failed",
        "error_code": "INVALID_REQUEST",
        "attempts": 1,
        "repository": PRIVATE_REPOSITORY,
        "folder": folder,
        "revision": None,
        "deleted_files": 0,
    }
    assert head(controls) == before
    assert create_commit_calls(controls) == []
