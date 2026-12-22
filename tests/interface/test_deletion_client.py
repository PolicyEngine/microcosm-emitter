"""Typed deletions of staged bundles, and what a client reports for each emitter."""

import re
import time

import pytest
from fake_hugging_face import PRIVATE_REPOSITORY

from microcosm_emitter.huggingface.service.module import HuggingFaceModule
from microcosm_emitter_interface.bundles import (
    STAGED_BUNDLE_DELETION,
    DeleteStagedBundle,
    handover_identifier,
    unavailable_deletion_receipt,
)
from microcosm_emitter_interface.client import EmitterClient
from microcosm_emitter_interface.protocol import SETTLED_STATUSES
from microcosm_emitter_interface.transport import SocketTransport

BUNDLE_FILES = {
    "staged/uk-run-1/microcosm_uk_2024_25.h5": b"rows",
    "staged/uk-run-1/staged_manifest.json": b"{}",
}


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"prefix": "releases"}, "prefix must be 'staged'."),
        ({"prefix": "runs"}, "prefix must be 'staged'."),
        ({"prefix": "staged/older"}, "prefix must be 'staged'."),
        ({"repository": "fixture"}, "repository must be a Hugging Face"),
        ({"run_id": "../uk-run-1"}, "run_id must match"),
        ({"inventory_name": "a/b.json"}, "inventory_name must be a bare file name."),
        ({"request_id": ""}, "request_id must match"),
        ({"commit_message": " "}, "commit_message must be nonempty when given."),
    ],
    ids=[
        "releases",
        "runs",
        "staged-folder",
        "repository",
        "run-id",
        "inventory-name",
        "request-id",
        "commit-message",
    ],
)
def test_deletions_that_break_the_rules_cannot_be_built(changes, message):
    fields = {"repository": PRIVATE_REPOSITORY, "run_id": "uk-run-1", **changes}
    with pytest.raises(ValueError, match=re.escape(message)):
        DeleteStagedBundle(**fields)


def test_a_deletion_message_names_its_folder_and_inventory():
    request = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY, run_id="uk-run-1", request_id="cleanup-1"
    )
    assert request.message() == {
        "protocol_version": 1,
        "command": "delete_staged_bundle",
        "request_id": "cleanup-1",
        "repository": PRIVATE_REPOSITORY,
        "prefix": "staged",
        "run_id": "uk-run-1",
        "inventory_name": "staged_manifest.json",
    }
    assert request.folder == "staged/uk-run-1"
    assert request.handover_id() == handover_identifier(
        STAGED_BUNDLE_DELETION, request.message()
    )
    with_message = DeleteStagedBundle(
        repository=PRIVATE_REPOSITORY,
        run_id="uk-run-1",
        request_id="cleanup-1",
        commit_message="Delete an expired bundle",
    )
    assert with_message.message()["commit_message"] == "Delete an expired bundle"
    # Each request is its own hand-over, so a folder staged again after a
    # deletion can be deleted again.
    later = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    assert later.request_id != request.request_id
    assert later.handover_id() != request.handover_id()


def test_a_settled_deletion_is_not_waited_for():
    assert {"deleted", "already_absent"} <= SETTLED_STATUSES


def test_a_client_deletes_a_staged_bundle_and_waits_for_its_commit(emitter_with_hub):
    client, hub = emitter_with_hub
    hub.write_directly(PRIVATE_REPOSITORY, BUNDLE_FILES)
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    receipt = client.delete_staged_bundle(request, wait_seconds=20)
    assert receipt["status"] == "deleted", receipt
    deletion = hub.commits(PRIVATE_REPOSITORY)[-1]
    assert (receipt["revision"], receipt["deleted_files"]) == (deletion.oid, 2)
    assert deletion.deleted == sorted(BUNDLE_FILES)
    assert client.staged_bundle_deletion_receipt(request.handover_id()) == receipt
    started = time.monotonic()
    assert client.delete_staged_bundle(request, wait_seconds=20) == receipt
    assert time.monotonic() - started < 5


def test_a_client_reports_a_deletion_to_an_emitter_without_it_as_unavailable(
    emitter_with_hub, monkeypatch
):
    """An emitter released before deletions refuses the command as unknown."""
    client, hub = emitter_with_hub
    hub.write_directly(PRIVATE_REPOSITORY, BUNDLE_FILES)
    before = hub.commits(PRIVATE_REPOSITORY)
    current_handlers = HuggingFaceModule._query_handlers

    def released_handlers(module):
        handlers = current_handlers(module)
        del handlers["delete_staged_bundle"]
        return handlers

    monkeypatch.setattr(HuggingFaceModule, "_query_handlers", released_handlers)
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")

    receipt = client.delete_staged_bundle(request, wait_seconds=1)

    assert receipt == {
        "handover_id": request.handover_id(),
        "status": "unavailable",
        "error_code": None,
        "attempts": 0,
        "repository": PRIVATE_REPOSITORY,
        "folder": "staged/uk-run-1",
        "revision": None,
        "deleted_files": 0,
    }
    assert receipt == unavailable_deletion_receipt(request)
    assert client.last_failure.reason == "not_accepted"
    assert client.staged_bundle_deletion_receipt(request.handover_id()) is None
    assert hub.commits(PRIVATE_REPOSITORY) == before


def test_a_client_without_the_module_reports_a_deletion_unavailable(
    tmp_path, in_thread_emitter
):
    client = EmitterClient(
        in_thread_emitter(
            SocketTransport(tmp_path / "unused.sock"),
            {"modules": ["telemetry"], "protocol_versions": [1]},
        )
    )
    request = DeleteStagedBundle(repository=PRIVATE_REPOSITORY, run_id="uk-run-1")
    receipt = client.delete_staged_bundle(request, wait_seconds=1)
    assert (receipt["status"], receipt["handover_id"]) == (
        "unavailable",
        request.handover_id(),
    )
    assert client.last_failure.reason == "emitter_unavailable"
    assert client.staged_bundle_deletion_receipt(request.handover_id()) is None
