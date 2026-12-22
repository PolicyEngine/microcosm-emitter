"""Delete one staged bundle's folder in one commit on the head it read.

A deletion is a commit only: the folder leaves the newest version, and the
bundle's files stay in the repository's history and in its storage. Nothing
under ``releases/`` or ``runs/`` can be in reach, since ``DeleteStagedBundle``
accepts only the prefix ``staged``, so the release checks of
``microcosm_emitter_interface.releases`` (which concern only ``releases/`` and
``latest*.json`` pointer files) are not run.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

import httpx

from microcosm_emitter.huggingface.service.hub import (
    MAX_PARENT_CONFLICT_ATTEMPTS,
    REPOSITORY_UNAVAILABLE,
    UPLOAD_FAILED,
    is_parent_conflict,
)

if TYPE_CHECKING:
    from microcosm_emitter.huggingface.service.hub import DatasetRepository
    from microcosm_emitter_interface.bundles import DeleteStagedBundle

#: The folder holds files, but not the bundle's inventory: it was not written
#: as a staged bundle, so nothing is deleted.
NOT_A_STAGED_BUNDLE = "NOT_A_STAGED_BUNDLE"
#: A bundle hand-over for the same folder is still pending on this machine:
#: the deletion could land first and the bundle be uploaded after it.
BUNDLE_HAND_OVER_PENDING = "BUNDLE_HAND_OVER_PENDING"
#: What a Hub call raises when the Hub fails or answers unexpectedly:
#: ``OSError`` covers ``huggingface_hub``'s HTTP errors and, before its 1.0,
#: every ``requests`` error; ``httpx.HTTPError`` its transport errors from
#: 1.0; ``ValueError`` its argument checks; and ``RuntimeError`` an answer
#: ``DatasetRepository`` cannot use. Anything else reaches the delivery
#: worker, which warns once and leaves the deletion to be retried once its
#: lease ends.
HUB_ERRORS = (OSError, httpx.HTTPError, ValueError, RuntimeError)

type DeletionStatus = Literal[
    "pending", "deleted", "already_absent", "refused", "failed"
]


@dataclass(frozen=True)
class DeletionOutcome:
    """One attempt's result: final unless ``retry``.

    ``revision`` is the deletion commit, and ``deleted_files`` the number of
    files it deleted.
    """

    status: DeletionStatus
    error_code: str | None = None
    revision: str | None = None
    retry: bool = False
    committed: bool = False
    deleted_files: int = 0


def deletion_receipt(
    status: DeletionStatus,
    *,
    repository: str,
    handover_id: str = "",
    folder: str = "",
    error_code: str | None = None,
) -> dict[str, Any]:
    """Return a deletion's receipt before any attempt: nothing deleted yet."""
    return {
        "handover_id": handover_id,
        "status": status,
        "error_code": error_code,
        "attempts": 0,
        "repository": repository,
        "folder": folder,
        "revision": None,
        "deleted_files": 0,
    }


def delete_staged_bundle(
    repository: DatasetRepository, request: DeleteStagedBundle
) -> DeletionOutcome:
    """Delete the bundle's folder once, or report why not; ``HUB_ERRORS`` never raise.

    Each attempt reads the head and its file list. A folder with no file is
    ``already_absent``, and one without the inventory file is ``refused`` with
    ``NOT_A_STAGED_BUNDLE``; otherwise every file under the folder is deleted
    in one commit with ``parent_commit`` set to that head. If another commit
    lands first, the attempt starts again from the new head. A retry after
    this deletion's own commit landed but its answer was lost finds the
    folder empty, so it too is ``already_absent``, with no commit.
    """
    folder = request.folder
    inventory = f"{folder}/{request.inventory_name}"
    message = request.commit_message or f"Delete staged bundle {folder}"
    for attempt in range(MAX_PARENT_CONFLICT_ATTEMPTS):
        try:
            head = repository.head_revision()
            paths = repository.list_files(revision=head)
        # Any failure reading the head or its files leaves the deletion
        # pending for a retry.
        except HUB_ERRORS:
            return DeletionOutcome("pending", REPOSITORY_UNAVAILABLE, retry=True)
        in_folder = [path for path in paths if path.startswith(f"{folder}/")]
        if not in_folder:
            return DeletionOutcome("already_absent")
        if inventory not in in_folder:
            return DeletionOutcome("refused", NOT_A_STAGED_BUNDLE)
        try:
            revision = repository.delete_folder(
                folder, message=message, parent_commit=head
            )
        # A failed commit is tried again after a parent conflict, and
        # otherwise leaves the deletion pending for a retry.
        except HUB_ERRORS as error:
            if is_parent_conflict(error) and attempt + 1 < MAX_PARENT_CONFLICT_ATTEMPTS:
                continue
            return DeletionOutcome("pending", UPLOAD_FAILED, retry=True)
        return DeletionOutcome(
            "deleted",
            revision=revision,
            committed=True,
            deleted_files=len(in_folder),
        )
    return DeletionOutcome("pending", UPLOAD_FAILED, retry=True)  # pragma: no cover
