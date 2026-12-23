"""Typed staged-dataset-bundle hand-overs, with each file's role named.

The build verifies its bundle against its manifest and writes the sidecars
(``staged_manifest.json``, ``sha256sums.txt``) as before, then hands the files
over by path with their roles and digests. The emitter writes them under
``<prefix>/<run_id>/`` in one commit, and is idempotent on the outputs'
digests: a repository copy of the bundle inventory (role ``staged_manifest``)
whose ``files`` equal the outputs' digests is ``already_staged``, and a
different one is refused as ``REMOTE_DIFFERS``.

Before answering, the emitter copies the bundle's small files into its queue,
smallest first, each of at most 32 MiB and together at most 64 MiB, after
checking that each holds exactly its declared size and SHA-256
(``FILE_SIZE_DIFFERS`` or ``FILE_DIGEST_DIFFERS`` otherwise). The receipt's
``copied_files`` names them. Once the call has returned, the build may
rewrite a copied file: the emitter uploads the bytes it copied. Every other
file is uploaded from its path, re-hashed first, and must stay unchanged
until the hand-over settles (``PRESERVED_BYTES_CHANGED`` otherwise).

``DeleteStagedBundle`` asks the emitter to delete one staged bundle's folder,
``staged/<run_id>/``, in one commit. A deletion is a commit only: the bundle's
files stay in the repository's history and in its storage, so they can still
be downloaded at the commit that added them, and a revert brings them back.

Constructing a request that breaks the rules raises ``ValueError``.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, NotRequired, TypedDict

from microcosm_emitter_interface.identifiers import (
    _SHA256,
    bare_file_name,
    new_request_id,
    repository_identifier,
    repository_prefix,
    role_identifier,
    safe_identifier,
)
from microcosm_emitter_interface.protocol import PROTOCOL_VERSION
from microcosm_emitter_interface.submissions import CollectorProvenance
from microcosm_emitter_interface.verification_reports import check_report_files

if TYPE_CHECKING:
    from collections.abc import Sequence

DEFAULT_BUNDLE_PREFIX: Final = "staged"
#: The file name of a bundle's inventory, Microcosm's ``STAGED_MANIFEST_FILENAME``.
DEFAULT_INVENTORY_NAME: Final = "staged_manifest.json"
#: The kind of hand-over that deletes a staged bundle's folder.
STAGED_BUNDLE_DELETION: Final = "staged_bundle_deletion"
#: The bundle's own inventory, compared with the repository copy.
BUNDLE_INVENTORY_ROLE: Final = "staged_manifest"
#: The build's manifest; it gains evidence after staging, so it is not an output.
BUILD_MANIFEST_ROLE: Final = "build_manifest"
#: The ``sha256sum`` listing written beside the bundle.
CHECKSUMS_ROLE: Final = "checksums"
SIDECAR_ROLES: Final = frozenset(
    {BUNDLE_INVENTORY_ROLE, BUILD_MANIFEST_ROLE, CHECKSUMS_ROLE}
)
#: Roles of outputs readers look for by role rather than by file name.
DATASET_ROLE: Final = "dataset"
CALIBRATION_DIAGNOSTICS_ROLE: Final = "calibration_diagnostics"


@dataclass(frozen=True)
class BundleFile:
    """One preserved file and what it is.

    Every role other than the sidecar roles (``staged_manifest``,
    ``build_manifest``, ``checksums``) marks an output, for example
    ``dataset``, ``calibration_diagnostics`` or ``verification_report``.
    """

    name: str
    role: str
    local_path: Path
    sha256: str
    bytes: int

    def __post_init__(self) -> None:
        """Raise ``ValueError`` for an invalid name, role, digest or size."""
        bare_file_name(self.name, label="bundle file name")
        role_identifier(self.role)
        if not isinstance(self.sha256, str) or not _SHA256.fullmatch(self.sha256):
            error_message = "sha256 must be a lowercase hexadecimal digest."
            raise ValueError(error_message)
        if (
            isinstance(self.bytes, bool)
            or not isinstance(self.bytes, int)
            or self.bytes < 0
        ):
            error_message = "bytes must be a nonnegative integer."
            raise ValueError(error_message)


def check_bundle_files(files: Sequence[BundleFile]) -> None:
    """Raise ``ValueError`` unless the files together form a valid bundle.

    Each name appears once, exactly one file has the role ``staged_manifest``,
    at most one each has ``build_manifest`` and ``checksums``, and at least one
    file has another role, which marks an output. At most one file has the
    role ``verification_report``, and it is named ``verification_report.json``,
    a name no file of another role has; it is an output, uploaded and
    compared with the others.
    """
    names = [item.name for item in files]
    if len(set(names)) != len(names):
        error_message = "A bundle names each file once."
        raise ValueError(error_message)
    roles = [item.role for item in files]
    if roles.count(BUNDLE_INVENTORY_ROLE) != 1:
        error_message = "A bundle has exactly one staged_manifest file."
        raise ValueError(error_message)
    for role in (BUILD_MANIFEST_ROLE, CHECKSUMS_ROLE):
        if roles.count(role) > 1:
            error_message = f"A bundle has at most one {role} file."
            raise ValueError(error_message)
    if all(role in SIDECAR_ROLES for role in roles):
        error_message = "A bundle has at least one output file."
        raise ValueError(error_message)
    check_report_files(files, holder="bundle")


@dataclass(frozen=True)
class StageDatasetBundle:
    """Hand over a finished build's bundle for ``<prefix>/<run_id>/``.

    The files are written in the order given, in one commit whose message
    defaults to Microcosm's ``Stage <run_id> under <prefix>/<run_id>``.

    With ``collector``, the emitter also submits the calibration diagnostics
    and Orrery inputs the bundle names to the collector, once the Hugging
    Face commit lands and while its collector submissions are switched on
    (``HuggingFaceSettings.collector_submissions``).
    """

    repository: str
    run_id: str
    files: Sequence[BundleFile]
    prefix: str = DEFAULT_BUNDLE_PREFIX
    commit_message: str | None = None
    collector: CollectorProvenance | None = None
    protocol_version: int = field(default=PROTOCOL_VERSION, repr=False)

    def __post_init__(self) -> None:
        """Store ``files`` as a tuple; raise ``ValueError`` if a field is invalid.

        The repository, run ID and prefix must follow the identifier rules, the
        files must be ``BundleFile`` values that pass ``check_bundle_files``, a
        given ``commit_message`` must be a string that is not empty or only
        whitespace, and a given ``collector``
        must be a ``CollectorProvenance``.
        """
        repository_identifier(self.repository)
        safe_identifier(self.run_id, label="run_id")
        repository_prefix(self.prefix)
        object.__setattr__(self, "files", tuple(self.files))
        if any(not isinstance(item, BundleFile) for item in self.files):
            error_message = "files must be BundleFile values."
            raise ValueError(error_message)
        check_bundle_files(self.files)
        if self.commit_message is not None and (
            not isinstance(self.commit_message, str) or not self.commit_message.strip()
        ):
            error_message = "commit_message must be nonempty when given."
            raise ValueError(error_message)
        if self.collector is not None and not isinstance(
            self.collector, CollectorProvenance
        ):
            error_message = "collector must be a CollectorProvenance value."
            raise ValueError(error_message)

    @property
    def remote_prefix(self) -> str:
        """The bundle's folder in the repository, ``<prefix>/<run_id>``."""
        return f"{self.prefix}/{self.run_id}"

    def message(self) -> dict[str, Any]:
        """Return the ``stage_dataset_bundle`` request, with absolute local paths.

        The ``collector`` key is present only when ``collector`` is given.
        """
        message = {
            "protocol_version": self.protocol_version,
            "command": "stage_dataset_bundle",
            "repository": self.repository,
            "run_id": self.run_id,
            "prefix": self.prefix,
            "files": [
                {
                    "name": item.name,
                    "role": item.role,
                    "local_path": str(Path(item.local_path).resolve()),
                    "sha256": item.sha256,
                    "bytes": item.bytes,
                }
                for item in self.files
            ],
            "commit_message": self.commit_message,
        }
        # Only when given, so a bundle without it keeps its message and
        # hand-over ID.
        if self.collector is not None:
            message["collector"] = self.collector.message()
        return message

    def handover_id(self) -> str:
        """Return the hand-over identifier the emitter also computes for this bundle."""
        return handover_identifier("dataset_bundle", self.message())


@dataclass(frozen=True)
class DeleteStagedBundle:
    """Delete one staged bundle's folder, ``<prefix>/<run_id>/``, in one commit.

    The emitter deletes every file under the folder, and no other file, in one
    commit on the head it read, with the message ``commit_message`` or
    ``Delete staged bundle <prefix>/<run_id>``. It deletes only a folder that
    holds the bundle's inventory, ``inventory_name``
    (``NOT_A_STAGED_BUNDLE`` otherwise), and reports ``already_absent``
    without a commit when the folder holds no file. Only the prefix
    ``staged`` is accepted, so neither ``releases/`` nor the run files under
    ``runs/`` can be deleted.

    Each request has a ``request_id``, a new random one unless the caller
    gives one, so deleting a folder that was staged again after an earlier
    deletion is a new hand-over, while sending the same request again (for
    example after its answer was lost) returns its receipt.
    """

    repository: str
    run_id: str
    prefix: str = DEFAULT_BUNDLE_PREFIX
    inventory_name: str = DEFAULT_INVENTORY_NAME
    request_id: str = field(default_factory=new_request_id)
    commit_message: str | None = None
    protocol_version: int = field(default=PROTOCOL_VERSION, repr=False)

    def __post_init__(self) -> None:
        """Raise ``ValueError`` if a field is invalid.

        The repository, run ID and request ID must follow the identifier
        rules, the prefix must be ``staged``, the inventory name a bare file
        name, and a given ``commit_message`` a string that is not empty or
        only whitespace.
        """
        repository_identifier(self.repository)
        safe_identifier(self.run_id, label="run_id")
        if self.prefix != DEFAULT_BUNDLE_PREFIX:
            error_message = f"prefix must be {DEFAULT_BUNDLE_PREFIX!r}."
            raise ValueError(error_message)
        bare_file_name(self.inventory_name, label="inventory_name")
        safe_identifier(self.request_id, label="request_id")
        if self.commit_message is not None and (
            not isinstance(self.commit_message, str) or not self.commit_message.strip()
        ):
            error_message = "commit_message must be nonempty when given."
            raise ValueError(error_message)

    @property
    def folder(self) -> str:
        """The bundle's folder in the repository, ``<prefix>/<run_id>``."""
        return f"{self.prefix}/{self.run_id}"

    def message(self) -> dict[str, Any]:
        """Return the ``delete_staged_bundle`` request.

        The ``commit_message`` key is present only when ``commit_message`` is
        given.
        """
        message: dict[str, Any] = {
            "protocol_version": self.protocol_version,
            "command": "delete_staged_bundle",
            "request_id": self.request_id,
            "repository": self.repository,
            "prefix": self.prefix,
            "run_id": self.run_id,
            "inventory_name": self.inventory_name,
        }
        if self.commit_message is not None:
            message["commit_message"] = self.commit_message
        return message

    def handover_id(self) -> str:
        """Return the hand-over identifier the emitter also computes for it."""
        return handover_identifier(STAGED_BUNDLE_DELETION, self.message())


def handover_identifier(kind: str, message: dict[str, Any]) -> str:
    """Return a stable identifier of a hand-over's content, shared with the emitter.

    It is the first 32 hexadecimal characters of the SHA-256 of ``kind`` and
    the message without ``protocol_version``, as canonical JSON.
    """
    content = {
        key: value for key, value in message.items() if key != "protocol_version"
    }
    canonical = json.dumps(
        {"kind": kind, "request": content},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


class DatasetBundleReceipt(TypedDict):
    """The emitter's latest result for one bundle hand-over.

    ``uploaded``, ``already_staged`` and ``failed`` are final. While
    ``pending``, ``error_code`` holds the last attempt's failure:
    ``REPOSITORY_UNAVAILABLE``, ``UPLOAD_FAILED``, ``CREDENTIAL_MISSING`` or
    ``PRESERVED_FILES_MISSING``. A final ``failed`` carries ``REMOTE_DIFFERS``
    or ``PRESERVED_BYTES_CHANGED``. ``refused`` requests were never queued.
    """

    handover_id: str
    status: Literal[
        "pending", "uploaded", "already_staged", "failed", "refused", "unavailable"
    ]
    error_code: str | None
    revision: str | None
    attempts: int
    repository: str
    prefix: str
    #: The files the emitter copied at hand-over; the build may rewrite them.
    copied_files: NotRequired[list[str]]


class StagedBundleDeletionReceipt(TypedDict):
    """The emitter's latest result for one deletion of a staged bundle.

    ``deleted`` (with the deletion commit in ``revision`` and the number of
    files it deleted in ``deleted_files``), ``already_absent`` (the folder
    held no file when the attempt read it, so that attempt committed
    nothing), ``refused`` and ``failed`` are final. ``already_absent`` also
    follows this deletion's own commit when the commit landed but its answer
    was lost: ``revision`` is then ``None``. ``refused`` with
    ``INVALID_REQUEST``, ``UNSUPPORTED_PROTOCOL_VERSION`` or
    ``BUNDLE_HAND_OVER_PENDING`` (a bundle for the same folder is still being
    handed over on this machine) was never queued; ``refused`` with
    ``NOT_A_STAGED_BUNDLE`` means the folder holds no inventory file of the
    given name, and nothing was deleted. ``failed`` with ``INVALID_REQUEST``
    or ``UNSUPPORTED_PROTOCOL_VERSION`` is a queued request the emitter could
    not read back, or one naming another repository than its queued job's.
    While ``pending``,
    ``error_code`` holds the last attempt's failure:
    ``REPOSITORY_UNAVAILABLE``, ``UPLOAD_FAILED`` or ``CREDENTIAL_MISSING``.
    """

    handover_id: str
    status: Literal[
        "pending", "deleted", "already_absent", "refused", "failed", "unavailable"
    ]
    error_code: str | None
    attempts: int
    repository: str
    #: ``<prefix>/<run_id>``; empty for a request refused as invalid.
    folder: str
    revision: str | None
    deleted_files: int


class WriteAccess(TypedDict):
    """Whether a remote stage could work, checked before a long build.

    ``credential`` is ``missing`` without ``HF_TOKEN``, ``HUGGINGFACE_TOKEN``
    or a saved login. ``can_write`` needs a token whose scope allows the write
    and, for an organisation's repository, the account's role ``write`` or
    ``admin`` there, as ``whoami`` reports it. A fine-grained token keeps its
    scope's answer when the Hub gives no role, as it does for a token scoped
    only to repositories. ``can_write`` is ``None`` when the Hub does not
    describe the token's scope, or lists no organisations, or gives a classic
    token's account no role; then only the upload itself proves it.
    """

    status: Literal["checked", "unavailable"]
    credential: Literal["present", "missing"] | None
    reachable: bool | None
    can_write: bool | None
    error_type: str | None


def unavailable_bundle_receipt(request: StageDatasetBundle) -> DatasetBundleReceipt:
    """No emitter accepted the bundle; built without converting its files.

    ``handover_id`` is empty when the request's files cannot be converted.
    """
    try:
        handover_id = request.handover_id()
    # No call raises into the build: a request whose files cannot be converted
    # gets an empty handover_id.
    except Exception:  # noqa: BLE001
        handover_id = ""
    return {
        "handover_id": handover_id,
        "status": "unavailable",
        "error_code": None,
        "revision": None,
        "attempts": 0,
        "repository": request.repository,
        "prefix": request.remote_prefix,
        "copied_files": [],
    }


def unavailable_deletion_receipt(
    request: DeleteStagedBundle,
) -> StagedBundleDeletionReceipt:
    """No emitter answered the deletion with a receipt: ``unavailable``.

    Without the ``huggingface`` module, or from an emitter released before
    deletions, nothing was queued. After a timeout the emitter may still have
    queued it: ``EmitterClient.staged_bundle_deletion_receipt`` with this
    receipt's ``handover_id`` shows its state. Unlike a bundle's, the
    request holds only checked strings, so its hand-over identifier can
    always be computed.
    """
    return {
        "handover_id": request.handover_id(),
        "status": "unavailable",
        "error_code": None,
        "attempts": 0,
        "repository": request.repository,
        "folder": request.folder,
        "revision": None,
        "deleted_files": 0,
    }


def unavailable_write_access() -> WriteAccess:
    """Return the ``unavailable`` result of a write-access check no emitter answered."""
    return {
        "status": "unavailable",
        "credential": None,
        "reachable": None,
        "can_write": None,
        "error_type": None,
    }
