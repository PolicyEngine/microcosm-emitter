"""Typed drift reports: a published build measured under another model version.

``WriteDriftReport`` names a published build (its release and build, as
``releases.json`` lists them), the model package and version the report
measured it under, and each file with its role. The emitter writes the files
to ``drift/<release>/<build>/<model>_<model_version>/`` in the build's release
repository, in one commit. That folder is beside ``releases/``, never inside
it: the emitter refuses any drift path inside a build folder or anywhere else
outside the report's own folder, and it never changes ``releases.json``.

- **Only for listed builds.** The build must be listed in ``releases.json``
  and not withdrawn (``BUILD_NOT_LISTED``, ``BUILD_WITHDRAWN``).
- **Written once.** Each report folder is written once. A request whose files
  have exactly the folder's names and SHA-256 digests is ``published`` with
  the commit that added them, so a retry after a lost receipt finds its
  report; any other is ``refused`` with ``DRIFT_FOLDER_EXISTS``.
- **A manifest names the report.** The files include ``drift_manifest.json``
  with the role ``drift_manifest``: a JSON object whose ``release``,
  ``build``, ``model`` and ``model_version`` are the request's own
  (``DRIFT_MANIFEST_MISMATCH`` otherwise). Every file is a bare file name: a
  report has no subfolders.
- **Queued like a release change.** The receipt says whether the report was
  ``published``, is still ``pending`` (retried from the emitter's queue) or
  was ``refused`` by a rule; a report still pending an hour after it was
  handed over is ``refused`` with ``REQUEST_EXPIRED``, unless its folder
  already holds its files (a commit whose answer was lost), when it is
  ``published``. Before answering, the
  emitter copies the report's small files into its queue, smallest first,
  each of at most 32 MiB and together at most 64 MiB, after checking each
  one's size and SHA-256, so the caller may delete them once the call has
  returned; larger files are uploaded from their paths and must stay
  unchanged until the report settles.

The folder name joins the model's normalized package name (lowercase letters
and digits in groups joined by single hyphens, such as ``policyengine-us``)
and its normalized PEP 440 version without an epoch or local part (such as
``1.2.3``, ``2.0rc1`` or ``1.0.post1``) with an underscore, which neither can
contain: ``policyengine-us_1.2.3``. Each normalized version string has one
folder; ``2.50`` and ``2.50.0`` are different strings, so pass the installed
distribution's own version. Constructing a request that breaks the rules
raises ``ValueError``.

Every request carries a ``request_id``, a new random one unless the caller
gives one. The emitter applies each request once: sending the same request
again returns that request's receipt, while a new request is applied again,
for example once a refused report's cause is gone.
"""

from __future__ import annotations

import contextlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict

from microcosm_emitter_interface.bundles import handover_identifier
from microcosm_emitter_interface.identifiers import (
    bare_file_name,
    repository_identifier,
    role_identifier,
    safe_identifier,
)
from microcosm_emitter_interface.protocol import PROTOCOL_VERSION
from microcosm_emitter_interface.publication import new_request_id
from microcosm_emitter_interface.releases import (
    RELEASES_FOLDER,
    Violation,
    is_pointer_file,
)

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

#: The top-level folder that holds every drift report; only this request
#: writes there.
DRIFT_FOLDER: Final = "drift"
DRIFT_MANIFEST_NAME: Final = "drift_manifest.json"
DRIFT_MANIFEST_ROLE: Final = "drift_manifest"
#: The hand-over kind of a drift report, in its identifier and the queue.
DRIFT_REPORT: Final = "drift_report"
#: The keys of ``drift_manifest.json`` that must name the request's report.
DRIFT_MANIFEST_KEYS: Final = ("release", "build", "model", "model_version")
#: A normalized package name: lowercase letters and digits in groups joined by
#: single hyphens.
MODEL_NAME: Final = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_NUMBER: Final = r"(?:0|[1-9][0-9]*)"
#: A normalized PEP 440 version without an epoch or local part.
MODEL_VERSION: Final = re.compile(
    rf"^{_NUMBER}(?:\.{_NUMBER})*(?:(?:a|b|rc){_NUMBER})?"
    rf"(?:\.post{_NUMBER})?(?:\.dev{_NUMBER})?$"
)
_SHA256: Final = re.compile(r"^[0-9a-f]{64}$")
#: File names the Hub refuses to commit (huggingface_hub's forbidden folders).
HUB_REFUSED_NAMES: Final = frozenset({".git", ".cache"})


def model_name(value: object) -> str:
    """Return ``value`` if it is a normalized package name; raise ``ValueError``."""
    if not isinstance(value, str) or not MODEL_NAME.fullmatch(value):
        error_message = f"model must match {MODEL_NAME.pattern}."
        raise ValueError(error_message)
    return value


def model_version(value: object) -> str:
    """Return ``value`` if it is a normalized PEP 440 version; raise ``ValueError``.

    An epoch (``1!2.0``) and a local part (``2.0+abc``) are refused.
    """
    if not isinstance(value, str) or not MODEL_VERSION.fullmatch(value):
        error_message = (
            "model_version must be a normalized PEP 440 version without an "
            "epoch or local part."
        )
        raise ValueError(error_message)
    return value


def drift_folder(release: str, build: str, model: str, version: str) -> str:
    """Return a report's folder, ``drift/<release>/<build>/<model>_<version>``.

    Raise ``ValueError`` unless the release and build are safe identifiers,
    ``model`` a normalized package name and ``version`` a normalized PEP 440
    version, and their joined folder name fits the identifier rule.
    """
    safe_identifier(release, label="release")
    safe_identifier(build, label="build")
    segment = f"{model_name(model)}_{model_version(version)}"
    safe_identifier(segment, label="model folder")
    return f"{DRIFT_FOLDER}/{release}/{build}/{segment}"


def drift_path_violations(paths: Collection[str], *, folder: str) -> list[Violation]:
    """Return the rules a drift report's commit would break by writing ``paths``.

    A path inside the releases folder, and so inside any build folder, is
    ``INSIDE_RELEASES_FOLDER``; any other path outside the report's
    ``folder`` (``releases.json`` among them), or a ``folder`` that is not
    under ``drift/``, is ``OUTSIDE_DRIFT_FOLDER``; a ``latest*.json`` file
    name is ``POINTER_FILE_WRITE``.
    """
    violations = []
    in_drift_folder = folder.startswith(f"{DRIFT_FOLDER}/")
    for path in sorted(paths):
        if path.split("/", 1)[0] == RELEASES_FOLDER:
            violations.append(
                Violation(
                    "INSIDE_RELEASES_FOLDER",
                    f"{path} is inside the releases folder, which only the "
                    "release writer changes.",
                )
            )
        elif not in_drift_folder or not path.startswith(f"{folder}/"):
            violations.append(
                Violation(
                    "OUTSIDE_DRIFT_FOLDER",
                    f"{path} is outside {folder}/."
                    if in_drift_folder
                    else f"{path} is outside the {DRIFT_FOLDER}/ folder.",
                )
            )
        if is_pointer_file(path):
            violations.append(
                Violation("POINTER_FILE_WRITE", f"{path} is a pointer file.")
            )
    return violations


def drift_manifest_violation(
    content: bytes, request: WriteDriftReport
) -> Violation | None:
    """Return ``DRIFT_MANIFEST_MISMATCH`` unless ``content`` names the request's report.

    ``content`` must be a JSON object whose ``release``, ``build``, ``model``
    and ``model_version`` equal the request's; other keys are free.
    """
    try:
        manifest = json.loads(content)
    except (ValueError, UnicodeDecodeError, RecursionError):
        manifest = None
    expected = {key: getattr(request, key) for key in DRIFT_MANIFEST_KEYS}
    if isinstance(manifest, dict) and all(
        manifest.get(key) == value for key, value in expected.items()
    ):
        return None
    return Violation(
        "DRIFT_MANIFEST_MISMATCH",
        f"{DRIFT_MANIFEST_NAME} does not name release {request.release}, build "
        f"{request.build}, model {request.model} and version "
        f"{request.model_version}.",
    )


@dataclass(frozen=True)
class DriftFile:
    """One file of a drift report and what it is (``drift_manifest``, ...)."""

    name: str
    role: str
    local_path: Path
    sha256: str
    bytes: int

    def __post_init__(self) -> None:
        """Raise ``ValueError`` for an invalid name, role, digest or size.

        The name must be a bare file name and may not be a ``latest*.json``
        pointer file, ``.git`` or ``.cache``, which the Hub refuses.
        """
        bare_file_name(self.name, label="drift file name")
        role_identifier(self.role)
        if is_pointer_file(self.name):
            error_message = "A drift file may not be a latest*.json pointer."
            raise ValueError(error_message)
        if self.name in HUB_REFUSED_NAMES:
            error_message = "A drift file name may not be .git or .cache."
            raise ValueError(error_message)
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


@dataclass(frozen=True)
class WriteDriftReport:
    """Write one drift report of a published build, once.

    ``model`` and ``model_version`` name the model package and version the
    build was measured under; the report's folder is ``folder``. The files
    must include ``drift_manifest.json`` with the role ``drift_manifest``.
    """

    repository: str
    release: str
    build: str
    model: str
    model_version: str
    files: Sequence[DriftFile]
    request_id: str = field(default_factory=new_request_id)
    protocol_version: int = field(default=PROTOCOL_VERSION, repr=False)

    def __post_init__(self) -> None:
        """Store ``files`` as a tuple; raise ``ValueError`` if a field is invalid.

        The repository, release, build and request ID must follow the
        identifier rules, the model and version the folder rules
        (``drift_folder``), and the files must be ``DriftFile`` values with
        distinct names, among them ``drift_manifest.json``, which alone has
        the role ``drift_manifest``.
        """
        repository_identifier(self.repository)
        drift_folder(self.release, self.build, self.model, self.model_version)
        safe_identifier(self.request_id, label="request_id")
        object.__setattr__(self, "files", tuple(self.files))
        if any(not isinstance(item, DriftFile) for item in self.files):
            error_message = "files must be DriftFile values."
            raise ValueError(error_message)
        names = [item.name for item in self.files]
        if len(set(names)) != len(names):
            error_message = "A drift report names each file once."
            raise ValueError(error_message)
        manifests = [item for item in self.files if item.name == DRIFT_MANIFEST_NAME]
        if len(manifests) != 1 or manifests[0].role != DRIFT_MANIFEST_ROLE:
            error_message = (
                f"A drift report has one {DRIFT_MANIFEST_NAME} with the role "
                f"{DRIFT_MANIFEST_ROLE}."
            )
            raise ValueError(error_message)
        if [item.role for item in self.files].count(DRIFT_MANIFEST_ROLE) != 1:
            error_message = f"Only {DRIFT_MANIFEST_NAME} has its role."
            raise ValueError(error_message)

    @property
    def folder(self) -> str:
        """The report's folder, ``drift/<release>/<build>/<model>_<version>``."""
        return drift_folder(self.release, self.build, self.model, self.model_version)

    def message(self) -> dict[str, Any]:
        """Return the ``write_drift_report`` request, with absolute local paths."""
        return {
            "protocol_version": self.protocol_version,
            "command": "write_drift_report",
            "request_id": self.request_id,
            "repository": self.repository,
            "release": self.release,
            "build": self.build,
            "model": self.model,
            "model_version": self.model_version,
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
        }

    def handover_id(self) -> str:
        """Return the hand-over identifier the emitter also computes for it."""
        return handover_identifier(DRIFT_REPORT, self.message())


class DriftReportReceipt(TypedDict):
    """The emitter's latest result for one drift report.

    ``published`` and ``refused`` are final; ``pending`` is retried, with the
    last attempt's ``error_code`` (``REPOSITORY_UNAVAILABLE``,
    ``UPLOAD_FAILED``, ``PARENT_CONFLICT``, ``CREDENTIAL_MISSING``,
    ``PRESERVED_FILES_MISSING``). A refusal's ``error_code`` names the broken
    rule, for example ``BUILD_NOT_LISTED``, ``BUILD_WITHDRAWN``,
    ``DRIFT_FOLDER_EXISTS`` or ``DRIFT_MANIFEST_MISMATCH``, or is
    ``REQUEST_EXPIRED`` when the report was still pending an hour after it
    was handed over and its folder did not hold its files. ``commit`` is the
    commit that added the report's folder once ``published``.
    ``unavailable`` means no emitter accepted the report.
    """

    handover_id: str
    status: Literal["pending", "published", "refused", "unavailable"]
    error_code: str | None
    message: str | None
    commit: str | None
    repository: str
    release: str
    build: str
    model: str
    model_version: str
    folder: str
    attempts: int


def unavailable_drift_receipt(request: WriteDriftReport) -> DriftReportReceipt:
    """No emitter accepted the report; built without converting its files.

    ``handover_id`` is empty when the request's files cannot be converted.
    """
    # No call raises into the build: a local path that cannot be resolved,
    # whatever its conversion raises, or a message that cannot be converted to
    # JSON, gives an empty handover_id.
    handover_id = ""
    with contextlib.suppress(Exception):
        handover_id = request.handover_id()
    return {
        "handover_id": handover_id,
        "status": "unavailable",
        "error_code": None,
        "message": None,
        "commit": None,
        "repository": request.repository,
        "release": request.release,
        "build": request.build,
        "model": request.model,
        "model_version": request.model_version,
        "folder": request.folder,
        "attempts": 0,
    }
