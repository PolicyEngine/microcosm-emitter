"""A build's verification report as a file, and a forced promotion's reason.

A staged bundle or a release publication may hand over one file with the role
``verification_report``, named ``verification_report.json``. In a release it
sits in the build's folder, at ``report_path(release, build)``, where a
promotion names it by its SHA-256. Nothing here reads a report's content:
Microcosm writes and checks it, and the collector reads it.

A promotion, or a publication that makes its build current, may also give a
forced reason: one line of at most ``MAX_FORCED_REASON_CHARACTERS``
characters, which the release writer records with the commit. The collector
keeps the same limits for a promotion's reason, so a reason this module
accepts is never refused there.
"""

from __future__ import annotations

import unicodedata
from typing import TYPE_CHECKING, Final, Literal, Protocol

from microcosm_emitter_interface.releases import build_folder

if TYPE_CHECKING:
    from collections.abc import Sequence

VERIFICATION_REPORT_ROLE: Final = "verification_report"
VERIFICATION_REPORT_FILE_NAME: Final = "verification_report.json"
MAX_FORCED_REASON_CHARACTERS: Final = 500
#: Line and paragraph separators, which are not control characters (Unicode
#: category ``Cc``) but still end a line.
_LINE_SEPARATORS: Final = frozenset({"\u2028", "\u2029"})


class _NamedFile(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def role(self) -> str: ...


def report_path(release: str, build: str) -> str:
    """Return the build's report path, ``releases/<release>/<build>/<file name>``."""
    return f"{build_folder(release, build)}/{VERIFICATION_REPORT_FILE_NAME}"


def check_report_files(
    files: Sequence[_NamedFile], *, holder: Literal["bundle", "build"]
) -> None:
    """Raise ``ValueError`` unless at most one file is a report, by its fixed name.

    The name and the role go together both ways: a promotion's check finds
    the report by its name alone. ``holder`` names what holds the files in
    the message.
    """
    reports = [item for item in files if item.role == VERIFICATION_REPORT_ROLE]
    if len(reports) > 1:
        error_message = f"A {holder} has at most one {VERIFICATION_REPORT_ROLE} file."
        raise ValueError(error_message)
    if reports and reports[0].name != VERIFICATION_REPORT_FILE_NAME:
        error_message = (
            f"A {holder}'s {VERIFICATION_REPORT_ROLE} file is named "
            f"{VERIFICATION_REPORT_FILE_NAME}."
        )
        raise ValueError(error_message)
    if any(
        item.name == VERIFICATION_REPORT_FILE_NAME
        and item.role != VERIFICATION_REPORT_ROLE
        for item in files
    ):
        error_message = (
            f"A {holder}'s {VERIFICATION_REPORT_FILE_NAME} has the role "
            f"{VERIFICATION_REPORT_ROLE}."
        )
        raise ValueError(error_message)


def check_forced_reason(reason: object) -> str:
    """Return ``reason`` unchanged if it is a usable reason; raise ``ValueError``.

    A reason is a ``str`` that is not blank, has at most
    ``MAX_FORCED_REASON_CHARACTERS`` characters, and holds no control
    character (Unicode category ``Cc``, line breaks included) and no line or
    paragraph separator (U+2028, U+2029), so it stays one line.
    """
    if not isinstance(reason, str) or not reason.strip():
        error_message = "forced_reason must be a string that is not blank."
        raise ValueError(error_message)
    if len(reason) > MAX_FORCED_REASON_CHARACTERS:
        error_message = (
            f"forced_reason has at most {MAX_FORCED_REASON_CHARACTERS} characters."
        )
        raise ValueError(error_message)
    if any(
        unicodedata.category(character) == "Cc" or character in _LINE_SEPARATORS
        for character in reason
    ):
        error_message = "forced_reason must be one line with no control characters."
        raise ValueError(error_message)
    return reason
