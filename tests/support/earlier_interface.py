"""The fields of a release change built from an earlier interface release's message.

Such a message has no ``expected_current_build`` key, so the release writer
orders the change by request time alone, and its hand-over ID stays as its
sender computed it. Tests of that order, and the producers of the protocol
fixtures released before the key existed, build their changes with these.
"""

from types import MappingProxyType

NO_EXPECTED_CURRENT_BUILD = MappingProxyType(
    {"expected_current_build": None, "names_expected_current_build": False}
)
