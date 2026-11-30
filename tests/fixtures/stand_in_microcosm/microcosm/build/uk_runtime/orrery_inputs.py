"""Stand-in for ``python -m microcosm.build.uk_runtime.orrery_inputs``.

Like Microcosm's command, it copies the schema's bytes unchanged, writes an
execution overlay when ``--evidence`` and ``--store`` are given, and copies
each ``upstream-<sha256>.json`` beside the schema. Its overlay holds only the
SHA-256 of the evidence index, so the tests can tell which index it read.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

from microcosm.build.uk_runtime import stand_in

PROGRAM = "python -m microcosm.build.uk_runtime.orrery_inputs"
REFUSAL = (
    "The recorded summaries carry a target row's figures or a check's failure "
    "lines. The collector must never receive them."
)


def main(arguments: list[str]) -> int:
    stand_in.record("orrery_inputs", arguments)
    parser = argparse.ArgumentParser(prog=PROGRAM)
    parser.add_argument("--schema", type=Path, required=True)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--store", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parsed = parser.parse_args(arguments)
    if (parsed.evidence is None) != (parsed.store is None):
        parser.error("--evidence and --store must be given together")
    if stand_in.fault() == "no-output":
        return 0
    if stand_in.fault() == "refuse":
        parser.error(REFUSAL)
    if parsed.store is not None and not parsed.store.is_dir():
        parser.error(f"Evidence store {parsed.store} does not exist.")
    files = {}
    if stand_in.fault() != "no-schema":
        files["graph.schema.json"] = parsed.schema.read_bytes()
    if parsed.evidence is not None and stand_in.fault() != "no-overlay":
        digest = hashlib.sha256(parsed.evidence.read_bytes()).hexdigest()
        files["graph.execution.json"] = json.dumps({"evidence_sha256": digest}).encode()
    for upstream in sorted(parsed.schema.parent.glob("upstream-*.json")):
        files[upstream.name] = upstream.read_bytes()
    if stand_in.fault() == "extra-file":
        files["graph.orrery.json"] = b"{}"
    if not stand_in.write_new_directory(parsed.output, files):
        parser.error(f"Output {parsed.output} already exists.")
    names = ", ".join(sorted(files))
    print(f"Wrote the collector's Orrery inputs to {parsed.output.resolve()}: {names}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
