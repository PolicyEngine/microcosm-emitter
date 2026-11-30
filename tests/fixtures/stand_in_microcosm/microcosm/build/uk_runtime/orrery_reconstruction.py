"""Stand-in for ``python -m microcosm.build.uk_runtime.orrery_reconstruction``.

Like Microcosm's tool, it refuses a build directory without ``graph.json``
and writes a schema carrying the ``microcosm.reconstruction`` marker, with
the report ``orrery.reconstruction.json`` beside it. The marker here only
records the declaration's SHA-256 and the revision given.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

from microcosm.build.uk_runtime import stand_in

PROGRAM = "python -m microcosm.build.uk_runtime.orrery_reconstruction"


def main(arguments: list[str]) -> int:
    stand_in.record("orrery_reconstruction", arguments)
    parser = argparse.ArgumentParser(prog=PROGRAM)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--revision")
    parsed = parser.parse_args(arguments)
    if stand_in.fault() == "no-output":
        return 0
    if stand_in.fault() == "refuse":
        parser.error("UK Orrery reconstruction: graph.json exceeds the input limit.")
    declaration_path = parsed.build / "graph.json"
    if not declaration_path.is_file():
        parser.error(
            f"UK Orrery reconstruction: {parsed.build} has no recorded graph "
            "declaration (graph.json)."
        )
    declaration = hashlib.sha256(declaration_path.read_bytes()).hexdigest()
    schema = {
        "country": "UK",
        "graph_sha256": declaration,
        "extensions": {
            "microcosm.reconstruction": {
                "protocol": "microcosm.graph.reconstruction.v1",
                "basis": "declaration_only",
                "source_revision": parsed.revision,
            }
        },
    }
    files = {"orrery.reconstruction.json": b'{"status": "reconstructed"}'}
    if stand_in.fault() != "no-schema":
        files["graph.schema.json"] = json.dumps(schema, sort_keys=True).encode()
    if stand_in.fault() == "overlay":
        files["graph.execution.json"] = b"{}"
    if stand_in.fault() == "extra-file":
        files["graph.orrery.json"] = b"{}"
    if not stand_in.write_new_directory(parsed.output, files):
        parser.error(f"UK Orrery reconstruction: output {parsed.output} exists.")
    print(f"Wrote a reconstructed graph schema (declaration only) to {parsed.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
