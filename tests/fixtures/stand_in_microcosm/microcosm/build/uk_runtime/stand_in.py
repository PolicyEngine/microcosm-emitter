"""What the stand-in Microcosm commands share, for the backfill tests.

The tests run ``microcosm-emitter backfill-orrery`` with ``--python`` set to
the test interpreter and ``PYTHONPATH`` set to ``tests/fixtures/
stand_in_microcosm``, so ``python -m microcosm.build.uk_runtime.<module>``
runs these stand-ins instead of Microcosm, which the emitter's environment
never holds. Each stand-in writes the files Microcosm's command writes, from
the files it is given, into a new output directory.

``STAND_IN_MICROCOSM_LOG`` names a file each run appends one JSON object to,
on a line of its own: the module's last name and its arguments.
``STAND_IN_MICROCOSM_FAULT`` makes a run misbehave:

- ``refuse``: exit 2 with argparse's message, as Microcosm refuses an input;
- ``no-output``: exit 0 having written nothing;
- ``extra-file``: also write ``graph.orrery.json``, which Microcosm no
  longer writes;
- ``no-schema``: write no ``graph.schema.json``;
- ``no-overlay``: the inputs command writes no overlay;
- ``overlay``: the reconstruction tool writes an overlay.
"""

import json
import os
from pathlib import Path


def record(module: str, arguments: list[str]) -> None:
    """Append this run's module and arguments to the log, if one is named."""
    log = os.environ.get("STAND_IN_MICROCOSM_LOG")
    if log:
        with Path(log).open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"module": module, "arguments": arguments}))
            stream.write("\n")


def fault() -> str:
    """Return the fault this run plays, or an empty string."""
    return os.environ.get("STAND_IN_MICROCOSM_FAULT", "")


def write_new_directory(output: Path, files: dict[str, bytes]) -> bool:
    """Write ``files`` into ``output``, which must not exist; return whether it did."""
    if output.exists():
        return False
    output.mkdir(parents=True)
    for name, payload in files.items():
        (output / name).write_bytes(payload)
    return True
