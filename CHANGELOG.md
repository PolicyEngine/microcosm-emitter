## [0.25.0] - 2026-12-27

### Added

- A staged bundle's or a release publication's verification report (the file with the role `verification_report`) now goes to the collector in its `calibration-diagnostics` submission, under the collector's role `verification_report`; a publication's is copied at hand-over with its other submitted files. Every `releases-record` submission, for a promotion, a withdrawal or a publication made current, now carries `provenance.promotion` with exactly the keys `change` (`promote`, `withdraw` or `publish`), `previous_current`, `withdrawn_build`, `verification_report_sha256` and `forced_reason`, each `null` when it has no value. `previous_current` is the release's current build in `releases.json` at the parent of the commit that made the change; for a change found already made, the release writer finds that commit by listing the repository's history (`DatasetRepository.parent_revision`), and a failure to read it leaves the change `pending` with `REPOSITORY_UNAVAILABLE`. The Hugging Face row keeps that build with the change's `releases.json`, as the hand-over file `collector/previous_current.json` (no migration). A change that an earlier emitter release landed keeps no such file and is submitted without `provenance.promotion`. Adding the details changes a `releases-record` submission's ID, which the collector computes from its provenance. The commit-title request-time helpers moved from `huggingface/service/releases.py` to `huggingface/service/release_order.py`; `releases.py` still exports `RELEASE_CHANGE_EXPIRY_SECONDS`.
- `PublishRelease` and `PromoteBuild` gain a required keyword field `expected_current_build`: the release's current build in `releases.json` as the caller read it before handing the change over, or `None` when the release had none. Its message key is always present. A promotion, or a publication with `make_current`, now changes `current` only when the `releases.json` its commit is made on names that build as current; otherwise a promotion is `refused` with the new code `CURRENT_BUILD_CHANGED`, and a publication is `published` with its build listed and `current` left as it is, each with a `message` naming the build now current. The check runs on every attempt, so again after a stale-parent refusal, and a promotion of the build already current is found unchanged whatever it expected. When a newer request has also landed, a promotion is still refused with `NEWER_CHANGE_LANDED`. A machine's own order of landed changes now counts a publication only when its receipt names its build as current, so one kept from current never makes an earlier-requested change look older than a newer one. A message without the key, from an earlier interface release, names no expected build and is ordered by request time alone, as before; its hand-over ID is unchanged (`names_expected_current_build=False` rebuilds such a change). A change naming the key is queued under the new job kind `release_change_v3`, which earlier emitter releases sharing the hand-over database never claim, and is stored as `release_change` once it settles, except a publication kept from current, which keeps its kind so that earlier releases never count it as a newer change. New protocol fixtures `huggingface-publish-release-with-expected-current.json` and `huggingface-promote-build-with-expected-current.json` record the message with the key.

### Changed

- The `check_write_access` answer's `can_write` now also requires the account to hold the role `write` or `admin` in the organisation that owns the repository, as the Hub's `whoami` reports it in `orgs[].roleInOrg`, unless the repository's owner is the account itself. A classic `write` token, or a fine-grained token scoped to the organisation, of an account with the role `read` or `contributor`, or of an account outside the organisation, is now `false`. The Hub leaves the role out for a fine-grained token scoped only to repositories, so an organisation entry without a role keeps a fine-grained token's own result (`true` when its scopes grant `repo.write` on the repository), and gives `null` for a classic token. An answer without an `orgs` list is `null`, because the Hub has not said. `whoami` is read once per check.


## [0.24.0] - 2026-12-22

### Added

- - The `huggingface` module deletes staged bundles: `EmitterClient.delete_staged_bundle(DeleteStagedBundle(repository=..., run_id=...))` deletes every file under `staged/<run_id>/`, and no other file, in one commit pinned to the head it read, and `EmitterClient.staged_bundle_deletion_receipt(handover_id)` reads its latest receipt (`StagedBundleDeletionReceipt`). Only the prefix `staged` is accepted, so `releases/` and the run files under `runs/` are never in reach. A folder without the bundle's inventory file (`staged_manifest.json` by default) is refused with `NOT_A_STAGED_BUNDLE`, a folder with no file is `already_absent` with no commit, and a deletion is refused at hand-over while a bundle hand-over for the same folder is pending on the same machine (`BUNDLE_HAND_OVER_PENDING`). Deletions are queued like bundles, as a new `staged_bundle_deletion` kind of job in the hand-over database (no migration), delivered on the bundle worker with the 10-second spacing between commits, and retried after Hub failures and lost races. Each request has a `request_id`, so the same request again returns its receipt. A deletion is a commit only: the bundle's files stay in the repository's history and storage. `SETTLED_STATUSES` gains `deleted` and `already_absent`. An emitter older than this release never delivers a `staged_bundle_deletion` job it finds in a hand-over database, and refuses the command, so the client's receipt is `unavailable` and nothing is deleted.


## [0.23.0] - 2026-12-22

### Added

- A staged dataset bundle and a release publication may carry the build's verification report: at most one file with the role `verification_report`, which must be named `verification_report.json`, a name no file of another role may have (the interface's new `verification_reports` module, with `VERIFICATION_REPORT_ROLE`, `VERIFICATION_REPORT_FILE_NAME` and `report_path(release, build)`). It is uploaded with the other outputs, under `<prefix>/<run_id>/` or `releases/<release>/<build>/`. `PromoteBuild` gains `verification_report_sha256`, which names the report in the build's folder by its SHA-256, and `forced_reason`, one line of at most 500 characters (`check_forced_reason`); `PublishRelease` gains `forced_reason`, which needs `make_current`. The release writer refuses a promotion whose named report is not in the build's folder (`VERIFICATION_REPORT_MISSING`) or has other bytes (`VERIFICATION_REPORT_DIFFERS`), and writes the report's path and SHA-256 and the reason into the description of its commit, whose title is unchanged. A promotion naming a report or giving a reason, a publication adding a report or giving a reason, and a described publication that makes its build current are queued under a new release-change job kind, `release_change_v2`, which earlier emitter releases sharing the hand-over database don't claim, so none of them applies such a change without these checks. A publication that makes its build current and carries `CollectorProvenance` now also sends the collector a `releases-record` submission of the `releases.json` its commit wrote, when that commit made the build current, including when a retry finds the build already published; its collector row has a job kind of its own (`collector_submission_making_current`) that earlier emitter releases sharing the hand-over database don't claim, one overtaken by a newer change that names no file the collector takes is `skipped` with `NOT_MADE_CURRENT`, and one landed without its `releases.json` kept records its `releases-record` as `failed` with `RELEASES_RECORD_MISSING`. Messages without the new fields keep their bytes and hand-over IDs, and four new protocol v1 fixtures record the new fields.


## [0.22.0] - 2026-12-14

### Removed

- The emitter no longer writes drift reports: `EmitterClient.write_drift_report` and `EmitterClient.drift_report_receipt`, the interface's `WriteDriftReport` and `DriftFile` types and its `drift` module, the `huggingface` module's writer and its `drift_report` kind of queued job are removed, and so is the request's protocol fixture, since no Microcosm release could send it. Only 0.21.0 had the request, nothing called it, and no drift report was ever written to Hugging Face. An emitter from this release on refuses the request, and interface 0.21.0's `write_drift_report` then returns its `unavailable` receipt. Emitters from this release on never deliver a `drift_report` job that 0.21.0 left in a hand-over database: it stays there `pending` and delays no other hand-over, and the database keeps its revision. Staging run files and dataset bundles may write under a top-level `drift/` folder again.


## [0.21.0] - 2026-12-03

### Added

- The `huggingface` module writes drift reports: `EmitterClient.write_drift_report(WriteDriftReport(...))` writes one report's files, in one commit, to `drift/<release>/<build>/<model>_<model_version>/` in the build's release repository, beside the `releases/` folder that holds the build folders. The model is a normalized package name and the version a normalized PEP 440 version without an epoch or local part, so each normalized version string has one folder. The files are bare names with roles, SHA-256 digests and sizes, one of them a `drift_manifest.json` (role `drift_manifest`) naming the report's release, build, model and version. The build must be listed in `releases.json` and not withdrawn (`BUILD_NOT_LISTED`, `BUILD_WITHDRAWN`). Each folder is written once: the same files again report the commit that added them, and any others are refused (`DRIFT_FOLDER_EXISTS`). The writer refuses any path inside the releases folder or outside the report's folder, and never changes `releases.json`. Reports are queued like release changes, with `pending`, `published` and `refused` receipts, retries, no spacing between commits and the one-hour expiry (`REQUEST_EXPIRED`), and their small files are copied at hand-over; `EmitterClient.drift_report_receipt(handover_id)` reads a report's latest receipt. Staging run files and dataset bundles may no longer write under `drift/`.


## [0.20.0] - 2026-11-30

### Removed

- The emitter no longer uploads graph documents to microcosm-runs: the Orrery module (`microcosm_emitter.orrery` and its `orrery` module entry point) and the command `microcosm-emitter-publish-graph` are removed. No build uses them since PolicyEngine/microcosm#1748; builds hand their Orrery inputs to the collector with their staged bundle. An interface that still asks for the `orrery` module gets an emitter without it (the interface always starts the emitter with `--skip-unavailable-modules`): `orrery_inventory` returns `None` and the receipt calls a `failed` receipt with `local_service_unavailable`. The interface's Orrery types and calls and the released Orrery protocol fixtures stay. The event queue file stays at revision `20261008_02` with its `graph_publication_jobs` table, so every emitter release on a machine keeps opening it. `microcosm-emitter resubmit-queued-graphs --python PATH` re-submits the uploads that builds made before PolicyEngine/microcosm#1590 queued, which microcosm-runs never accepts, to the collector: for each `pending` job, or the one `--publication-id` names, it checks the preserved files against the job's inventory, has Microcosm's inputs command compute the execution overlay from the preserved schema and evidence index with the build's content store (the graph store three directories above the preserved files), and submits the schema, overlay and upstream files as one `orrery-inputs` submission with no Hugging Face location, country `UK` and `licensed_data` true, naming the build and run that the attempt's `request.json` records. It records each job `resubmitted` with the collector's submission ID, or `not_resubmitted` with a reason when its files don't allow a submission, Microcosm refuses them or the collector's final receipt rejects or fails the submission; it keeps every file, and leaves a job's row as it was after a failure that may pass. The login is checked before Microcosm's command runs for any job, as for `backfill-orrery`. Emitters before 0.20.0 deliver only `pending` jobs, so they leave recorded ones alone. It prints one JSON object per job; `--dry-run` opens the event queue file read-only and sends and records nothing (microcosm-emitter#104).


## [0.19.0] - 2026-11-30

### Added

- `microcosm-emitter backfill-orrery <dir> --python PATH` submits the Orrery inputs of a UK build whose output exists only on one machine, such as one staged only locally, one interrupted, or one made before PolicyEngine/microcosm#1144. With `--python`, the interpreter of a Microcosm checkout's environment, it runs Microcosm's command for the build: `python -m microcosm.build.uk_runtime.orrery_inputs` when the directory holds `graph.schema.json` and `execution.evidence.json` (with the content store `<dir>/.graph-store`), and `python -m microcosm.build.uk_runtime.orrery_reconstruction` when it holds no schema; `--schema`, `--evidence` and `--store` give other paths, and `--revision` is passed to the reconstruction tool. A schema without recorded execution, or without its content store, is refused before anything runs, and so are a linked schema or evidence index, an evidence index without a schema, a `--keep-inputs` path inside the build directory, a missing login and a telemetry-only collector token given in the environment. The files Microcosm wrote (the schema, the execution overlay for a recorded build, and the upstream files) go to the collector as one `orrery-inputs` submission with no Hugging Face location, country `UK` and `licensed_data` true. Its build ID is read from the build's `build.json` or `rowwise_candidate_manifest.json`, or given with `--build-id` when neither records one, and must be given with `--schema` or `--evidence`, when those records may describe another attempt; its run ID is `--run-id`, by default the build ID; and its release is `--release`, or none. The command exchanges the machine's Hugging Face login for a submission credential, waits up to `--timeout` seconds (an hour by default) for the collector's final status, and prints the receipt as JSON. It exits 0 when the submission succeeded, 2 for unusable options, 3 without a usable login (or while a telemetry-only collector token is given in the environment), 4 when the login cannot be sent or the collector refuses it, 5 when the collector cannot be reached, has no intake or gives no final status in time, 7 for an unexpected error, 10 when the build directory gives nothing to submit (including a linked schema or evidence index), 11 when Microcosm's command cannot run, fails or writes files it never writes, and 12 when the collector refuses the submission or the request for its status, or rejects or fails it. Running it again with the same Microcosm checkout sends the same submission. `--dry-run` prints the planned submission without sending it, and `--keep-inputs DIR` keeps what Microcosm wrote, which otherwise goes in a temporary directory removed at exit (microcosm-emitter#102).


## [0.18.0] - 2026-11-26

### Added

- `microcosm-emitter-interface` runs the emitter's `version`, `status` and `telemetry-token` commands through typed calls, so a build no longer parses their output itself. `emitter_version()`, `emitter_status(event_queue_file=None)` and `telemetry_token(lifetime_seconds)` run the installed command found as `EmitterClient.start` finds it (the `command` argument, `MICROCOSM_EMITTER_COMMAND`, then `PATH`), with the caller's `timeout` (at most a day) and `environment`, and return an `EmitterVersion`, an `EmitterStatus` of `EventQueueRun`s or a `TelemetryToken`, or a `CommandFailure` whose `reason` names each documented exit code (`usage_error`; `missing_credential`, `rejected_credential`, `collector_unavailable`, `lifetime_unsupported` and `unexpected_failure` for `telemetry-token`; `no_event_queue_file` and `unusable_event_queue_file` for `status`), an undocumented one (`exited`), a missing or unrunnable command, a timeout, unusable arguments or output that is not the documented answer. No call raises into the build. `emitter_version` takes any JSON object, with each field None when it is missing or of another type, so an emitter too old for a build can still be named. A failure's message is the last line the command wrote on standard error, never its standard output, and a `TelemetryToken`'s repr leaves the token out. `fixtures/commands/` records each command's output, which `commands.recorded_command_output` returns for tests that stand in for the emitter; the emitter's CI checks that its commands print exactly the recorded keys and that each call parses its recording and the real command's answer. The emitter's command-line module reads its exit codes from the interface.


## [0.17.0] - 2026-11-19

### Added

- A `calibration-diagnostics` submission now includes any file handed over with the role `parent_build_manifest` or `reform_validation`, under the same role name, as the collector accepts since PolicyEngine/microcosm-collector#74. A publication copies both at hand-over with its other submitted files, within the same limits, so the build may remove them once the release lands; a hand-over naming neither role is submitted as before. Where emitter releases share one hand-over database: a publication queued by an earlier release and not yet accepted by the collector was copied without the two files, so this release reads them from the build folder, and the whole `calibration-diagnostics` submission stays pending with `PRESERVED_FILES_MISSING` if one was removed, or fails with `PRESERVED_BYTES_CHANGED` if one was rewritten; a submission the collector had already accepted from an earlier release is not sent again, and an earlier release that submits a row this one queued sends it without the two files (microcosm-emitter#97).


## [0.16.0] - 2026-11-13

### Added

- `PromoteBuild` and `WithdrawBuild` take optional `CollectorProvenance` (`collector`), which must name the change's own release and build, as `PublishRelease.collector` does. While collector submissions are switched on, a described promotion or withdrawal is submitted to the collector once its `releases.json` commit lands, as one `releases-record` submission: the `releases.json` at the commit its receipt reports (for a change that finds nothing to write, the commit that last changed `releases.json`, and the change stays pending until the Hub reports it), naming the repository, that commit and the release's current build after the change (for a withdrawal, the current build, not the withdrawn one), with the provenance's country and `licensed_data`; the collector then moves the country's latest calibration tree to follow `releases.json`. A change that leaves the release no current build sends nothing (`skipped`, `NO_CURRENT_BUILD`), and a refused one is `skipped` with `NOT_PUBLISHED_ON_HUGGING_FACE`. The writer keeps the `releases.json` it wrote with the hand-over until the collector row settles, and a change landed without it kept (by an emitter release that keeps none, or while submissions were off and handed over again with them on) is `skipped` with `RELEASES_RECORD_MISSING`. Provenance alone makes a described change that finds nothing to write wait for the Hub to report the commit that last changed `releases.json`, even with submissions off, and it is refused with `REQUEST_EXPIRED` if that takes an hour. Two new protocol fixtures record the described messages (microcosm-emitter#93).


## [0.15.0] - 2026-11-12

### Added

- - `HuggingFaceSettings(collector_submissions=True)` switches the Hugging Face module's collector submissions on, and `development_collector_url` points them at a loopback collector, as for telemetry and Orrery graphs. Both are sent only when set, so a build that sets neither starts the emitter as before. A release publication can carry `CollectorProvenance` (`PublishRelease.collector`), which must name its own release and build: once its release commit lands, the emitter submits the build's calibration diagnostics and Orrery inputs from `releases/<release>/<build>`, naming that commit, and keeps copies of the files it submits, within the bundle copy limits (each at most 32 MiB, at most 64 MiB in all), so the build may remove those after the release lands; a submitted file left out by those limits must stay until the hand-over settles. A repeat of an already published build with provenance waits until the Hub reports the commit that added its folder, and is refused with `REQUEST_EXPIRED` if that takes an hour. A publication Hugging Face refuses is `skipped` with `NOT_PUBLISHED_ON_HUGGING_FACE`. When collector submissions are switched on but the collector settings are refused, `collector_submission_receipt` answers a hand-over that describes its build with a `skipped` receipt and `COLLECTOR_SETTINGS_REFUSED`, instead of nothing (microcosm-emitter#91).


## [0.14.0] - 2026-11-09

### Added

- Each heartbeat, now every 30 seconds by default, carries a reading of the build's processes and its machine (`details.reading`): physical footprint on macOS, peaks, CPU cores split into user and system time, disk bytes, available, compressed and swap memory, memory pressure, CPU busy share, load, power source, free disk space and Linux cgroup memory. A heartbeat sent at once on waking records each system sleep (`details.sleep`), found by comparing a clock that stops during sleep with one that keeps running. The run-started event describes the machine (`details.environment`): a local machine or a Modal container, with its task ID, region and cloud provider. Every stage start now gets exactly one end with its parent, occurrence, awake and asleep seconds and why the emitter closed it (`details.stage_span`), and every open stage is closed when the run ends, however it ends; a heartbeat names the innermost open stage, or the last stage when none is open. `StageProgress` takes an optional `OuterProgress` counter (`details.outer`). A build's own details may no longer use these five keys (microcosm-emitter#89).


## [0.13.0] - 2026-11-05

### Added

- `microcosm-emitter status` prints each run in an emitter's event queue file as one JSON object, `{"runs": [{"run_id", "producer_id", "upload_state", "reason", "undelivered_events"}]}`, sorted by run ID and then producer ID, including runs with no undelivered events; `reason` is the run's `local_only_reason`, or `null`. `undelivered_events` counts the run's events the file still holds: the emitter's pruning also deletes undelivered events older than 7 days or beyond 100 MiB, so 0 means none are held, not that all were delivered. It reads `--event-queue-file PATH`, or without it the default path for the environment it runs in, which is a build's file only when the build passed no path and ran with the same environment. It opens the file in SQLite's read-only mode and reads only the five columns it prints, so it sends, delivers, prunes, migrates and creates nothing. It exits 8 when no file exists at the path and 9 when the file cannot be read as an event queue file (permission denied, not an event queue file, an unknown migration revision, a journal beside it holding a write that did not finish, or any other database or operating-system error), each with one line on standard error naming the path and nothing on standard output. Microcosm's Modal runner is to run it in the container after a build, to record how many events the build left undelivered (microcosm-emitter#87).


## [0.12.5] - 2026-11-04

### Changed

- The inline-suppression guard also counts a directive beside a trailing file-level `ruff: noqa` or `flake8: noqa`, a code list that starts with a comma, and the isort directives that switch off import sorting, and the rule says plainly that the total may not grow, one entry per directive. The baseline stays at 140. The wheels are unchanged.


## [0.12.4] - 2026-11-03

### Changed

- The total number of inline suppressions may not grow: a ratcheted rule lists the repository's 140 suppression comments (`# noqa` and Ruff's own forms) in `rules/baselines/noqa-comments.txt`, and a pull request may add one only by removing another. The check counts comments only, so a swap at the same total, a rename or a code added to an existing comment passes. The wheels are unchanged.


## [0.12.3] - 2026-11-03

### Changed

- Complex functions are split into helpers and magic values in comparisons are named constants. Fifteen definitions keep a `# noqa` for too many arguments, with its reason: eleven signatures whose keyword arguments callers pass by name or that the standard library fixes, and four pytest test functions. Ruff no longer ignores `C90` and `PLR`, so it now ignores only `COM812`, `ISC001`, `D203`, `D213` and `CPY`, plus the registered per-file ignores. Behaviour is unchanged.


## [0.12.2] - 2026-11-03

### Changed

- The smaller Ruff rules apply: implicit string concatenations in collections are parenthesized, tests assert one condition at a time and match the messages they expect, and returns, comprehensions, paths and suppressions are written as Ruff requires. Fifteen findings keep a `# noqa` with its reason: unused arguments whose signatures their callers fix (ARG) and two overrides of `log_message(format)` (A002). Ruff no longer ignores `ISC`, `PT`, `RET`, `ARG`, `PTH`, `E`, `SIM`, `RUF`, `FBT`, `C4`, `PERF`, `PLW` and `A`. Behaviour is unchanged.


## [0.12.1] - 2026-11-03

### Changed

- Broad excepts, prints and the other kept security findings carry a `# noqa` with their reason. All 21 asserts in package code become explicit checks that raise the same `AssertionError`, so they also hold under `python -O`. The two modules that run as programs may print, and Ruff no longer ignores `BLE`, `S`, `T20` and `SLF`.


## [0.12.0] - 2026-11-03

### Added

- The interface's `serialization` module exports `JsonValue`, the type of a JSON value (null, a boolean, a number, a string, an array or an object), which `wire_value` returns.

### Changed

- Imports used only in annotations move under `TYPE_CHECKING`, modules that re-export interface names list their public names in `__all__`, every function is annotated (the interface's `serialization` module gains a `JsonValue` type alias for JSON values), the root `conftest.py` moves to `tests/conftest.py`, and Ruff no longer ignores `TC`, `ANN` and `PLC`. Behaviour is unchanged.


## [0.11.11] - 2026-11-02

### Changed

- Docstrings follow Ruff's `D` rules: every public module, class, function and method has one, every summary fits on the first line, and function and method summaries are in the imperative mood. Ruff no longer ignores the family. Behaviour is unchanged.


## [0.11.10] - 2026-11-02

### Changed

- Exceptions are raised as Ruff's `EM`, `RSE` and `TRY` rules require: messages are assigned before the raise, checks that raise inside a `try` block are moved into helper functions, and Ruff no longer ignores these families. Behaviour is unchanged.


## [0.11.9] - 2026-11-02

### Changed

- Ruff now selects every rule (`ALL`), as the simulation API and the Public API do, with their four global ignores (COM812, ISC001, D203, D213) and their per-file ignores for tests and command-line scripts, each registered as a rule, and with the copyright-notice rules (CPY) off. The rule families with findings not fixed yet are ignored until the pull requests stacked on this one fix them. The wheels are unchanged.


## [0.11.8] - 2026-11-02

### Fixed

- Dependabot's pull requests that change only `uv.lock` now pass "Check changelog fragment", and a merge without changelog fragments now ends the Push workflow successfully instead of failing it: the changelog job and the versioning job, which can finish without running uv, no longer use setup-uv's cache, whose save step failed when uv had created no cache directory. A registered rule checks every workflow for such a job. The README, the Push workflow's comments and four rule statements now say exactly what the code and the checks do. The wheels are unchanged.


## [0.11.7] - 2026-11-02

### Changed

- A new "PR description" check, in `pr-description.yaml`, fails a pull request into `main` unless the first line of its description is `Fixes #N` and `N` is an open issue in this repository. It is registered as `emitter.process.pr-tracking-issue`. The wheels are unchanged.


## [0.11.6] - 2026-10-30

### Changed

- Pull requests now refuse a workflow `run:` step that holds more than one command, a script under `tools/` that a workflow calls but no test names, and a script under `tools/` that shellcheck faults: the rules registry's ci-scripts check runs in the "Rules registry" job, and the registry guard refuses a ci-scripts baseline that lists more than on the base branch. Every such script now has tests that run it with fake commands. The wheels are unchanged.


## [0.11.5] - 2026-10-30

### Changed

- CI installs uv 0.13.6 in every workflow, read from `.github/uv-version.txt`, and the project's `[tool.uv] required-version` refuses older uv releases. CI runs `uv lock --check`, and runs every command in the environment `uv.lock` locks (`uv run --locked`), except registered sites that cannot, such as the collector contract test against the built wheels and the installed-artifact check, which installs the wheels as a user would. Dependabot now proposes `uv.lock` updates weekly as one pull request; such a lock-only pull request needs no changelog fragment, and its merge releases nothing. Registered rules check all of these. The wheels are unchanged.


## [0.11.4] - 2026-10-30

### Changed

- Pull requests now refuse a Python file longer than 800 lines, or 1,500 for test code (files under `tests/` and the rules tool's own tests): the rules registry's file-length check runs in the "Rules registry" job. The Hugging Face hand-over queue's job records moved from `huggingface/service/queue.py` to `huggingface/service/queue_jobs.py`, which brings `queue.py` under the limit; every name it offered is still importable from it, and nothing else changes.


## [0.11.3] - 2026-10-30

### Changed

- The rules registry now lists every rule of the repository: each check pull requests already run (Ruff, `ruff format`, `bash -n` on `tools/*.sh`, actionlint, the changelog check, the tests, the package and installed-artifact checks, the collector contract test, and the structure tests for import boundaries, handwritten SQL, workflows, distributions and protocol fixtures), and the eight rules once written by hand in `AGENTS.md`. `AGENTS.md`'s Rules section and `docs/generated/rules.md` are generated from it, and the registry guard reads both `pr.yaml` and `ci.yml`, so a job in either workflow, or a test in one of the structure-test files the registry names, that no rule describes fails it. The wheels are unchanged.


## [0.11.2] - 2026-10-30

### Changed

- Pull requests now check the repository's rules registry. `rules/registry.toml` lists the repository's registered rules; the "Rules registry" job runs the rules tool's tests and `python -m scripts.rules guard`, which fails when a rule names a check that does not exist or a CI job that does not run it, when CI runs a check no rule describes, or when a rule or its list of tolerated violations is weaker than on `main`. `python -m scripts.rules render` writes `docs/generated/rules.md` and the Rules section of `AGENTS.md`. The tool is a copy of the simulation API's, reading what differs between repositories from the registry's `[repository]` table. The wheels are unchanged, the build leaves the tool, the registry and their documents out of the `microcosm-emitter` source archive, and the artifact check refuses an archive that holds them.


## [0.11.1] - 2026-10-29

### Fixed

- The telemetry module no longer stops in two cases. A login saved by `hf auth login` that this user may not read, or that is not text, with neither `HF_TOKEN` nor `HUGGINGFACE_TOKEN` set, keeps runs pending with the reason `huggingface_login_unreadable`, with one warning that names only the error's type; the login is read again with backoff, and once it can be read the runs are delivered. As soon as the login can be read again, the reason is cleared, including for runs already registered, and the shutdown drain retries a collector outage as usual. Other errors from huggingface_hub, such as a failed OIDC token exchange while `HF_OIDC_RESOURCE` is set, are not reported as an unreadable login: the telemetry module handles them as before, and `microcosm-emitter telemetry-token` now exits 7 (an unexpected error, naming its type) instead of 3, because the exchange fails before the collector is contacted. A collector answer that is not valid HTTP or ends early, such as a truncated chunked answer, during run registration or event upload is retried with backoff like other network failures, and the run's state does not change. The token exchange also refuses a collector `access_token` with characters other than visible ASCII, such as a space, as an answer without a usable token, so `microcosm-emitter telemetry-token` exits 5 instead of printing a token that the emitter given it would refuse, and a workstation's telemetry module retries the exchange instead of stopping.


## [0.11.0] - 2026-10-29

### Added

- `microcosm-emitter telemetry-token --lifetime-seconds N` exchanges this machine's Hugging Face credential for a telemetry-only collector token and prints it, its expiry and the collector origin as JSON on standard output, with its own exit code for each failure; it never prints the Hugging Face credential, nor the token anywhere else. An emitter given such a token in `MICROCOSM_COLLECTOR_TOKEN`, `MICROCOSM_COLLECTOR_TOKEN_EXPIRES_AT` and `MICROCOSM_COLLECTOR_ORIGIN` uses it instead of a Hugging Face credential and sends it only to that collector, so the Orrery module's jobs wait with `credential_withheld_from_destination`. The origin variable is only checked, and an unusable value in any of the three stops an emitter with the telemetry or Orrery module at start, before it accepts any request from the build; one with only the Hugging Face module starts, with collector submissions off. From 30 seconds before that token expires, or after a 401, runs stay pending for a later emitter with a Hugging Face login instead of becoming local-only. A Hugging Face credential with characters other than visible ASCII, such as a pasted space or a line break, cannot be sent as a bearer token: it is never sent, counts as refused, gets its own telemetry warning, and makes the Orrery module's jobs wait with `credential_unsendable`. `microcosm-emitter version` also prints the collector origin.


## [0.10.0] - 2026-10-28

### Added

- - Send to the collector's production hostname by default (`PRODUCTION_COLLECTOR_URL`), instead of the Cloud Run address of the same production service. The hostname stays the same when the collector moves to another Google Cloud project. The Cloud Run address stays in `TRUSTED_COLLECTOR_ORIGINS` as `CLOUD_RUN_COLLECTOR_URL`, so a module configuration's `collector_origin` can still select it. No interface release passes that setting today, so rolling back the hostname needs a new emitter release. No environment variable selects the destination.
  - Treat the hostname and the Cloud Run address (`PRODUCTION_COLLECTOR_ORIGIN_PAIR`) as one collector: collector submissions queued for either are delivered through the origin the emitter resolves. Submissions that earlier releases queued for the Cloud Run address are submitted and checked through the hostname after an upgrade, and a bundle handed over again joins its queued submission instead of printing "A bundle could not be queued for the collector". Submissions queued for any other origin, such as a development collector or another trusted origin, go only to an emitter at that origin.


## [0.9.0] - 2026-10-28

### Added

- Choose the collector origin in one place for every service module: telemetry, Orrery graph publication, and the Hugging Face module's collector submissions. A module's new `collector_origin` setting may select any origin in the package's trusted set, `TRUSTED_COLLECTOR_ORIGINS`, and is refused otherwise: the telemetry and Orrery modules fail to start, and the Hugging Face module switches collector submissions off with one warning. The set holds only the current production collector, so the default and every accepted value are unchanged. No environment variable selects the destination, and the development URL still must be on loopback.


## [0.8.0] - 2026-10-27

### Added

- Submit staged bundles' calibration diagnostics and Orrery inputs to the collector's artifact intake, off by default: a bundle hand-over may carry `CollectorProvenance` (country, build, licensed data, release), and with `collector_submissions` switched on the `huggingface` module submits the files it names after the bundle's Hugging Face commit, through the `artifacts:submit` credential, signed uploads and completion, retrying outages from the durable hand-over queue. Once completion accepts a submission, the emitter checks its status in the background (`GET /v1/submissions/{id}`, 10 seconds after acceptance, then twice as long each time up to ten minutes, for at most a day) and, once it is `succeeded`, `rejected` or `failed`, stores the collector's receipt and reason; builds never wait for this, and the checks resume in the next emitter on the machine. The interface's new `EmitterClient.collector_submission_receipt` answers at once with each submission's state, and a rejected, failed or timed-out submission is also reported on standard error. It follows the contract in microcosm-collector's `docs/artifact-submissions.md`: a token is used only when the exchange grants `artifacts:submit`, and a collector without intake leaves the hand-over pending for an hour. Calibration data may be public; only the Orrery outputs of licensed builds stay private until cleared, and native evidence is never published. Submissions run on a worker thread of their own, so they never delay Hugging Face commits or the commits at shutdown; an attempt keeps its hand-over's two-minute lease renewed while it runs, so a second emitter on the same machine never repeats the same upload alongside it; every request has a time limit, and an upload is never stopped for its total time: it fails only when one 64 KiB piece of a file takes more than 60 seconds to send (an average below about 8.7 kbit/s over that piece).


## [0.7.0] - 2026-10-22

### Added

- Add the release writer and the interface's `publish_release`, `promote_build`, `withdraw_build` and `release_receipt` calls. Each build is written to `releases/<release>/<build>/` with an updated `releases.json` in one commit pinned to `main`'s head, re-applied after a parent-commit conflict, and checked against the shared rules: no new tags, no `latest*.json` files, no change to an existing build folder, and no change of `current` while any `latest*.json` file exists. Each request carries a `request_id`, so a repeated change is applied again while a resent request is applied once. Nothing calls the writer yet. A change still pending an hour after its hand-over is refused (`REQUEST_EXPIRED`), and a promotion is refused (`NEWER_CHANGE_LANDED`) when a promotion, or a publication that makes its build current, to the same release and requested after it landed first, so a queued change never puts back an older current build. Withdrawals never change `current`, so they are never refused for order and never count as newer. Request times more than five minutes after the Hub's date for the commit that records them are ignored, so one machine whose clock runs fast cannot block or unprotect other machines' changes. A publication overtaken in that way still lists its build and leaves `current` as the newer change set it, so two publications that land at once both keep their builds. Every release receipt names the release's current build after the change (`current`), so a caller can tell whether a publication made its build current.
- Add `microcosm_emitter_interface.releases`: the shape of each dataset repository's `releases.json`, the changes the release writer makes (publish a build, make a build current, withdraw a build), and the checks every write must pass, so Microcosm and the emitter run the same code. A `releases.json` above 4 MiB, or nested too deeply to decode, is refused as invalid, and so is a manifest nested too deeply.


## [0.6.0] - 2026-10-21

### Added

- Add `stage_dataset_bundle`, `dataset_bundle_receipt` and `check_write_access`. A build hands over its staged dataset bundle with each file's role; the emitter writes it under `staged/<run_id>/` in one commit with Microcosm's message, paths and idempotency (`already_staged`, `REMOTE_DIFFERS`), and retries Hub failures from the durable queue. The emitter copies the bundle's small files (each up to 32 MiB, up to 64 MiB per hand-over) into its queue before answering, so the build may rewrite them at once, as Microcosm does with its build manifest, checksum listing and build record; it uploads larger files from their paths and never uploads one whose bytes changed after the hand-over. Bundles upload on a worker thread of their own, so a long upload never delays run-file commits to another repository, the commit at shutdown, or a read-back.
- Add a durable Hugging Face hand-over queue in its own SQLite database next to the spool database (`events.handovers.sqlite3`, with its own Alembic history), so the shared spool database stays at a revision that released emitters accept; `HuggingFaceSettings.handover_database_path` can name another file. Staging run files keep only the newest handed-over bytes per repository path; dataset bundles and releases are jobs with leases, retries and receipts; and a per-repository schedule spaces commits and lets one writer on a machine hold a repository at a time. Hugging Face calls use the build's own credential, found in the same order as telemetry's.
- Add the `huggingface` emitter module and the interface's `stage_run_files`, `run_files_receipt` and `read_back_run_files` calls. A build hands over its staging run files; the emitter writes them at the same paths with the same bytes as Microcosm's staging writers (`runs/<run_id>/...`, and for staging contract version 1 `latest_staging.json` and a merged `runs.json`), in one Hugging Face commit per repository per cycle instead of one commit per file. Uploads stay best-effort and are retried from the durable queue.


## [0.5.1] - 2026-10-21

### Fixed

- - Lock certifi 2026.10.19, which removes the "emSign ECC Root CA - G3" root. The previously locked certifi 2026.7.22 trusted eMudhra intermediate CA certificates whose private keys can be recovered from their public certificates (https://emudhra.we-have-a-problem.com), so a development or CI environment synced from the lockfile could accept forged certificates for the collector or Orrery publication hosts. Only the lockfile changes: `uv tool install microcosm-emitter` resolves its own dependency versions.


## [0.5.0] - 2026-10-21

### Added

- Add the `microcosm-emitter-interface` distribution: a dependency-free package that a Microcosm build depends on with a version range. `EmitterClient.start` runs the installed `microcosm-emitter` command as the build's child process, which inherits the build's environment and finds the same Hugging Face credential, and refuses an emitter that does not accept its socket protocol version. It offers typed calls for telemetry events and Orrery input hand-overs, and never raises into the build: not because the emitter is missing or refusing a request, and not because an argument cannot be converted to JSON. A refused call reports why in `EmitterClient.last_failure`. The emitter's in-process telemetry and Orrery clients now build their messages with the interface's code, and the in-process Orrery client reports an argument it cannot send (`invalid_arguments`) instead of raising.


## [0.4.0] - 2026-10-20

### Added

- Add the `microcosm-emitter` command, so `uv tool install microcosm-emitter` installs the emitter outside the build's Python environment. A build starts `microcosm-emitter host` as its own child process, which inherits the build's environment and user. The host can read its parent's creation time itself, and can skip requested modules that it does not install (it still refuses to start if none is installed). Only a host started by `microcosm-emitter host` answers `hello`, with the emitter version, accepted socket protocol versions and loaded and skipped modules; a host started with `python -m microcosm_emitter.host` refuses it.


## [0.3.0] - 2026-10-14

### Removed

- Remove the unused TypeScript reader `@policyengine/microcosm-provider-orrery`, so each release now publishes only the `microcosm-emitter` Python distribution to PyPI.


## [0.2.1] - 2026-10-14

### Fixed

- Publish the reader tarball by its relative path. npm treated the bare reader-dist path as a GitHub repository and never published the reader for 0.2.0.


## [0.2.0] - 2026-10-14

### Added

- Extract the local-service host, thin build adapter, and required telemetry library into the `microcosm-emitter` distribution.
- Add independent completed-graph publication and verified Orrery document readers alongside telemetry in the local provider.

### Changed

- Release automatically on every merge to main: bump one shared version from the changelog fragment types, commit the changelog, run all checks, tag the commit with the bare version, then publish to PyPI and npm through trusted publishing. Pull requests now require a typed changelog fragment, and GitHub releases no longer trigger publication.
- Define explicit types for publication inventories and results, and return a frozen record when reserving a graph upload.
- Integrate completed-graph publication into the single microcosm-emitter package. Keep graph adapters limited to socket requests and preserve shared SQLAlchemy/Alembic persistence, telemetry lifecycle behavior and separate TypeScript readers.
- Consolidate the process host and required telemetry library into one `microcosm-emitter` distribution, including Python imports, installed-module registration, CI, artifact verification, and publication.

  Rename the GitHub project to `PolicyEngine/microcosm-emitter` and update source metadata, installation checks, and publishing documentation.

  Rename the CI package-build job to `build-packages` and update its dependent jobs.

### Fixed

- Use a shared 15-second startup default, enforce configuration and readiness deadlines, and report safe startup failure reasons without retaining private exception details.
- Keep graph file requests independent of telemetry acknowledgements, drain accepted requests before closing modules, and prevent older attempts from replacing newer graph publication status documents.
- Preserve valid stage identifiers unchanged in telemetry events and heartbeats. Reject malformed stage identifiers before persistence while continuing to redact credentials from messages and details.
- Preserve validation-refused build outcomes and caller-supplied failure codes in the telemetry service. Allow shared-host cleanup to wait until graph publication finishes. Retain only rejected producers' records locally after permanent collector HTTP client errors, and test these behaviors against the installed package and collector.
- Keep graph publication running when a preserved directory is removed or the local queue reports an error, and record the latest status only after the queue commit.
- Move stage tracking, event construction, and credential redaction into the separate local telemetry emitter service. Keep the build adapter limited to process startup, request serialization, socket transport, and shutdown. Commit all events from each request atomically before acknowledging it.

  Wait for a successful socket ping before runtime tests send requests, and clean up the service when test setup fails. Cover delayed listening and failed initialization with regression tests.
