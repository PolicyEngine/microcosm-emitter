"""Release publications reach the collector after their release commit, if switched on.

The module tests send the ``publish_release`` message as the interface sends
it, ``collector`` included, so they run against any emitter.
"""

import hashlib
import json
from datetime import UTC, datetime

import pytest
from earlier_interface import NO_EXPECTED_CURRENT_BUILD
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError
from given_token import given_token_variables

from microcosm_emitter_interface.bundles import handover_identifier
from microcosm_emitter_interface.publication import (
    RELEASE_CHANGE,
    PublishRelease,
    ReleaseFile,
)
from microcosm_emitter_interface.releases import ReleasesRecord, add_build
from microcosm_emitter_interface.submissions import CollectorProvenance

RELEASE = "microcosm-uk-2024-25-national"
BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
#: A build another machine publishes and makes current.
OTHER_BUILD = "uk-frs-calibration-attempt-20261102T101500Z-91ab33c0"
#: How long a release change may stay pending before it is refused.
RELEASE_CHANGE_EXPIRY_SECONDS = 3600
PROVENANCE = CollectorProvenance(
    country_code="UK", build_id=BUILD, licensed_data=True, release=RELEASE
)
DIAGNOSTICS = b'{"schema": 8}'
#: When the emitter first checks an accepted submission's status.
FIRST_STATUS_CHECK_SECONDS = 10
BUILD_MANIFEST = b'{"outputs": {}}'
PARENT_BUILD_MANIFEST = b'{"build": "us-parent"}'
REFORM_VALIDATION = b'{"reforms": []}'
REPORT = b'{"kind": "microcosm_verification_report", "verdict": "passed"}'
#: Two optional calibration-diagnostics files a build may also hand over.
PARENT_AND_REFORM_FILES = {
    "parent_build_manifest.json": ("parent_build_manifest", PARENT_BUILD_MANIFEST),
    "reform_validation.json": ("reform_validation", REFORM_VALIDATION),
}


def release_contents(build=BUILD):
    return {
        "release_manifest.json": (
            "release_manifest",
            json.dumps({"release": RELEASE, "build": build}).encode(),
        ),
        "microcosm_uk_2024_25.h5": ("dataset", b"synthetic h5 bytes"),
        "calibration_diagnostics.json": ("calibration_diagnostics", DIAGNOSTICS),
        "build_manifest.json": ("build_manifest", BUILD_MANIFEST),
    }


def publication(
    controls,
    *,
    collector=PROVENANCE,
    request_id="release-request-1",
    extra_files=None,
    make_current=False,
):
    """Write the build's files; return the ``publish_release`` message for them.

    ``extra_files`` adds files to the build's usual ones, by name, each with
    its role and content. ``make_current`` asks for the build to be made
    current.
    """
    directory = controls.tmp_path / "releases" / BUILD
    directory.mkdir(parents=True, exist_ok=True)
    files = []
    contents = {**release_contents(), **(extra_files or {})}
    for name, (role, content) in contents.items():
        (directory / name).write_bytes(content)
        files.append(
            ReleaseFile(
                name=name,
                role=role,
                local_path=directory / name,
                sha256=hashlib.sha256(content).hexdigest(),
                bytes=len(content),
            )
        )
    message = PublishRelease(
        repository=PRIVATE_REPOSITORY,
        release=RELEASE,
        build=BUILD,
        release_role="national_default",
        make_current=make_current,
        files=files,
        request_id=request_id,
        **NO_EXPECTED_CURRENT_BUILD,
    ).message()
    if collector is not None:
        message["collector"] = collector.message()
    return message


def build_file(controls, name):
    return controls.tmp_path / "releases" / BUILD / name


def handover_id_of(message):
    return handover_identifier(RELEASE_CHANGE, message)


def hand_over(controls, message):
    """Hand the publication over; its receipt names the identifier of all of it.

    The ``collector`` field is part of the queued request, so it is part of
    the identifier.
    """
    receipt = controls.module.query(message)["receipt"]
    assert receipt["handover_id"] == handover_id_of(message)
    return receipt


def release_receipt(controls, message):
    return controls.module.query(
        {
            "protocol_version": 1,
            "command": "handover_receipt",
            "handover_id": handover_id_of(message),
        }
    )["receipt"]


def collector_receipt(controls, message):
    return controls.module.query(
        {
            "protocol_version": 1,
            "command": "collector_submission_receipt",
            "handover_id": handover_id_of(message),
        }
    )["receipt"]


def cycle(controls):
    controls.module.delivery.run_cycle()
    if controls.module.collector_delivery is not None:
        controls.module.collector_delivery.run_cycle()


def test_a_described_publication_reaches_the_collector_after_its_release_commit(
    submitting_module,
):
    controls = submitting_module
    message = publication(controls)
    assert hand_over(controls, message)["status"] == "pending"

    cycle(controls)

    release_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1]
    published = release_receipt(controls, message)
    assert (published["status"], published["commit"]) == (
        "published",
        release_commit.oid,
    )
    (created,) = controls.collector.created
    assert created["kind"] == "calibration-diagnostics"
    assert created["licensed_data"] is True
    assert created["provenance"] == {
        "run_id": BUILD,
        "build_id": BUILD,
        "country_code": "UK",
        "release": RELEASE,
        "huggingface": {
            "repo": PRIVATE_REPOSITORY,
            "commit": release_commit.oid,
            "folder": f"releases/{RELEASE}/{BUILD}",
        },
    }
    assert [(file["name"], file["role"]) for file in created["files"]] == [
        ("build_manifest.json", "build_manifest"),
        ("calibration_diagnostics.json", "calibration_diagnostics"),
        ("release_manifest.json", "release_manifest"),
    ]
    receipt = collector_receipt(controls, message)
    assert receipt["handover_id"] == handover_id_of(message)
    assert receipt["status"] == "awaiting_final_status"
    [submitted] = receipt["submissions"]
    assert submitted["kind"] == "calibration-diagnostics"
    assert submitted["submission_id"] in controls.collector.submissions


def test_the_collector_waits_for_the_release_commit(submitting_module):
    controls = submitting_module
    message = publication(controls)
    hand_over(controls, message)
    controls.remove_credential()

    cycle(controls)
    waiting = collector_receipt(controls, message)
    controls.restore_credential()
    controls.clock.advance(600)
    cycle(controls)

    assert (waiting["status"], waiting["error_code"]) == (
        "pending",
        "WAITING_FOR_HUGGING_FACE",
    )
    assert controls.collector.created
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_a_publication_hugging_face_refused_is_not_submitted(submitting_module):
    controls = submitting_module
    message = publication(controls)
    hand_over(controls, message)
    # The dataset is not submitted, so it is not copied: the release writer
    # re-hashes it and refuses the publication.
    dataset = build_file(controls, "microcosm_uk_2024_25.h5")
    dataset.write_bytes(b"X" * len(dataset.read_bytes()))

    cycle(controls)
    controls.clock.advance(600)
    cycle(controls)

    assert release_receipt(controls, message)["status"] == "refused"
    receipt = collector_receipt(controls, message)
    assert (receipt["status"], receipt["error_code"]) == (
        "skipped",
        "NOT_PUBLISHED_ON_HUGGING_FACE",
    )
    assert receipt["submissions"] == []
    assert controls.collector.created == []


def test_a_publication_without_provenance_goes_only_to_hugging_face(
    submitting_module,
):
    controls = submitting_module
    message = publication(controls, collector=None)
    hand_over(controls, message)

    cycle(controls)

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message) is None
    assert controls.collector.created == []


def test_publications_are_not_submitted_by_default(default_module):
    controls = default_module
    message = publication(controls)
    hand_over(controls, message)

    cycle(controls)

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message) is None
    assert controls.collector.exchange_requests == []


def test_a_publication_submits_its_files_as_they_were_handed_over(
    submitting_module,
):
    controls = submitting_module
    message = publication(controls)
    hand_over(controls, message)
    controls.module.delivery.run_cycle()
    assert release_receipt(controls, message)["status"] == "published"

    # Once the release has landed, the build may rewrite or remove its files.
    build_file(controls, "calibration_diagnostics.json").write_bytes(b'{"schema": 9}')
    build_file(controls, "build_manifest.json").unlink()
    controls.module.collector_delivery.run_cycle()

    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"
    assert sorted(controls.collector.objects.values()) == sorted(
        [
            BUILD_MANIFEST,
            DIAGNOSTICS,
            release_contents()["release_manifest.json"][1],
        ]
    )


def test_a_publication_submits_its_parent_build_manifest_and_reform_validation(
    submitting_module,
):
    """Both are optional calibration-diagnostics roles, copied at hand-over."""
    controls = submitting_module
    message = publication(controls, extra_files=PARENT_AND_REFORM_FILES)
    hand_over(controls, message)
    kept = sorted(controls.module.queue.copied_files(handover_id_of(message)))
    controls.module.delivery.run_cycle()
    assert release_receipt(controls, message)["status"] == "published"

    # Once the release has landed, the build may remove the files submitted.
    build_file(controls, "parent_build_manifest.json").unlink()
    build_file(controls, "reform_validation.json").unlink()
    controls.module.collector_delivery.run_cycle()

    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"
    (created,) = controls.collector.created
    assert created["kind"] == "calibration-diagnostics"
    assert [(file["name"], file["role"]) for file in created["files"]] == [
        ("build_manifest.json", "build_manifest"),
        ("calibration_diagnostics.json", "calibration_diagnostics"),
        ("parent_build_manifest.json", "parent_build_manifest"),
        ("reform_validation.json", "reform_validation"),
        ("release_manifest.json", "release_manifest"),
    ]
    assert kept == [
        "build_manifest.json",
        "calibration_diagnostics.json",
        "parent_build_manifest.json",
        "reform_validation.json",
        "release_manifest.json",
    ]
    assert sorted(controls.collector.objects.values()) == sorted(
        [
            BUILD_MANIFEST,
            DIAGNOSTICS,
            PARENT_BUILD_MANIFEST,
            REFORM_VALIDATION,
            release_contents()["release_manifest.json"][1],
        ]
    )


def test_a_publication_submits_its_verification_report_with_its_diagnostics(
    submitting_module,
):
    """It is copied at hand-over, as the build's other submitted files are."""
    controls = submitting_module
    message = publication(
        controls,
        extra_files={"verification_report.json": ("verification_report", REPORT)},
    )
    hand_over(controls, message)
    controls.module.delivery.run_cycle()
    assert release_receipt(controls, message)["status"] == "published"

    # Once the release has landed, the build may rewrite its report.
    build_file(controls, "verification_report.json").write_bytes(b"{}")
    controls.module.collector_delivery.run_cycle()

    [created] = controls.collector.created
    assert created["kind"] == "calibration-diagnostics"
    assert {
        "name": "verification_report.json",
        "role": "verification_report",
        "size": len(REPORT),
        "sha256": hashlib.sha256(REPORT).hexdigest(),
    } in created["files"]
    assert REPORT in controls.collector.objects.values()
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_an_already_published_build_names_the_commit_that_added_its_folder(
    submitting_module,
):
    controls = submitting_module
    first = publication(controls, collector=None, request_id="release-request-1")
    hand_over(controls, first)
    cycle(controls)
    folder_commit = release_receipt(controls, first)["commit"]
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    later_head = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid

    # The same build handed over again, now described: the writer finds it
    # published, and the submission names the commit that added its folder.
    again = publication(controls, request_id="release-request-2")
    hand_over(controls, again)
    cycle(controls)

    assert release_receipt(controls, again)["status"] == "published"
    assert folder_commit != later_head
    (created,) = controls.collector.created
    assert created["provenance"]["huggingface"]["commit"] == folder_commit


@pytest.mark.parametrize("failure", ["error", "no-commit-reported"])
def test_a_described_repeat_of_a_published_build_waits_for_its_folder_commit(
    submitting_module, monkeypatch, failure
):
    """The provenance names the commit that added the folder, never a later head."""
    from microcosm_emitter.huggingface.service.hub import DatasetRepository

    controls = submitting_module
    first = publication(controls, collector=None, request_id="release-request-1")
    hand_over(controls, first)
    cycle(controls)
    folder_commit = release_receipt(controls, first)["commit"]
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    again = publication(controls, request_id="release-request-2")
    hand_over(controls, again)
    with monkeypatch.context() as patch:
        if failure == "error":
            controls.hub.fail_next("get_paths_info", FakeHubHTTPError(503))
        else:
            patch.setattr(DatasetRepository, "last_commit", lambda self, path: None)
        cycle(controls)
        waiting = release_receipt(controls, again)
        waiting_collector = collector_receipt(controls, again)
    controls.clock.advance(600)
    cycle(controls)

    assert (waiting["status"], waiting["error_code"], waiting["commit"]) == (
        "pending",
        "REPOSITORY_UNAVAILABLE",
        None,
    )
    assert waiting_collector["error_code"] == "WAITING_FOR_HUGGING_FACE"
    assert release_receipt(controls, again)["commit"] == folder_commit
    (created,) = controls.collector.created
    assert created["provenance"]["huggingface"]["commit"] == folder_commit


def test_an_undescribed_repeat_of_a_published_build_needs_no_reported_commit(
    submitting_module, monkeypatch
):
    """Only collector provenance needs the commit that added the folder."""
    from microcosm_emitter.huggingface.service.hub import DatasetRepository

    controls = submitting_module
    first = publication(controls, collector=None, request_id="release-request-1")
    hand_over(controls, first)
    cycle(controls)
    again = publication(controls, collector=None, request_id="release-request-2")
    hand_over(controls, again)
    with monkeypatch.context() as patch:
        patch.setattr(DatasetRepository, "last_commit", lambda self, path: None)
        cycle(controls)

    assert release_receipt(controls, again)["status"] == "published"


def test_refused_collector_settings_give_a_described_publication_a_skipped_receipt(
    module_factory, refused_collector_settings
):
    controls = module_factory.start(
        collector_submissions=True, **refused_collector_settings
    )
    try:
        message = publication(controls)
        hand_over(controls, message)
        cycle(controls)
        plain = publication(controls, collector=None, request_id="release-request-2")
        hand_over(controls, plain)

        assert release_receipt(controls, message)["status"] == "published"
        assert collector_receipt(controls, message) == {
            "handover_id": handover_id_of(message),
            "destination": "collector",
            "status": "skipped",
            "error_code": "COLLECTOR_SETTINGS_REFUSED",
            "attempts": 0,
            "submissions": [],
        }
        assert collector_receipt(controls, plain) is None
    finally:
        controls.module.close(0)
    assert controls.collector.exchange_requests == []


def test_unusable_given_token_variables_give_a_described_publication_a_skipped_receipt(
    module_factory, collector, monkeypatch
):
    # A token the runner obtained from another collector than this module's.
    for name, value in given_token_variables("https://collector.example.test").items():
        monkeypatch.setenv(name, value)
    controls = module_factory.start(
        collector_submissions=True, development_collector_url=collector.origin
    )
    try:
        message = publication(controls)
        hand_over(controls, message)

        receipt = collector_receipt(controls, message)
    finally:
        controls.module.close(0)
    assert (receipt["status"], receipt["error_code"]) == (
        "skipped",
        "COLLECTOR_SETTINGS_REFUSED",
    )


def test_refused_settings_answer_with_the_row_another_emitter_queued(
    module_factory, collector
):
    """Emitters on one machine share the hand-over database."""
    earlier = module_factory.start(
        collector_submissions=True, development_collector_url=collector.origin
    )
    message = publication(earlier)
    try:
        hand_over(earlier, message)
        cycle(earlier)
        submitted = collector_receipt(earlier, message)
    finally:
        earlier.module.close(0)
    refused = module_factory.start(
        collector_submissions=True, collector_origin="https://collector.example.test"
    )
    try:
        answered = collector_receipt(refused, message)
    finally:
        refused.module.close(0)

    assert submitted["status"] == "awaiting_final_status"
    assert answered == submitted


def test_a_publication_whose_provenance_names_another_build_is_refused(
    submitting_module,
):
    controls = submitting_module
    another = CollectorProvenance(
        country_code="UK",
        build_id="uk-frs-calibration-attempt-another",
        licensed_data=True,
        release=RELEASE,
    )
    message = publication(controls, collector=another)

    receipt = controls.module.query(message)["receipt"]

    assert (receipt["status"], receipt["error_code"]) == ("refused", "INVALID_REQUEST")
    assert collector_receipt(controls, message) is None


def test_a_publications_copies_are_removed_once_both_rows_have_settled(
    submitting_module,
):
    controls = submitting_module
    message = publication(controls)
    hand_over(controls, message)
    cycle(controls)
    queue = controls.module.queue
    kept = sorted(queue.copied_files(handover_id_of(message)))
    (submission_id,) = controls.collector.submissions
    controls.collector.finish(submission_id, "succeeded")

    controls.clock.advance(FIRST_STATUS_CHECK_SECONDS)
    controls.module.collector_delivery.run_cycle()

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message)["status"] == "succeeded"
    assert kept == [
        "build_manifest.json",
        "calibration_diagnostics.json",
        "release_manifest.json",
    ]
    assert queue.copied_files(handover_id_of(message)) == {}


def test_handing_a_publication_over_again_copies_nothing_more(
    submitting_module, monkeypatch
):
    from microcosm_emitter.huggingface.service import module as module_module

    controls = submitting_module
    message = publication(controls)
    copied = []
    copy = module_module.copy_publication_files

    def recording_copy(change, names):
        copied.append(change.build)
        return copy(change, names)

    monkeypatch.setattr(module_module, "copy_publication_files", recording_copy)

    hand_over(controls, message)
    hand_over(controls, message)

    assert copied == [BUILD]
    assert collector_receipt(controls, message)["status"] == "pending"


def record_at(controls, commit):
    return controls.hub.files(PRIVATE_REPOSITORY, revision=commit)["releases.json"]


def expected_promotion(
    previous_current, *, verification_report_sha256=None, forced_reason=None
):
    """Return the ``provenance.promotion`` of a publication made current."""
    return {
        "change": "publish",
        "previous_current": previous_current,
        "withdrawn_build": None,
        "verification_report_sha256": verification_report_sha256,
        "forced_reason": forced_reason,
    }


def releases_record_body(*, commit, record, promotion):
    """Return the ``releases-record`` body naming ``BUILD`` and ``commit``.

    ``promotion`` is the body's ``provenance.promotion``; ``None`` leaves it out.
    """
    provenance = {
        "run_id": BUILD,
        "build_id": BUILD,
        "country_code": "UK",
        "release": RELEASE,
        "huggingface": {
            "repo": PRIVATE_REPOSITORY,
            "commit": commit,
            "folder": f"releases/{RELEASE}/{BUILD}",
        },
    }
    if promotion is not None:
        provenance["promotion"] = promotion
    return {
        "contract_version": 1,
        "kind": "releases-record",
        "licensed_data": True,
        "provenance": provenance,
        "files": [
            {
                "name": "releases.json",
                "role": "releases_record",
                "size": len(record),
                "sha256": hashlib.sha256(record).hexdigest(),
            }
        ],
    }


def created_kinds(controls):
    return [created["kind"] for created in controls.collector.created]


def another_machine_makes_its_build_current(controls, *, requested_at=None):
    """Commit, as another machine's release writer, ``OTHER_BUILD`` as current.

    With ``requested_at``, the commit's title says that machine's change was
    requested then, as the release writer's titles do.
    """
    files = controls.hub.files(PRIVATE_REPOSITORY)
    record = (
        ReleasesRecord.parse(files["releases.json"])
        if "releases.json" in files
        else ReleasesRecord.empty()
    )
    record = add_build(
        record,
        release=RELEASE,
        build=OTHER_BUILD,
        release_role="national_default",
        published_at="2026-11-02T10:15:00+00:00",
        make_current=True,
    )
    title = f"Publish build {OTHER_BUILD} of {RELEASE} and make it current"
    if requested_at is not None:
        requested = datetime.fromtimestamp(requested_at, UTC)
        title += (
            f" [newest requests: {RELEASE}="
            f"{requested.isoformat(timespec='microseconds')}]"
        )
    controls.hub.write_directly(
        PRIVATE_REPOSITORY,
        {
            f"releases/{RELEASE}/{OTHER_BUILD}/release_manifest.json": json.dumps(
                {"release": RELEASE, "build": OTHER_BUILD}
            ).encode(),
            "releases.json": record.serialize(),
        },
        message=title,
    )


def test_a_publication_made_current_submits_the_releases_json_it_committed(
    submitting_module,
):
    controls = submitting_module
    message = publication(controls, make_current=True)
    hand_over(controls, message)

    cycle(controls)

    release_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        release_commit,
        BUILD,
    )
    record = record_at(controls, release_commit)
    assert json.loads(record)["releases"][RELEASE]["current"] == BUILD
    assert created_kinds(controls) == ["calibration-diagnostics", "releases-record"]
    # The repository had no current build before the publication.
    assert controls.collector.created[-1] == releases_record_body(
        commit=release_commit, record=record, promotion=expected_promotion(None)
    )
    receipt = collector_receipt(controls, message)
    assert receipt["status"] == "awaiting_final_status"
    assert [entry["kind"] for entry in receipt["submissions"]] == [
        "calibration-diagnostics",
        "releases-record",
    ]


def test_a_publication_made_current_names_the_replaced_build_report_and_reason(
    submitting_module,
):
    """Its report's SHA-256 and its reason go with the build current before it."""
    controls = submitting_module
    another_machine_makes_its_build_current(controls)
    reason = "Approved by the release owner after review."
    message = publication(
        controls,
        make_current=True,
        extra_files={"verification_report.json": ("verification_report", REPORT)},
    )
    # As PublishRelease.message() sends a given reason.
    message["forced_reason"] = reason
    hand_over(controls, message)

    cycle(controls)

    release_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    assert release_receipt(controls, message)["current"] == BUILD
    assert controls.collector.created[-1] == releases_record_body(
        commit=release_commit,
        record=record_at(controls, release_commit),
        promotion=expected_promotion(
            OTHER_BUILD,
            verification_report_sha256=hashlib.sha256(REPORT).hexdigest(),
            forced_reason=reason,
        ),
    )


def test_a_publication_not_made_current_sends_no_releases_record(submitting_module):
    controls = submitting_module
    message = publication(controls, make_current=False)
    hand_over(controls, message)

    cycle(controls)

    assert release_receipt(controls, message)["current"] is None
    assert created_kinds(controls) == ["calibration-diagnostics"]
    kept = controls.module.queue.copied_files(handover_id_of(message))
    assert "releases.json" not in kept


def test_a_publication_overtaken_by_a_newer_change_sends_no_releases_record(
    submitting_module,
):
    """It lists its build but leaves current as the newer change set it."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    hand_over(controls, message)
    another_machine_makes_its_build_current(controls, requested_at=controls.clock() + 1)

    cycle(controls)

    landed = release_receipt(controls, message)
    assert (landed["status"], landed["current"]) == ("published", OTHER_BUILD)
    assert created_kinds(controls) == ["calibration-diagnostics"]
    receipt = collector_receipt(controls, message)
    assert [entry["kind"] for entry in receipt["submissions"]] == [
        "calibration-diagnostics"
    ]


@pytest.mark.parametrize(
    "another_build_current_since", [False, True], ids=["still-current", "replaced"]
)
def test_a_publication_made_current_whose_result_was_lost_submits_its_releases_json(
    submitting_module, another_build_current_since
):
    """The retry finds its build published, and sends the commit that added it."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    hand_over(controls, message)
    controls.hub.fail_after_next_commit(FakeHubHTTPError(503))

    cycle(controls)
    lost = release_receipt(controls, message)
    publication_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    if another_build_current_since:
        another_machine_makes_its_build_current(controls)
    else:
        controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    controls.clock.advance(600)
    cycle(controls)

    assert (lost["status"], lost["error_code"]) == ("pending", "UPLOAD_FAILED")
    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        publication_commit,
        OTHER_BUILD if another_build_current_since else BUILD,
    )
    assert created_kinds(controls) == ["calibration-diagnostics", "releases-record"]
    assert controls.collector.created[-1] == releases_record_body(
        commit=publication_commit,
        record=record_at(controls, publication_commit),
        promotion=expected_promotion(None),
    )


def test_a_publication_made_current_that_lands_before_its_answer_is_submitted(
    submitting_module, monkeypatch
):
    """Its collector row is queued first, so its releases.json is kept for it."""
    from microcosm_emitter.huggingface.service.delivery import RELEASE_CHANGE_KINDS

    controls = submitting_module
    queue = controls.module.queue
    queue_job = queue.enqueue_job

    def queue_then_land(**fields):
        receipt = queue_job(**fields)
        if fields["kind"] in RELEASE_CHANGE_KINDS:
            controls.module.delivery.run_cycle()
        return receipt

    monkeypatch.setattr(queue, "enqueue_job", queue_then_land)
    message = publication(controls, make_current=True)
    hand_over(controls, message)
    monkeypatch.undo()

    controls.module.collector_delivery.run_cycle()

    release_commit = release_receipt(controls, message)["commit"]
    assert created_kinds(controls) == ["calibration-diagnostics", "releases-record"]
    assert controls.collector.created[-1] == releases_record_body(
        commit=release_commit,
        record=record_at(controls, release_commit),
        promotion=expected_promotion(None),
    )


def test_a_publication_made_current_waits_until_its_hugging_face_row_is_queued(
    submitting_module,
):
    """Its collector row is queued first, so it waits, at most until expiry."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    delivery = controls.module.collector_delivery
    delivery.enqueue_for_handover(handover_id_of(message), message)

    delivery.run_cycle()
    waiting = collector_receipt(controls, message)
    controls.clock.advance(RELEASE_CHANGE_EXPIRY_SECONDS + 1)
    delivery.run_cycle()

    assert (waiting["status"], waiting["error_code"]) == (
        "pending",
        "WAITING_FOR_HUGGING_FACE",
    )
    receipt = collector_receipt(controls, message)
    assert (receipt["status"], receipt["error_code"]) == (
        "skipped",
        "NOT_PUBLISHED_ON_HUGGING_FACE",
    )
    assert controls.collector.created == []


def test_a_publication_made_current_without_its_kept_releases_json_reports_it(
    submitting_module,
):
    """An emitter release that keeps none may have landed it; the rest goes on."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    hand_over(controls, message)
    queue = controls.module.queue
    job = queue.claim_job(PRIVATE_REPOSITORY, now=controls.clock(), lease_seconds=120)
    assert job is not None
    head = controls.hub.repositories[PRIVATE_REPOSITORY].head.oid
    queue.finish_job(
        job,
        receipt={
            **release_receipt(controls, message),
            "status": "published",
            "commit": head,
            "current": BUILD,
            "attempts": 1,
        },
        retry=False,
        now=controls.clock(),
    )

    controls.module.collector_delivery.run_cycle()

    assert created_kinds(controls) == ["calibration-diagnostics"]
    receipt = collector_receipt(controls, message)
    assert [
        (entry["kind"], entry["status"], entry["error_code"])
        for entry in receipt["submissions"]
    ] == [
        ("calibration-diagnostics", "awaiting_final_status", None),
        ("releases-record", "failed", "RELEASES_RECORD_MISSING"),
    ]


def test_an_earlier_release_leaves_the_collector_row_of_a_publication_made_current(
    submitting_module,
):
    """Emitter releases before this one claim only ``collector_submission`` rows.

    Sharing the hand-over database, such a release could otherwise settle the
    row before its Hugging Face row exists, or without the ``releases-record``.
    """
    controls = submitting_module
    made_current = publication(controls, make_current=True)
    hand_over(controls, made_current)
    not_current = publication(controls, request_id="release-request-2")
    hand_over(controls, not_current)

    claimed = controls.module.queue.claim_job(
        controls.module.collector_delivery.target,
        now=controls.clock(),
        lease_seconds=120,
        destination="collector",
        kinds=["collector_submission"],
    )

    assert claimed is not None
    assert claimed.handover_id == handover_id_of(not_current)


def test_a_repeat_of_a_build_made_current_by_a_later_promotion_reports_no_failure(
    submitting_module,
):
    """The commit that added the build's folder did not make it current."""
    controls = submitting_module
    hand_over(controls, publication(controls))
    cycle(controls)
    controls.module.query(
        {
            "protocol_version": 1,
            "command": "promote_build",
            "request_id": "promotion-1",
            "repository": PRIVATE_REPOSITORY,
            "release": RELEASE,
            "build": BUILD,
        }
    )
    cycle(controls)
    repeat = publication(controls, request_id="release-request-2", make_current=True)
    hand_over(controls, repeat)

    cycle(controls)

    landed = release_receipt(controls, repeat)
    assert (landed["status"], landed["current"]) == ("published", BUILD)
    receipt = collector_receipt(controls, repeat)
    assert receipt["status"] == "awaiting_final_status"
    assert [entry["kind"] for entry in receipt["submissions"]] == [
        "calibration-diagnostics"
    ]


def test_an_overtaken_publication_with_nothing_else_to_submit_is_skipped(
    submitting_module,
):
    """It names no file the collector takes, and its commit left current alone."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    message["files"] = [
        entry
        for entry in message["files"]
        if entry["role"] != "calibration_diagnostics"
    ]
    hand_over(controls, message)
    another_machine_makes_its_build_current(controls, requested_at=controls.clock() + 1)

    cycle(controls)

    assert release_receipt(controls, message)["current"] == OTHER_BUILD
    assert created_kinds(controls) == []
    receipt = collector_receipt(controls, message)
    assert (receipt["status"], receipt["error_code"], receipt["submissions"]) == (
        "skipped",
        "NOT_MADE_CURRENT",
        [],
    )


def test_an_earlier_release_leaves_release_changes_that_need_this_one(
    submitting_module,
):
    """Emitter releases before this one claim only ``release_change`` rows.

    Such a release would land a publication made current without keeping its
    releases.json, and apply a promotion without its report check or reason.
    """
    controls = submitting_module
    made_current = publication(controls, make_current=True)
    hand_over(controls, made_current)
    controls.module.query(
        {
            "protocol_version": 1,
            "command": "promote_build",
            "request_id": "promotion-1",
            "repository": PRIVATE_REPOSITORY,
            "release": RELEASE,
            "build": BUILD,
            "forced_reason": "Approved by the release owner after review.",
        }
    )
    plain = publication(controls, request_id="release-request-2")
    hand_over(controls, plain)

    claims = [
        controls.module.queue.claim_job(
            PRIVATE_REPOSITORY,
            now=controls.clock(),
            lease_seconds=120,
            kinds=["release_change"],
        )
        for _ in range(2)
    ]

    assert [None if claim is None else claim.handover_id for claim in claims] == [
        handover_id_of(plain),
        None,
    ]


def test_a_repeat_of_a_publication_an_earlier_release_queued_prints_no_error(
    submitting_module, capsys
):
    """The rows an earlier release queued, under its own kinds, are the same."""
    controls = submitting_module
    message = publication(controls, make_current=True)
    handover_id = handover_id_of(message)
    for destination, kind, target in [
        ("huggingface", "release_change", PRIVATE_REPOSITORY),
        (
            "collector",
            "collector_submission",
            controls.module.collector_delivery.target,
        ),
    ]:
        controls.module.queue.enqueue_job(
            handover_id=handover_id,
            kind=kind,
            target=target,
            request=message,
            receipt={"handover_id": handover_id, "status": "pending"},
            now=controls.clock(),
            destination=destination,
        )

    hand_over(controls, message)

    assert "could not be queued for the collector" not in capsys.readouterr().err


def test_an_earlier_release_leaves_a_publication_that_adds_a_report(
    submitting_module,
):
    """Its commit's description names the report, which earlier releases omit."""
    controls = submitting_module
    with_report = publication(
        controls,
        collector=None,
        extra_files={
            "verification_report.json": ("verification_report", b'{"checks": []}')
        },
    )
    hand_over(controls, with_report)

    claim = controls.module.queue.claim_job(
        PRIVATE_REPOSITORY,
        now=controls.clock(),
        lease_seconds=120,
        kinds=["release_change"],
    )

    assert claim is None


def test_a_landed_change_of_the_new_kind_is_listed_for_earlier_releases(
    submitting_module,
):
    """Earlier releases order changes to ``current`` by ``release_change`` rows."""
    controls = submitting_module
    made_current = publication(controls, make_current=True)
    hand_over(controls, made_current)
    controls.module.delivery.run_cycle()

    landed = controls.module.queue.requests_with_status(
        PRIVATE_REPOSITORY, kind="release_change", status="published"
    )

    assert [request["request_id"] for _, request in landed] == [
        made_current["request_id"]
    ]
