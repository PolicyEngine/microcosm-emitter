"""Promotions and withdrawals send the collector the ``releases.json`` they wrote.

A promotion or withdrawal with collector provenance, handed over while
collector submissions are switched on, is submitted after its
``releases.json`` commit lands as one ``releases-record`` submission: that
commit's ``releases.json``, naming the build that is current afterwards. The
module tests send the messages as the interface sends them, ``collector``
included, so they run against any emitter.
"""

import hashlib
import json

import pytest
from earlier_interface import NO_EXPECTED_CURRENT_BUILD
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError
from given_token import given_token_variables

from microcosm_emitter_interface.bundles import handover_identifier
from microcosm_emitter_interface.publication import (
    RELEASE_CHANGE,
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
    WithdrawBuild,
)
from microcosm_emitter_interface.releases import ReleasesRecord, make_current
from microcosm_emitter_interface.submissions import CollectorProvenance

RELEASE = "microcosm-uk-2024-25-national"
CURRENT_BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
LATER_BUILD = "uk-frs-calibration-attempt-20261102T101500Z-91ab33c0"
#: When the emitter first checks an accepted submission's status.
FIRST_STATUS_CHECK_SECONDS = 10
#: How long a release change may stay pending before it is refused.
RELEASE_CHANGE_EXPIRY_SECONDS = 3600
#: The two changes to releases.json alone, by their commands.
RECORD_CHANGES = {"promote_build": PromoteBuild, "withdraw_build": WithdrawBuild}


def provenance(build):
    return CollectorProvenance(
        country_code="UK", build_id=build, licensed_data=True, release=RELEASE
    )


def publish(controls, build, *, make_current, request_id, report=None):
    """Publish ``build`` without provenance and let it land; return its receipt.

    ``report`` is the content of the build's verification report, if any.
    """
    directory = controls.tmp_path / "releases" / build
    directory.mkdir(parents=True, exist_ok=True)
    contents = {
        "release_manifest.json": (
            "release_manifest",
            json.dumps({"release": RELEASE, "build": build}).encode(),
        ),
        "microcosm_uk_2024_25.h5": ("dataset", b"synthetic h5 bytes"),
    }
    if report is not None:
        contents["verification_report.json"] = ("verification_report", report)
    files = []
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
        build=build,
        release_role="national_default",
        make_current=make_current,
        files=files,
        request_id=request_id,
        **NO_EXPECTED_CURRENT_BUILD,
    ).message()
    controls.module.query(message)
    controls.module.delivery.run_cycle()
    receipt = release_receipt(controls, message)
    assert receipt["status"] == "published"
    return receipt


def publish_two_builds(controls):
    """Publish ``CURRENT_BUILD`` as the current build and ``LATER_BUILD`` beside it."""
    publish(controls, CURRENT_BUILD, make_current=True, request_id="publish-current")
    publish(controls, LATER_BUILD, make_current=False, request_id="publish-later")


def record_change(
    command, build, *, collector="own", request_id="change-request-1", **fields
):
    """Return the promotion or withdrawal message of ``build``.

    ``collector`` is the provenance to send: by default ``build``'s own, or
    ``None`` for none. ``fields`` are the change's other fields, such as a
    promotion's named report and reason.
    """
    earlier_form = NO_EXPECTED_CURRENT_BUILD if command == "promote_build" else {}
    message = RECORD_CHANGES[command](
        repository=PRIVATE_REPOSITORY,
        release=RELEASE,
        build=build,
        request_id=request_id,
        **earlier_form,
        **fields,
    ).message()
    if collector == "own":
        collector = provenance(build)
    if collector is not None:
        message["collector"] = collector.message()
    return message


def handover_id_of(message):
    return handover_identifier(RELEASE_CHANGE, message)


def hand_over(controls, message):
    """Hand the change over; its receipt names the identifier of all of it.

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


def record_at(controls, commit):
    return controls.hub.files(PRIVATE_REPOSITORY, revision=commit)["releases.json"]


def expected_promotion(
    change,
    previous_current,
    *,
    withdrawn_build=None,
    verification_report_sha256=None,
    forced_reason=None,
):
    """Return the ``provenance.promotion`` a change's submission carries."""
    return {
        "change": change,
        "previous_current": previous_current,
        "withdrawn_build": withdrawn_build,
        "verification_report_sha256": verification_report_sha256,
        "forced_reason": forced_reason,
    }


def releases_record_body(*, build, commit, record, promotion):
    """Return the ``POST /v1/submissions`` body naming ``build`` and ``commit``.

    ``promotion`` is the body's ``provenance.promotion``; ``None`` leaves it out.
    """
    provenance = {
        "run_id": build,
        "build_id": build,
        "country_code": "UK",
        "release": RELEASE,
        "huggingface": {
            "repo": PRIVATE_REPOSITORY,
            "commit": commit,
            "folder": f"releases/{RELEASE}/{build}",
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


def test_a_described_promotion_submits_the_releases_json_it_committed(
    submitting_module,
):
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    assert hand_over(controls, message)["status"] == "pending"

    cycle(controls)

    promotion_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        promotion_commit,
        LATER_BUILD,
    )
    record = record_at(controls, promotion_commit)
    assert json.loads(record)["releases"][RELEASE]["current"] == LATER_BUILD
    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD,
            commit=promotion_commit,
            record=record,
            promotion=expected_promotion("promote", CURRENT_BUILD),
        )
    ]
    assert list(controls.collector.objects.values()) == [record]
    receipt = collector_receipt(controls, message)
    assert receipt["handover_id"] == handover_id_of(message)
    assert receipt["status"] == "awaiting_final_status"
    [submitted] = receipt["submissions"]
    assert submitted["kind"] == "releases-record"
    assert submitted["submission_id"] in controls.collector.submissions


def test_a_forced_promotion_naming_its_report_submits_the_releases_json(
    submitting_module,
):
    """The report and the reason go into the commit's description only."""
    controls = submitting_module
    report = b'{"kind": "verification_report"}'
    reason = "Approved by the release owner after review."
    publish(controls, CURRENT_BUILD, make_current=True, request_id="publish-current")
    publish(
        controls,
        LATER_BUILD,
        make_current=False,
        request_id="publish-later",
        report=report,
    )
    report_sha256 = hashlib.sha256(report).hexdigest()
    message = record_change(
        "promote_build",
        LATER_BUILD,
        verification_report_sha256=report_sha256,
        forced_reason=reason,
    )
    hand_over(controls, message)

    cycle(controls)

    promotion = controls.hub.commits(PRIVATE_REPOSITORY)[-1]
    assert release_receipt(controls, message)["current"] == LATER_BUILD
    assert promotion.description == (
        f"Verification report: releases/{RELEASE}/{LATER_BUILD}/"
        f"verification_report.json (SHA-256 {report_sha256})\n"
        f"Forced promotion: {reason}"
    )
    record = record_at(controls, promotion.oid)
    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD,
            commit=promotion.oid,
            record=record,
            promotion=expected_promotion(
                "promote",
                CURRENT_BUILD,
                verification_report_sha256=report_sha256,
                forced_reason=reason,
            ),
        )
    ]
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_a_described_withdrawal_submits_the_releases_json_naming_the_current_build(
    submitting_module,
):
    """A withdrawal leaves ``current`` as it was; the record names that build."""
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("withdraw_build", LATER_BUILD)
    hand_over(controls, message)

    cycle(controls)

    withdrawal_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        withdrawal_commit,
        CURRENT_BUILD,
    )
    record = record_at(controls, withdrawal_commit)
    builds = json.loads(record)["releases"][RELEASE]["builds"]
    assert builds[LATER_BUILD]["withdrawn"] is True
    assert controls.collector.created == [
        releases_record_body(
            build=CURRENT_BUILD,
            commit=withdrawal_commit,
            record=record,
            promotion=expected_promotion(
                "withdraw", CURRENT_BUILD, withdrawn_build=LATER_BUILD
            ),
        )
    ]
    assert list(controls.collector.objects.values()) == [record]
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_a_withdrawal_that_leaves_no_current_build_sends_nothing(submitting_module):
    controls = submitting_module
    publish(controls, LATER_BUILD, make_current=False, request_id="publish-later")
    message = record_change("withdraw_build", LATER_BUILD)
    hand_over(controls, message)

    cycle(controls)

    landed = release_receipt(controls, message)
    assert (landed["status"], landed["current"]) == ("published", None)
    receipt = collector_receipt(controls, message)
    assert receipt == {
        "handover_id": handover_id_of(message),
        "destination": "collector",
        "status": "skipped",
        "error_code": "NO_CURRENT_BUILD",
        "attempts": 1,
        "submissions": [],
    }
    assert controls.collector.created == []
    assert controls.collector.exchange_requests == []
    assert controls.module.queue.copied_files(handover_id_of(message)) == {}


def test_promoting_the_current_build_again_names_the_commit_that_wrote_releases_json(
    submitting_module,
):
    """Nothing is written; a later commit that left releases.json is not named."""
    controls = submitting_module
    published = publish(
        controls, CURRENT_BUILD, make_current=True, request_id="publish-current"
    )
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    head = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    message = record_change("promote_build", CURRENT_BUILD)
    hand_over(controls, message)

    cycle(controls)

    landed = release_receipt(controls, message)
    assert controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid == head
    # The commit is read at the head the writer read releases.json at.
    assert (
        "get_paths_info",
        {"repo_id": PRIVATE_REPOSITORY, "paths": ["releases.json"], "revision": head},
    ) in controls.hub.calls
    assert published["commit"] != head
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        published["commit"],
        CURRENT_BUILD,
    )
    record = record_at(controls, head)
    assert record == record_at(controls, published["commit"])
    # The build current before is read at the parent of the commit that made
    # the build current: the first commit, which has no releases.json.
    assert (
        "list_repo_commits",
        {
            "repo_id": PRIVATE_REPOSITORY,
            "repo_type": "dataset",
            "revision": published["commit"],
        },
    ) in controls.hub.calls
    assert controls.collector.created == [
        releases_record_body(
            build=CURRENT_BUILD,
            commit=published["commit"],
            record=record,
            promotion=expected_promotion("promote", None),
        )
    ]
    assert list(controls.collector.objects.values()) == [record]


def test_a_described_change_with_nothing_to_write_waits_for_the_record_commit(
    submitting_module, monkeypatch
):
    """Until the Hub reports the commit that wrote releases.json, it stays pending."""
    from microcosm_emitter.huggingface.service.hub import DatasetRepository

    controls = submitting_module
    published = publish(
        controls, CURRENT_BUILD, make_current=True, request_id="publish-current"
    )
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    message = record_change("promote_build", CURRENT_BUILD)
    hand_over(controls, message)
    summary = DatasetRepository.last_commit_summary

    def summary_without_its_commit(self, path_in_repo, *, revision=None):
        _, title, date = summary(self, path_in_repo, revision=revision)
        return None, title, date

    with monkeypatch.context() as patch:
        patch.setattr(
            DatasetRepository, "last_commit_summary", summary_without_its_commit
        )
        cycle(controls)
        waiting = release_receipt(controls, message)
        waiting_collector = collector_receipt(controls, message)
    controls.clock.advance(600)
    cycle(controls)

    assert (waiting["status"], waiting["error_code"], waiting["commit"]) == (
        "pending",
        "REPOSITORY_UNAVAILABLE",
        None,
    )
    assert waiting_collector["error_code"] == "WAITING_FOR_HUGGING_FACE"
    assert release_receipt(controls, message)["commit"] == published["commit"]
    [created] = controls.collector.created
    assert created["provenance"]["huggingface"]["commit"] == published["commit"]


def test_an_undescribed_promotion_with_nothing_to_write_reports_mains_head(
    submitting_module,
):
    """Only collector provenance needs the commit that wrote releases.json."""
    controls = submitting_module
    publish(controls, CURRENT_BUILD, make_current=True, request_id="publish-current")
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    head = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    message = record_change("promote_build", CURRENT_BUILD, collector=None)
    hand_over(controls, message)

    cycle(controls)

    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"]) == ("published", head)


def test_withdrawing_a_withdrawn_build_again_names_the_commit_that_withdrew_it(
    submitting_module,
):
    controls = submitting_module
    publish_two_builds(controls)
    first = record_change(
        "withdraw_build", LATER_BUILD, collector=None, request_id="withdraw-1"
    )
    hand_over(controls, first)
    cycle(controls)
    withdrawal_commit = release_receipt(controls, first)["commit"]
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    again = record_change("withdraw_build", LATER_BUILD, request_id="withdraw-2")
    hand_over(controls, again)

    cycle(controls)

    landed = release_receipt(controls, again)
    assert (landed["status"], landed["commit"], landed["current"]) == (
        "published",
        withdrawal_commit,
        CURRENT_BUILD,
    )
    assert controls.collector.created == [
        releases_record_body(
            build=CURRENT_BUILD,
            commit=withdrawal_commit,
            record=record_at(controls, withdrawal_commit),
            promotion=expected_promotion(
                "withdraw", CURRENT_BUILD, withdrawn_build=LATER_BUILD
            ),
        )
    ]


def test_a_promotion_whose_commit_landed_but_whose_result_was_lost_names_it(
    submitting_module,
):
    """The retry finds nothing to write and names the commit the first attempt made."""
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    controls.hub.fail_after_next_commit(FakeHubHTTPError(503))

    cycle(controls)
    lost = release_receipt(controls, message)
    promotion_commit = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    controls.hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})
    controls.clock.advance(600)
    cycle(controls)

    assert (lost["status"], lost["error_code"]) == ("pending", "UPLOAD_FAILED")
    landed = release_receipt(controls, message)
    assert (landed["status"], landed["commit"]) == ("published", promotion_commit)
    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD,
            commit=promotion_commit,
            record=record_at(controls, promotion_commit),
            promotion=expected_promotion("promote", CURRENT_BUILD),
        )
    ]


def test_a_failure_to_queue_a_promotions_collector_row_leaves_the_change_to_land(
    submitting_module, monkeypatch, capsys
):
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)

    def refuse(*arguments, **options):
        raise RuntimeError

    monkeypatch.setattr(
        controls.module.collector_delivery, "enqueue_for_handover", refuse
    )
    assert hand_over(controls, message)["status"] == "pending"
    cycle(controls)

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message) is None
    assert controls.module.queue.copied_files(handover_id_of(message)) == {}
    assert "could not be queued for the collector (RuntimeError)" in (
        capsys.readouterr().err
    )


def test_a_refused_promotion_is_not_submitted(submitting_module):
    controls = submitting_module
    publish(controls, CURRENT_BUILD, make_current=True, request_id="publish-current")
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)

    cycle(controls)
    controls.clock.advance(600)
    cycle(controls)

    assert release_receipt(controls, message)["status"] == "refused"
    receipt = collector_receipt(controls, message)
    assert (receipt["status"], receipt["error_code"], receipt["submissions"]) == (
        "skipped",
        "NOT_PUBLISHED_ON_HUGGING_FACE",
        [],
    )
    assert controls.collector.created == []


@pytest.mark.parametrize("command", sorted(RECORD_CHANGES))
def test_a_promotion_or_withdrawal_without_provenance_goes_only_to_hugging_face(
    submitting_module, command
):
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change(command, LATER_BUILD, collector=None)
    hand_over(controls, message)

    cycle(controls)

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message) is None
    assert controls.collector.created == []


@pytest.mark.parametrize("command", sorted(RECORD_CHANGES))
def test_promotions_and_withdrawals_are_not_submitted_by_default(
    default_module, command
):
    controls = default_module
    publish_two_builds(controls)
    message = record_change(command, LATER_BUILD)
    hand_over(controls, message)

    cycle(controls)

    assert release_receipt(controls, message)["status"] == "published"
    assert collector_receipt(controls, message) is None
    assert controls.collector.exchange_requests == []
    assert controls.module.queue.copied_files(handover_id_of(message)) == {}


@pytest.mark.parametrize("command", sorted(RECORD_CHANGES))
def test_a_change_whose_provenance_names_another_build_is_refused(
    submitting_module, command
):
    controls = submitting_module
    message = record_change(command, LATER_BUILD, collector=provenance(CURRENT_BUILD))

    receipt = controls.module.query(message)["receipt"]

    assert (receipt["status"], receipt["error_code"]) == ("refused", "INVALID_REQUEST")
    assert collector_receipt(controls, message) is None


def test_the_collector_waits_for_the_releases_json_commit(submitting_module):
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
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
    [created] = controls.collector.created
    assert created["kind"] == "releases-record"
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_the_kept_releases_json_is_removed_once_both_rows_have_settled(
    submitting_module,
):
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    controls.module.delivery.run_cycle()
    promotion_commit = release_receipt(controls, message)["commit"]
    queue = controls.module.queue
    kept = queue.copied_files(handover_id_of(message))
    controls.module.collector_delivery.run_cycle()
    (submission_id,) = controls.collector.submissions
    controls.collector.finish(submission_id, "succeeded")

    controls.clock.advance(FIRST_STATUS_CHECK_SECONDS)
    controls.module.collector_delivery.run_cycle()

    assert set(kept) == {"releases.json", "collector/previous_current.json"}
    assert kept["releases.json"] == record_at(controls, promotion_commit)
    assert json.loads(kept["collector/previous_current.json"]) == {
        "previous_current": CURRENT_BUILD
    }
    assert collector_receipt(controls, message)["status"] == "succeeded"
    assert queue.copied_files(handover_id_of(message)) == {}


def test_a_promotion_that_lands_before_its_hand_over_is_answered_is_still_submitted(
    submitting_module, monkeypatch
):
    """The release worker may finish the change before the query returns."""
    controls = submitting_module
    publish_two_builds(controls)
    queue = controls.module.queue
    queue_job = queue.enqueue_job

    def queue_then_land(**fields):
        receipt = queue_job(**fields)
        if fields["kind"] == RELEASE_CHANGE:
            controls.module.delivery.run_cycle()
        return receipt

    monkeypatch.setattr(queue, "enqueue_job", queue_then_land)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    monkeypatch.undo()

    controls.module.collector_delivery.run_cycle()

    promotion_commit = release_receipt(controls, message)["commit"]
    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD,
            commit=promotion_commit,
            record=record_at(controls, promotion_commit),
            promotion=expected_promotion("promote", CURRENT_BUILD),
        )
    ]


def test_a_change_that_lands_after_its_collector_row_is_claimed_is_submitted(
    submitting_module, monkeypatch
):
    """The release worker may land the change while the collector attempt runs."""
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    queue = controls.module.queue
    claim_job = queue.claim_job

    def claim_then_land(target, **options):
        job = claim_job(target, **options)
        if job is not None and options.get("destination") == "collector":
            controls.module.delivery.run_cycle()
        return job

    monkeypatch.setattr(queue, "claim_job", claim_then_land)
    controls.module.collector_delivery.run_cycle()
    monkeypatch.undo()

    landed = release_receipt(controls, message)
    assert landed["status"] == "published"
    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD,
            commit=landed["commit"],
            record=record_at(controls, landed["commit"]),
            promotion=expected_promotion("promote", CURRENT_BUILD),
        )
    ]
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_a_collector_row_waits_until_its_hugging_face_row_is_queued(
    submitting_module,
):
    """It is queued first, so it waits, at most until the change would expire."""
    controls = submitting_module
    message = record_change("promote_build", LATER_BUILD)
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


def test_a_change_that_landed_without_keeping_its_releases_json_is_skipped(
    submitting_module,
):
    """An emitter release that does not keep it may land the change."""
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    queue = controls.module.queue
    job = queue.claim_job(PRIVATE_REPOSITORY, now=controls.clock(), lease_seconds=120)
    assert job is not None
    head = controls.hub.commits(PRIVATE_REPOSITORY)[-1].oid
    queue.finish_job(
        job,
        receipt={
            **release_receipt(controls, message),
            "status": "published",
            "commit": head,
            "current": LATER_BUILD,
            "attempts": 1,
        },
        retry=False,
        now=controls.clock(),
    )

    controls.module.collector_delivery.run_cycle()

    receipt = collector_receipt(controls, message)
    assert (receipt["status"], receipt["error_code"], receipt["submissions"]) == (
        "skipped",
        "RELEASES_RECORD_MISSING",
        [],
    )
    assert controls.collector.created == []


def test_a_change_landed_by_an_earlier_release_is_submitted_without_promotion_details(
    submitting_module,
):
    """An earlier release keeps the releases.json it wrote, but no previous build."""
    controls = submitting_module
    publish_two_builds(controls)
    message = record_change("promote_build", LATER_BUILD)
    hand_over(controls, message)
    queue = controls.module.queue
    job = queue.claim_job(PRIVATE_REPOSITORY, now=controls.clock(), lease_seconds=120)
    assert job is not None
    record = make_current(
        ReleasesRecord.parse(controls.hub.files(PRIVATE_REPOSITORY)["releases.json"]),
        release=RELEASE,
        build=LATER_BUILD,
    ).serialize()
    promotion_commit = controls.hub.write_directly(
        PRIVATE_REPOSITORY, {"releases.json": record}
    )
    queue.finish_job(
        job,
        receipt={
            **release_receipt(controls, message),
            "status": "published",
            "commit": promotion_commit,
            "current": LATER_BUILD,
            "attempts": 1,
        },
        retry=False,
        now=controls.clock(),
        committed=True,
        files={"releases.json": record},
    )

    controls.module.collector_delivery.run_cycle()

    assert controls.collector.created == [
        releases_record_body(
            build=LATER_BUILD, commit=promotion_commit, record=record, promotion=None
        )
    ]
    assert collector_receipt(controls, message)["status"] == "awaiting_final_status"


def test_refused_collector_settings_give_a_described_promotion_a_skipped_receipt(
    module_factory, refused_collector_settings
):
    controls = module_factory.start(
        collector_submissions=True, **refused_collector_settings
    )
    try:
        publish_two_builds(controls)
        message = record_change("promote_build", LATER_BUILD)
        hand_over(controls, message)
        cycle(controls)
        plain = record_change(
            "withdraw_build", LATER_BUILD, collector=None, request_id="change-2"
        )

        assert release_receipt(controls, message)["status"] == "published"
        assert collector_receipt(controls, message) == {
            "handover_id": handover_id_of(message),
            "destination": "collector",
            "status": "skipped",
            "error_code": "COLLECTOR_SETTINGS_REFUSED",
            "attempts": 0,
            "submissions": [],
        }
        hand_over(controls, plain)
        assert collector_receipt(controls, plain) is None
    finally:
        controls.module.close(0)
    assert controls.collector.exchange_requests == []


def test_unusable_given_token_variables_give_a_described_withdrawal_a_skipped_receipt(
    module_factory, collector, monkeypatch
):
    # A token the runner obtained from another collector than this module's.
    for name, value in given_token_variables("https://collector.example.test").items():
        monkeypatch.setenv(name, value)
    controls = module_factory.start(
        collector_submissions=True, development_collector_url=collector.origin
    )
    try:
        message = record_change("withdraw_build", LATER_BUILD)
        hand_over(controls, message)

        receipt = collector_receipt(controls, message)
    finally:
        controls.module.close(0)
    assert (receipt["status"], receipt["error_code"]) == (
        "skipped",
        "COLLECTOR_SETTINGS_REFUSED",
    )
