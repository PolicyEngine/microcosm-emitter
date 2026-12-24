"""A change names the current build its caller read, and the writer checks it.

Microcosm reads ``releases.json`` before it hands a promotion, or a
publication that makes its build current, over, and the emitter may commit
the change up to an hour later. Ordering by request time overtakes a change
only for a change requested after it, so a change requested earlier that
landed in between would be overwritten. Every request built with this
interface release therefore names ``expected_current_build``, and the writer
compares it with the record at the head it commits on.

These tests are kept apart from ``test_release_writer.py``, which is close to
the 1,500-line limit for a test file.
"""

import hashlib
import json
from datetime import UTC, datetime

import pytest
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError

from microcosm_emitter.huggingface.service.hub import DatasetRepository
from microcosm_emitter.huggingface.service.releases import apply_release_change
from microcosm_emitter.huggingface.service.requests import (
    release_change_from_message,
)
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
)
from microcosm_emitter_interface.releases import ReleasesRecord

NATIONAL = "microcosm-uk-2024-25-national"
FIRST_BUILD = "uk-frs-calibration-attempt-20261014T214443Z-d12ff9b3"
SECOND_BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
THIRD_BUILD = "uk-frs-calibration-attempt-20261020T101500Z-0a1b2c3d"
FOURTH_BUILD = "uk-frs-calibration-attempt-20261102T101500Z-91ab33c0"


def publish_request(tmp_path, build, *, expected_current_build, make_current=False):
    directory = tmp_path / build
    directory.mkdir(parents=True, exist_ok=True)
    contents = {
        "release_manifest.json": (
            "release_manifest",
            json.dumps({"release": NATIONAL, "build": build}).encode(),
        ),
        "microcosm_uk_2024_25.h5": ("dataset", b"rows"),
    }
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
    return PublishRelease(
        repository=PRIVATE_REPOSITORY,
        release=NATIONAL,
        build=build,
        release_role="national_default",
        make_current=make_current,
        files=tuple(files),
        expected_current_build=expected_current_build,
    )


def promotion(build, *, expected_current_build):
    return PromoteBuild(
        repository=PRIVATE_REPOSITORY,
        release=NATIONAL,
        build=build,
        expected_current_build=expected_current_build,
    )


def apply_requested_at(hub, request, requested_at):
    return apply_release_change(
        DatasetRepository(PRIVATE_REPOSITORY, hub),
        request,
        published_at="2026-10-20T00:00:00+00:00",
        requested_at=requested_at,
    )


def record_of(hub):
    return ReleasesRecord.parse(hub.files(PRIVATE_REPOSITORY)["releases.json"])


def current_of(hub):
    return record_of(hub).releases[NATIONAL].current


def written_time(seconds):
    return datetime.fromtimestamp(seconds, UTC).isoformat(timespec="microseconds")


def publish_three(hub, tmp_path):
    """Publish ``FIRST_BUILD`` as current, with two more builds beside it."""
    first = publish_request(
        tmp_path, FIRST_BUILD, make_current=True, expected_current_build=None
    )
    assert apply_requested_at(hub, first, 100.0).status == "published"
    for build in (SECOND_BUILD, THIRD_BUILD):
        listed = publish_request(tmp_path, build, expected_current_build=FIRST_BUILD)
        assert apply_requested_at(hub, listed, 100.0).status == "published"


def earlier_promotion_lands(hub):
    """Land a promotion requested at 200, which makes ``THIRD_BUILD`` current."""
    earlier = promotion(THIRD_BUILD, expected_current_build=FIRST_BUILD)
    assert apply_requested_at(hub, earlier, 200.0).status == "published"


def test_a_promotion_whose_expected_current_build_changed_is_refused(hub, tmp_path):
    """Requested at 300, it read ``FIRST_BUILD`` before the earlier one landed."""
    publish_three(hub, tmp_path)
    earlier_promotion_lands(hub)
    commits = len(hub.commits(PRIVATE_REPOSITORY))

    outcome = apply_requested_at(
        hub, promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD), 300.0
    )

    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "refused",
        "CURRENT_BUILD_CHANGED",
        False,
    )
    assert outcome.message == (
        f"The current build of {NATIONAL} is {THIRD_BUILD}, but the caller read "
        f"{FIRST_BUILD} as current before handing this change over; request it "
        "again, as a new request, if it is still wanted."
    )
    assert current_of(hub) == THIRD_BUILD
    assert len(hub.commits(PRIVATE_REPOSITORY)) == commits


def test_a_publication_whose_expected_current_build_changed_is_not_made_current(
    hub, tmp_path
):
    publish_three(hub, tmp_path)
    earlier_promotion_lands(hub)
    fourth = publish_request(
        tmp_path, FOURTH_BUILD, make_current=True, expected_current_build=FIRST_BUILD
    )

    outcome = apply_requested_at(hub, fourth, 300.0)

    assert (outcome.status, outcome.error_code, outcome.current) == (
        "published",
        None,
        THIRD_BUILD,
    )
    assert outcome.message == (
        f"Build {FOURTH_BUILD} of {NATIONAL} was published but not made current: "
        f"the current build of {NATIONAL} is {THIRD_BUILD}, but the caller read "
        f"{FIRST_BUILD} as current before handing this change over."
    )
    record = record_of(hub)
    assert FOURTH_BUILD in record.releases[NATIONAL].builds
    assert record.releases[NATIONAL].current == THIRD_BUILD
    # It did not set current, so it does not carry its request time forward.
    assert hub.commits(PRIVATE_REPOSITORY)[-1].message == (
        f"Publish build {FOURTH_BUILD} of {NATIONAL} "
        f"[newest requests: {NATIONAL}={written_time(200.0)}]"
    )


def test_the_expected_current_build_is_checked_again_after_a_stale_parent(
    hub, tmp_path
):
    """The earlier promotion lands while this one commits, on the same parent."""
    publish_three(hub, tmp_path)
    hub.run_before_next_commit(lambda: earlier_promotion_lands(hub))

    outcome = apply_requested_at(
        hub, promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD), 300.0
    )

    assert (outcome.status, outcome.error_code) == ("refused", "CURRENT_BUILD_CHANGED")
    assert current_of(hub) == THIRD_BUILD
    attempts = [
        arguments
        for method, arguments in hub.calls
        if method == "create_commit"
        and arguments["commit_message"].startswith(f"Make build {SECOND_BUILD}")
    ]
    # Refused once on its stale parent; then the new head names another build.
    assert len(attempts) == 1


@pytest.mark.parametrize("expected", [SECOND_BUILD, None], ids=["another", "none"])
def test_a_promotion_of_the_current_build_is_found_unchanged_whatever_it_expected(
    hub, tmp_path, expected
):
    publish_three(hub, tmp_path)
    commits = hub.commits(PRIVATE_REPOSITORY)

    outcome = apply_requested_at(
        hub, promotion(FIRST_BUILD, expected_current_build=expected), 300.0
    )

    assert (outcome.status, outcome.error_code, outcome.committed) == (
        "published",
        None,
        False,
    )
    assert (outcome.commit, outcome.current) == (commits[-1].oid, FIRST_BUILD)
    assert hub.commits(PRIVATE_REPOSITORY) == commits


def test_a_change_without_an_expected_current_build_is_ordered_as_before(hub, tmp_path):
    """An earlier interface release's message has no ``expected_current_build``."""
    publish_three(hub, tmp_path)
    earlier_promotion_lands(hub)
    message = promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD).message()
    del message["expected_current_build"]

    change = release_change_from_message(message)
    outcome = apply_requested_at(hub, change, 300.0)

    # Its sender computed its hand-over ID from this message.
    assert change.message() == message
    assert change.names_expected_current_build is False
    assert (outcome.status, outcome.error_code) == ("published", None)
    assert current_of(hub) == SECOND_BUILD
    older = release_change_from_message(
        {**message, "build": THIRD_BUILD, "request_id": "an-older-request"}
    )
    refused = apply_requested_at(hub, older, 250.0)
    assert (refused.status, refused.error_code) == ("refused", "NEWER_CHANGE_LANDED")


def test_a_change_naming_an_expected_current_build_is_queued_as_release_change_v3(
    hugging_face_module,
):
    """Earlier emitter releases, which would drop the field, never claim it."""
    controls = hugging_face_module
    requests = [
        promotion(FIRST_BUILD, expected_current_build=None),
        publish_request(
            controls.tmp_path,
            SECOND_BUILD,
            make_current=True,
            expected_current_build=FIRST_BUILD,
        ),
    ]
    for request in requests:
        receipt = controls.module.query(request.message())["receipt"]
        assert receipt["status"] == "pending"

    def claim(kinds):
        job = controls.module.queue.claim_job(
            PRIVATE_REPOSITORY, now=controls.clock(), lease_seconds=120, kinds=kinds
        )
        return None if job is None else (job.kind, job.handover_id)

    assert claim(["release_change", "release_change_v2"]) is None
    claimed = {claim(["release_change_v3"]) for _ in requests}
    assert claimed == {
        ("release_change_v3", request.handover_id()) for request in requests
    }


def test_a_newer_change_that_also_landed_still_refuses_with_newer_change_landed(
    hub, tmp_path
):
    """Both rules overtake the promotion; the order by request time is named."""
    publish_three(hub, tmp_path)
    newer = promotion(THIRD_BUILD, expected_current_build=FIRST_BUILD)
    assert apply_requested_at(hub, newer, 300.0).status == "published"

    outcome = apply_requested_at(
        hub, promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD), 200.0
    )

    assert (outcome.status, outcome.error_code) == ("refused", "NEWER_CHANGE_LANDED")
    assert current_of(hub) == THIRD_BUILD


def hand_over(controls, request):
    return controls.module.query(request.message())["receipt"]


def receipt_of(controls, request):
    return controls.module.query(
        {
            "protocol_version": 1,
            "command": "handover_receipt",
            "handover_id": request.handover_id(),
        }
    )["receipt"]


def status_of(receipt):
    return receipt["status"], receipt["error_code"]


def land_here(controls, request):
    """Hand ``request`` over to this machine's emitter and deliver it."""
    hand_over(controls, request)
    controls.module.delivery.run_cycle()
    controls.clock.advance(1)
    return receipt_of(controls, request)


def publish_three_here(controls):
    """Publish ``FIRST_BUILD`` as current and two more builds, from this machine."""
    first = publish_request(
        controls.tmp_path, FIRST_BUILD, make_current=True, expected_current_build=None
    )
    assert status_of(land_here(controls, first)) == ("published", None)
    for build in (SECOND_BUILD, THIRD_BUILD):
        listed = publish_request(
            controls.tmp_path, build, expected_current_build=FIRST_BUILD
        )
        assert status_of(land_here(controls, listed)) == ("published", None)


def test_a_landed_release_change_v3_is_stored_as_release_change(hugging_face_module):
    """Earlier emitter releases order their changes by ``release_change`` rows."""
    controls = hugging_face_module
    publish_three_here(controls)

    landed = controls.module.queue.requests_with_status(
        PRIVATE_REPOSITORY, kind="release_change", status="published"
    )

    assert sorted(request["build"] for _, request in landed) == sorted(
        [FIRST_BUILD, SECOND_BUILD, THIRD_BUILD]
    )
    assert all("expected_current_build" in request for _, request in landed)


def test_a_publication_not_made_current_does_not_count_as_a_newer_change_here(
    hugging_face_module,
):
    """The machine's own order leaves out a publication the check kept from current.

    The publication's caller read ``releases.json`` before another machine's
    promotion landed. A promotion requested before the publication, by a
    caller that read the build now current, still lands after it.
    """
    controls = hugging_face_module
    publish_three_here(controls)
    other_machine = apply_release_change(
        DatasetRepository(PRIVATE_REPOSITORY, controls.hub),
        promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD),
        published_at="2026-10-20T00:00:00+00:00",
        requested_at=controls.clock(),
    )
    assert other_machine.status == "published"
    controls.clock.advance(1)
    controls.hub.fail_next("create_commit", FakeHubHTTPError(503))
    queued = promotion(THIRD_BUILD, expected_current_build=SECOND_BUILD)
    assert status_of(land_here(controls, queued)) == ("pending", "UPLOAD_FAILED")
    stale = publish_request(
        controls.tmp_path,
        FOURTH_BUILD,
        make_current=True,
        expected_current_build=FIRST_BUILD,
    )
    stale_receipt = land_here(controls, stale)
    assert status_of(stale_receipt) == ("published", None)
    assert stale_receipt["current"] == SECOND_BUILD

    controls.clock.advance(600)
    controls.module.delivery.run_cycle()

    assert status_of(receipt_of(controls, queued)) == ("published", None)
    assert current_of(controls.hub) == THIRD_BUILD


def test_a_publication_kept_from_current_is_not_listed_for_earlier_releases(
    hugging_face_module,
):
    """Earlier releases count every landed publication made current, unchecked.

    So a publication the check kept from current keeps its own job kind once
    it settles, which they never list.
    """
    controls = hugging_face_module
    publish_three_here(controls)
    other_machine = apply_release_change(
        DatasetRepository(PRIVATE_REPOSITORY, controls.hub),
        promotion(SECOND_BUILD, expected_current_build=FIRST_BUILD),
        published_at="2026-10-20T00:00:00+00:00",
        requested_at=controls.clock(),
    )
    assert other_machine.status == "published"
    stale = publish_request(
        controls.tmp_path,
        FOURTH_BUILD,
        make_current=True,
        expected_current_build=FIRST_BUILD,
    )
    assert land_here(controls, stale)["current"] == SECOND_BUILD

    def landed_builds(kind):
        return sorted(
            request["build"]
            for _, request in controls.module.queue.requests_with_status(
                PRIVATE_REPOSITORY, kind=kind, status="published"
            )
        )

    assert FOURTH_BUILD not in landed_builds("release_change")
    assert landed_builds("release_change_v3") == [FOURTH_BUILD]
