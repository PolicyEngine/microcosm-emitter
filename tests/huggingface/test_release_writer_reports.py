"""Verification reports and forced reasons in publications and promotions.

A build's folder may hold its verification report, ``verification_report.json``
with the role ``verification_report``. A promotion may name that report by its
SHA-256, give a forced reason, or both: the release writer checks only that the
named report is the file in the build's folder, and writes the report's path
and SHA-256 and the reason into the commit's description. Its title, which the
writer reads to order changes, stays as it was.
"""

import hashlib
import json

import pytest
from earlier_interface import NO_EXPECTED_CURRENT_BUILD
from fake_hugging_face import PRIVATE_REPOSITORY, FakeHubHTTPError

from microcosm_emitter.huggingface.service.hub import DatasetRepository
from microcosm_emitter.huggingface.service.releases import apply_release_change
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
    WithdrawBuild,
)
from microcosm_emitter_interface.releases import ReleasesRecord
from microcosm_emitter_interface.submissions import CollectorProvenance

NATIONAL = "microcosm-uk-2024-25-national"
FIRST_BUILD = "uk-frs-calibration-attempt-20261014T214443Z-d12ff9b3"
SECOND_BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
THIRD_BUILD = "uk-frs-calibration-attempt-20261102T101500Z-91ab33c0"
REPORT = b'{"kind": "verification_report", "verdict": "passed"}'
REPORT_SHA256 = hashlib.sha256(REPORT).hexdigest()
REASON = "Promotion checks overridden: the comparison build was withdrawn."


def report_path_of(build):
    return f"releases/{NATIONAL}/{build}/verification_report.json"


def publish_request(tmp_path, build, *, report=REPORT, **options):
    """Return the publication of ``build``, with ``report`` as its report if given."""
    directory = tmp_path / build
    directory.mkdir(parents=True, exist_ok=True)
    contents = {
        "release_manifest.json": (
            "release_manifest",
            json.dumps({"release": NATIONAL, "build": build}).encode(),
        ),
        "microcosm_uk_2024_25.h5": ("dataset", b"rows"),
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
    return PublishRelease(
        repository=PRIVATE_REPOSITORY,
        release=NATIONAL,
        build=build,
        release_role="national_default",
        files=tuple(files),
        **{"make_current": False, **options},
        **NO_EXPECTED_CURRENT_BUILD,
    )


def promotion(build, **options):
    return PromoteBuild(
        repository=PRIVATE_REPOSITORY,
        release=NATIONAL,
        build=build,
        **options,
        **NO_EXPECTED_CURRENT_BUILD,
    )


def withdrawal(build, **options):
    return WithdrawBuild(
        repository=PRIVATE_REPOSITORY, release=NATIONAL, build=build, **options
    )


def described(build):
    """Return collector provenance naming ``build``, as a described change sends."""
    return CollectorProvenance(
        country_code="UK", build_id=build, licensed_data=True, release=NATIONAL
    )


def apply(hub, request):
    return apply_release_change(
        DatasetRepository(PRIVATE_REPOSITORY, hub),
        request,
        published_at="2026-10-20T00:00:00+00:00",
    )


def publish_two_builds(hub, tmp_path, *, second_report=REPORT):
    """Publish ``FIRST_BUILD`` as current and ``SECOND_BUILD`` beside it."""
    first = publish_request(tmp_path, FIRST_BUILD, make_current=True)
    second = publish_request(tmp_path, SECOND_BUILD, report=second_report)
    assert apply(hub, first).status == "published"
    assert apply(hub, second).status == "published"


def current_of(hub):
    record = ReleasesRecord.parse(hub.files(PRIVATE_REPOSITORY)["releases.json"])
    return record.releases[NATIONAL].current


def test_a_publication_uploads_its_verification_report_into_its_build_folder(
    hub, tmp_path
):
    from microcosm_emitter_interface import report_path

    request = publish_request(
        tmp_path, FIRST_BUILD, make_current=True, forced_reason=REASON
    )

    outcome = apply(hub, request)

    assert outcome.status == "published"
    (commit,) = hub.commits(PRIVATE_REPOSITORY)
    path = report_path(NATIONAL, FIRST_BUILD)
    assert path == report_path_of(FIRST_BUILD)
    assert commit.added[path] == REPORT
    assert commit.description == (
        f"Verification report: {path} (SHA-256 {REPORT_SHA256})\n"
        f"Forced promotion: {REASON}"
    )
    assert commit.message.startswith(
        f"Publish build {FIRST_BUILD} of {NATIONAL} and make it current "
        "[newest requests: "
    )


def test_a_publication_without_a_report_or_reason_has_no_description(hub, tmp_path):
    request = publish_request(tmp_path, FIRST_BUILD, report=None)

    assert apply(hub, request).status == "published"

    (commit,) = hub.commits(PRIVATE_REPOSITORY)
    assert commit.description is None
    (create_commit,) = [
        arguments for method, arguments in hub.calls if method == "create_commit"
    ]
    assert "commit_description" not in create_commit


def test_a_promotion_records_its_report_in_the_commit_description(hub, tmp_path):
    publish_two_builds(hub, tmp_path)

    outcome = apply(
        hub, promotion(SECOND_BUILD, verification_report_sha256=REPORT_SHA256)
    )

    assert (outcome.status, outcome.current) == ("published", SECOND_BUILD)
    promotion_commit = hub.commits(PRIVATE_REPOSITORY)[-1]
    assert outcome.commit == promotion_commit.oid
    assert promotion_commit.description == (
        f"Verification report: {report_path_of(SECOND_BUILD)} (SHA-256 {REPORT_SHA256})"
    )
    assert promotion_commit.message.startswith(
        f"Make build {SECOND_BUILD} the current build of {NATIONAL} [newest requests: "
    )
    assert set(promotion_commit.added) == {"releases.json"}
    assert current_of(hub) == SECOND_BUILD


@pytest.mark.parametrize("names_report", [False, True])
def test_a_forced_promotion_records_its_reason(hub, tmp_path, names_report):
    """A reason may come alone, for a build without a report, or with one."""
    publish_two_builds(hub, tmp_path, second_report=REPORT if names_report else None)
    report = {"verification_report_sha256": REPORT_SHA256} if names_report else {}

    outcome = apply(hub, promotion(SECOND_BUILD, forced_reason=REASON, **report))

    assert (outcome.status, outcome.current) == ("published", SECOND_BUILD)
    reported = (
        [
            (
                f"Verification report: {report_path_of(SECOND_BUILD)} "
                f"(SHA-256 {REPORT_SHA256})"
            )
        ]
        if names_report
        else []
    )
    assert hub.commits(PRIVATE_REPOSITORY)[-1].description == "\n".join(
        [*reported, f"Forced promotion: {REASON}"]
    )


def test_a_promotion_naming_a_missing_report_is_refused(hub, tmp_path):
    publish_two_builds(hub, tmp_path, second_report=None)
    commits_before = hub.commits(PRIVATE_REPOSITORY)

    outcome = apply(
        hub, promotion(SECOND_BUILD, verification_report_sha256=REPORT_SHA256)
    )

    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "refused",
        "VERIFICATION_REPORT_MISSING",
        False,
    )
    assert report_path_of(SECOND_BUILD) in outcome.message
    assert hub.commits(PRIVATE_REPOSITORY) == commits_before
    assert current_of(hub) == FIRST_BUILD


def test_a_promotion_naming_a_changed_report_is_refused(hub, tmp_path):
    publish_two_builds(hub, tmp_path)
    commits_before = hub.commits(PRIVATE_REPOSITORY)
    other_digest = hashlib.sha256(b'{"kind": "verification_report"}').hexdigest()

    outcome = apply(
        hub, promotion(SECOND_BUILD, verification_report_sha256=other_digest)
    )

    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "refused",
        "VERIFICATION_REPORT_DIFFERS",
        False,
    )
    assert report_path_of(SECOND_BUILD) in outcome.message
    assert hub.commits(PRIVATE_REPOSITORY) == commits_before
    assert current_of(hub) == FIRST_BUILD


def test_a_hub_failure_reading_the_named_report_leaves_the_promotion_pending(
    hub, tmp_path, monkeypatch
):
    publish_two_builds(hub, tmp_path)
    download = DatasetRepository.download

    def fail_for_the_report(repository, path_in_repo, *, revision=None):
        if path_in_repo == report_path_of(SECOND_BUILD):
            raise ConnectionError
        return download(repository, path_in_repo, revision=revision)

    monkeypatch.setattr(DatasetRepository, "download", fail_for_the_report)
    outcome = apply(
        hub, promotion(SECOND_BUILD, verification_report_sha256=REPORT_SHA256)
    )

    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "pending",
        "REPOSITORY_UNAVAILABLE",
        True,
    )
    assert current_of(hub) == FIRST_BUILD


def commits_listed(hub):
    """Return the revision of each ``list_repo_commits`` call, in order."""
    return [
        arguments["revision"]
        for method, arguments in hub.calls
        if method == "list_repo_commits"
    ]


def test_a_committed_change_reports_the_current_build_before_it(hub, tmp_path):
    """It is the record the writer read at the new commit's parent: no Hub read."""
    first = apply(hub, publish_request(tmp_path, FIRST_BUILD, make_current=True))
    second = apply(hub, publish_request(tmp_path, SECOND_BUILD))
    promoted = apply(hub, promotion(SECOND_BUILD, collector=described(SECOND_BUILD)))
    withdrawn = apply(hub, withdrawal(FIRST_BUILD, collector=described(FIRST_BUILD)))

    outcomes = [first, second, promoted, withdrawn]
    assert [outcome.committed for outcome in outcomes] == [True, True, True, True]
    assert [outcome.previous_current for outcome in outcomes] == [
        None,
        FIRST_BUILD,
        FIRST_BUILD,
        SECOND_BUILD,
    ]
    assert commits_listed(hub) == []


def test_a_promotion_found_current_reads_current_at_its_record_commits_parent(
    hub, tmp_path
):
    publish_two_builds(hub, tmp_path)
    landed = apply(hub, promotion(SECOND_BUILD, collector=described(SECOND_BUILD)))
    hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})

    again = apply(hub, promotion(SECOND_BUILD, collector=described(SECOND_BUILD)))

    assert (again.status, again.committed, again.commit, again.current) == (
        "published",
        False,
        landed.commit,
        SECOND_BUILD,
    )
    assert again.previous_current == FIRST_BUILD
    assert commits_listed(hub) == [landed.commit]


def test_a_promotion_found_current_after_a_later_change_reads_before_its_own_commit(
    hub, tmp_path
):
    """A later change of releases.json is passed over to the commit that made it.

    The same holds for a withdrawal found already made: the build current
    before it is read at the parent of the commit that withdrew it.
    """
    publish_two_builds(hub, tmp_path)
    promoted = apply(hub, promotion(SECOND_BUILD))
    withdrawn = apply(hub, withdrawal(FIRST_BUILD))
    later = apply(hub, publish_request(tmp_path, THIRD_BUILD))
    assert [promoted.committed, withdrawn.committed, later.committed] == [True] * 3

    promotion_again = apply(
        hub, promotion(SECOND_BUILD, collector=described(SECOND_BUILD))
    )
    withdrawal_again = apply(
        hub, withdrawal(FIRST_BUILD, collector=described(FIRST_BUILD))
    )

    # The receipt still names the last commit to change releases.json.
    assert (promotion_again.commit, withdrawal_again.commit) == (
        later.commit,
        later.commit,
    )
    assert promotion_again.previous_current == FIRST_BUILD
    assert withdrawal_again.previous_current == SECOND_BUILD


def test_a_withdrawal_found_made_reads_before_the_commit_that_withdrew_it(
    hub, tmp_path
):
    """Each later commit still shows the build withdrawn, and is passed over.

    The current build changes after the withdrawal, so a walk that stopped
    at the newest commit would read a later current build.
    """
    fourth_build = "uk-frs-calibration-attempt-20261109T120000Z-2f4e6a80"
    publish_two_builds(hub, tmp_path)
    for build in (THIRD_BUILD, fourth_build):
        assert apply(hub, publish_request(tmp_path, build)).committed
    withdrawn = apply(hub, withdrawal(SECOND_BUILD))
    first_promotion = apply(hub, promotion(THIRD_BUILD))
    second_promotion = apply(hub, promotion(fourth_build))
    assert [
        withdrawn.committed,
        first_promotion.committed,
        second_promotion.committed,
    ] == [True] * 3

    again = apply(hub, withdrawal(SECOND_BUILD, collector=described(SECOND_BUILD)))

    assert (again.status, again.commit, again.current) == (
        "published",
        second_promotion.commit,
        fourth_build,
    )
    assert again.previous_current == FIRST_BUILD
    assert commits_listed(hub) == [
        second_promotion.commit,
        first_promotion.commit,
        withdrawn.commit,
    ]


def test_a_retried_publication_reads_current_at_its_folder_commits_parent(
    hub, tmp_path
):
    """Its commit landed but its result was lost; the parent had a current build."""
    assert apply(
        hub, publish_request(tmp_path, FIRST_BUILD, make_current=True)
    ).committed
    publication = publish_request(
        tmp_path, SECOND_BUILD, make_current=True, collector=described(SECOND_BUILD)
    )
    hub.fail_after_next_commit(FakeHubHTTPError(503))
    lost = apply(hub, publication)
    folder_commit = hub.commits(PRIVATE_REPOSITORY)[-1].oid
    hub.write_directly(PRIVATE_REPOSITORY, {"notes/later.json": b"{}"})

    retried = apply(hub, publication)

    assert (lost.status, lost.error_code) == ("pending", "UPLOAD_FAILED")
    assert (retried.status, retried.committed, retried.commit) == (
        "published",
        False,
        folder_commit,
    )
    assert retried.previous_current == FIRST_BUILD
    assert commits_listed(hub) == [folder_commit]


@pytest.mark.parametrize("change", ["promotion", "publication"])
def test_a_hub_failure_reading_the_parent_leaves_the_change_pending(
    hub, tmp_path, change
):
    """A promotion found current, or a retried publication, is tried again later."""
    if change == "promotion":
        publish_two_builds(hub, tmp_path)
        request = promotion(SECOND_BUILD, collector=described(SECOND_BUILD))
        assert apply(hub, request).committed
    else:
        assert apply(
            hub, publish_request(tmp_path, FIRST_BUILD, make_current=True)
        ).committed
        request = publish_request(
            tmp_path, SECOND_BUILD, make_current=True, collector=described(SECOND_BUILD)
        )
        hub.fail_after_next_commit(FakeHubHTTPError(503))
        assert apply(hub, request).status == "pending"
    hub.fail_next("list_repo_commits", FakeHubHTTPError(503))

    outcome = apply(hub, request)

    assert (outcome.status, outcome.error_code, outcome.retry) == (
        "pending",
        "REPOSITORY_UNAVAILABLE",
        True,
    )
    assert apply(hub, request).previous_current == FIRST_BUILD
