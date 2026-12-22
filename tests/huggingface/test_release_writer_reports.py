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
from fake_hugging_face import PRIVATE_REPOSITORY

from microcosm_emitter.huggingface.service.hub import DatasetRepository
from microcosm_emitter.huggingface.service.releases import apply_release_change
from microcosm_emitter_interface.publication import (
    PromoteBuild,
    PublishRelease,
    ReleaseFile,
)
from microcosm_emitter_interface.releases import ReleasesRecord

NATIONAL = "microcosm-uk-2024-25-national"
FIRST_BUILD = "uk-frs-calibration-attempt-20261014T214443Z-d12ff9b3"
SECOND_BUILD = "uk-frs-calibration-attempt-20261019T083323Z-6cba5d71"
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
    )


def promotion(build, **options):
    return PromoteBuild(
        repository=PRIVATE_REPOSITORY, release=NATIONAL, build=build, **options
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
    assert create_commit["commit_description"] is None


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
