from pathlib import Path

import pytest

from scripts.search_benchmark import Case, Corpus, classify, isolated_database, score_execution, summarize
from search.models import SearchExecutionMetadata, SearchExecutionResult, SearchResult, SearchSegment


def test_starter_corpus_has_consistent_labels():
    Corpus.parse_file(Path(__file__).parents[1] / "scripts/search_benchmark.json").validate_labels()


@pytest.mark.parametrize(
    ("expected", "actual", "timestamp", "outcome"),
    [
        ("11", 1, 15, "correct_match"),
        ("11", 1, 16, "wrong_time"),
        ("11", 1, None, "wrong_time"),
        ("11", 2, 10, "wrong_vod"),
        ("11", None, None, "miss"),
        (None, 1, 10, "false_positive"),
        (None, None, None, "correct_rejection"),
    ],
)
def test_primary_match_requires_the_right_video_and_time(expected, actual, timestamp, outcome):
    case = Case(name="example", group="clean", streamer="a", file="clip", vod=expected, start=10 if expected else None)
    result = SearchResult(found=actual is not None, video_id=actual, timestamp_seconds=timestamp)
    assert classify(case, result, {1: "11", 2: "22"}) == outcome


def test_cuts_need_distinct_segments_with_correct_query_and_vod_starts():
    case = Case(
        name="edit",
        group="cuts",
        streamer="a",
        file="clip",
        vod="11",
        segments=[(0, 6, 2, 8), (6, 12, 22, 28)],
        tolerance=1,
    )
    first = SearchSegment(0, 6, 1, 2, 8, 1, 1, 2, 1, 1, 10, 10)
    second = SearchSegment(6, 12, 1, 22, 28, 1, 1, 16, 1, 1, 10, 10)
    result = SearchResult(found=True, video_id=1, segments=[first])
    assert classify(case, result, {1: "11"}) == "wrong_segments"
    result.segments.append(first)
    assert classify(case, result, {1: "11"}) == "wrong_segments"
    result.segments[:] = [second, first]
    assert classify(case, result, {1: "11"}) == "correct_match"
    result.segments[1] = SearchSegment(0, 1, 1, 2, 3, 1, 1, 2, 1, 1, 10, 10)
    assert classify(case, result, {1: "11"}) == "wrong_segments"


@pytest.mark.parametrize("fingerprints", [0, 10])
def test_skipping_retrieval_cannot_earn_a_correct_rejection(fingerprints):
    case = Case(name="negative", group="outside", streamer="a", file="clip", vod=None)
    execution = SearchExecutionResult(
        SearchResult(found=False), SearchExecutionMetadata(query_fingerprint_count=fingerprints)
    )
    outcome = score_execution(case, execution, {})
    assert outcome == "invalid"
    summary = summarize([{"outcome": outcome, "ms": 100}])
    assert summary["negatives"] == summary["positives"] == 0
    assert summary["median_ms"] is None


def test_libpq_address_override_is_rejected(monkeypatch):
    monkeypatch.setenv("VODHUNTER_TEST_DATABASE_URL", "postgresql://localhost/vodhunter_test")
    monkeypatch.setenv("PGHOSTADDR", "192.0.2.1")
    with pytest.raises(ValueError, match="local"), isolated_database():
        pytest.fail("Unexpected connection")


def test_negative_cases_do_not_inflate_positive_accuracy():
    rows = [
        {"outcome": outcome, "ms": i}
        for i, outcome in enumerate(["correct_match", "wrong_time", "correct_rejection"], 1)
    ]
    report = summarize(rows)
    assert report["correct_match_rate"] == 0.5
    assert report["false_positive_rate"] == 0
    assert report["p95_ms"] == 3
    assert summarize(rows[:2])["false_positive_rate"] is None


def test_mislabeled_negative_is_rejected():
    corpus = Corpus.parse_obj(
        {
            "references": [{"streamer": "a", "file": "source", "vod": "11"}],
            "cases": [{"name": "bad", "group": "clean", "streamer": "a", "file": "clip", "vod": None, "start": 10}],
        }
    )
    with pytest.raises(ValueError, match="timing"):
        corpus.validate_labels()
