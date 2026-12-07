import numpy as np
import pytest

from search.alignment_service import (
    AlignmentConfig,
    AlignmentService,
    build_alignment_segments,
    unmatched_query_ranges,
)
from search.models import FingerprintCandidate, UnmatchedRange


def _candidate(
    query_time: float,
    offset: float,
    *,
    video_id: int = 1,
    similarity: float = 0.9,
    rank: int = 0,
    fingerprint_id: int | None = None,
) -> FingerprintCandidate:
    query_index = round(query_time / 0.5)
    return FingerprintCandidate(
        query_index=query_index,
        query_time=query_time,
        fingerprint_id=(
            fingerprint_id
            if fingerprint_id is not None
            else video_id * 100_000 + round((query_time + offset) * 2)
        ),
        video_id=video_id,
        vod_time=query_time + offset,
        similarity=similarity,
        rank=rank,
    )


def _track(
    query_start: float,
    count: int,
    offset: float,
    *,
    video_id: int = 1,
    similarity: float = 0.9,
    rank: int = 0,
) -> list[FingerprintCandidate]:
    return [
        _candidate(
            query_start + index * 0.5,
            offset,
            video_id=video_id,
            similarity=similarity,
            rank=rank,
        )
        for index in range(count)
    ]


def test_fingerprint_candidate_computes_offset() -> None:
    candidate = _candidate(7.5, 100.25)

    assert candidate.offset == pytest.approx(100.25)


def test_cut_alignment_keeps_track_rejects_isolated_candidate_and_returns_unmatched() -> None:
    service = AlignmentService(config=AlignmentConfig())
    candidates = _track(0.0, 20, 100.0)
    candidates.append(_candidate(4.5, 500.0, video_id=2, similarity=0.99))

    result = service.align_candidates(candidates, query_duration_seconds=12.0)

    assert result.found
    assert result.video_id == 1
    assert result.timestamp_seconds == 100
    assert len(result.segments) == 1
    segment = result.segments[0]
    assert (segment.query_start, segment.query_end) == (0.0, 10.0)
    assert (segment.vod_start, segment.vod_end) == (100.0, 110.0)
    assert segment.supporting_fingerprints == 20
    assert result.unmatched_ranges == [UnmatchedRange(10.0, 12.0)]


def test_tracks_are_scoped_by_video_before_minimum_support() -> None:
    config = AlignmentConfig(min_support=6, min_segment_duration_seconds=3.0)
    candidates = _track(0.0, 3, 100.0, video_id=1)
    candidates += _track(1.5, 3, 100.0, video_id=2)

    result = AlignmentService(config=config).align_candidates(
        candidates,
        query_duration_seconds=3.0,
    )

    assert not result.found
    assert result.segments == []
    assert result.unmatched_ranges == [UnmatchedRange(0.0, 3.0)]


def test_recovers_short_consecutive_audio_after_a_cut() -> None:
    candidates = _track(2.0, 5, 12307.0, similarity=0.72)
    candidates += _track(4.5, 3, 12309.5, similarity=0.8)
    candidates += _track(8.0, 5, 140.0, video_id=2, similarity=0.54)

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))
    result = service.align_candidates(candidates, query_duration_seconds=12.0)

    assert result.found
    assert result.timestamp_seconds == 12309
    assert [(part.query_start, part.query_end) for part in result.segments] == [(2.0, 4.5)]
    assert result.unmatched_ranges == [UnmatchedRange(0.0, 2.0), UnmatchedRange(4.5, 12.0)]


def test_short_recovery_rejects_similar_alternate_source() -> None:
    candidates = _track(0.0, 5, 100.0, similarity=0.76)
    candidates += _track(0.0, 5, 120.0, similarity=0.74, rank=1)
    candidates += _track(3.0, 3, 104.0, similarity=0.8)

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))
    result = service.align_candidates(candidates, query_duration_seconds=12.0)

    assert not result.found


def test_short_recovery_requires_contiguous_evidence() -> None:
    candidates = [_candidate(t, 100.0) for t in (0.0, 0.5, 1.5, 2.0, 2.5)]

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))
    result = service.align_candidates(candidates, query_duration_seconds=12.0)

    assert not result.found


def test_short_recovery_rejects_one_very_strong_excerpt() -> None:
    candidates = _track(0.0, 6, 4155.0, similarity=0.93)

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))

    assert not service.align_candidates(candidates, query_duration_seconds=20.5).found


def test_short_recovery_rejects_unrelated_excerpts_from_the_same_vod() -> None:
    candidates = _track(18.5, 3, 11172.5, similarity=0.71)
    candidates += _track(23.0, 6, 4132.0, similarity=0.93)

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))

    assert not service.align_candidates(candidates, query_duration_seconds=44.0).found


def test_short_recovery_counts_competing_coverage_across_cuts() -> None:
    candidates = _track(1.0, 5, 100.0, similarity=0.76)
    candidates += _track(0.0, 5, 120.0, similarity=0.74, rank=1)
    candidates += _track(2.5, 5, 210.0, similarity=0.74, rank=1)
    candidates += _track(5.5, 3, 104.0, similarity=0.8)

    service = AlignmentService(AlignmentConfig(recover_short_matches=True))

    assert not service.align_candidates(candidates, query_duration_seconds=12.0).found


def test_short_recovery_is_opt_in_for_alignment_callers() -> None:
    candidates = _track(0.0, 5, 100.0)
    candidates += _track(4.0, 3, 104.0)
    service = AlignmentService(AlignmentConfig(min_segment_duration_seconds=10.0))
    opted_in = AlignmentService(
        AlignmentConfig(min_segment_duration_seconds=10.0, recover_short_matches=True)
    )

    assert not service.align_candidates(candidates, query_duration_seconds=12.0).found
    assert opted_in.align_candidates(candidates, query_duration_seconds=12.0).found


def test_nearby_tracks_merge_within_one_video() -> None:
    config = AlignmentConfig(
        min_support=6,
        min_segment_duration_seconds=3.0,
        offset_tolerance_seconds=0.1,
        max_unmatched_gap_seconds=0.0,
    )
    candidates = _track(0.0, 6, 100.0, video_id=1)
    candidates += _track(3.5, 6, 102.0, video_id=1)

    segments = build_alignment_segments(candidates, config)

    assert len(segments) == 1
    assert segments[0].video_id == 1
    assert segments[0].query_start == 0.0
    assert segments[0].query_end == 6.5
    assert segments[0].offset_seconds == pytest.approx(101.0)
    assert segments[0].supporting_fingerprints == 12


def test_nearby_tracks_never_merge_across_videos() -> None:
    config = AlignmentConfig(
        min_support=6,
        min_segment_duration_seconds=3.0,
        offset_tolerance_seconds=0.1,
        max_unmatched_gap_seconds=0.0,
    )
    candidates = _track(0.0, 6, 100.0, video_id=1)
    candidates += _track(3.5, 6, 102.0, video_id=2)

    segments = build_alignment_segments(candidates, config)

    assert [(segment.video_id, segment.query_start) for segment in segments] == [
        (1, 0.0),
        (2, 3.5),
    ]


def test_support_duration_density_and_gap_thresholds_reject_weak_tracks() -> None:
    assert build_alignment_segments(
        _track(0.0, 5, 100.0),
        AlignmentConfig(min_support=6, min_segment_duration_seconds=1.0),
    ) == []

    assert build_alignment_segments(
        _track(0.0, 6, 100.0),
        AlignmentConfig(min_support=4, min_segment_duration_seconds=4.0),
    ) == []

    sparse = [
        _candidate(0.0, 100.0),
        _candidate(0.5, 100.0),
        _candidate(4.0, 100.0),
        _candidate(4.5, 100.0),
    ]
    assert build_alignment_segments(
        sparse,
        AlignmentConfig(
            min_support=4,
            min_segment_duration_seconds=1.0,
            min_density=0.5,
            max_unmatched_gap_seconds=10.0,
        ),
    ) == []

    gapped = [
        _candidate(0.0, 100.0),
        _candidate(0.5, 100.0),
        _candidate(2.0, 100.0),
        _candidate(2.5, 100.0),
    ]
    assert build_alignment_segments(
        gapped,
        AlignmentConfig(
            min_support=4,
            min_segment_duration_seconds=1.0,
            max_unmatched_gap_seconds=0.5,
        ),
    ) == []


def test_minimum_score_rejects_structurally_supported_weak_track() -> None:
    config = AlignmentConfig(min_score=0.10)
    weak_track = _track(0.0, 9, 100.0, similarity=0.05)

    assert build_alignment_segments(weak_track, config) == []

    result = AlignmentService(config=config).align_candidates(
        weak_track,
        query_duration_seconds=4.5,
    )

    assert not result.found
    assert "minimum score" in result.reason


def test_minimum_score_accepts_exact_boundary() -> None:
    config = AlignmentConfig(min_score=0.10)
    boundary_track = _track(0.0, 9, 100.0, similarity=0.10)

    segments = build_alignment_segments(boundary_track, config)

    assert len(segments) == 1
    assert segments[0].score == pytest.approx(0.10)


def test_minimum_score_filters_weak_segments_before_primary_selection() -> None:
    config = AlignmentConfig(min_score=0.10, max_unmatched_gap_seconds=0.0)
    strong_track = _track(0.0, 9, 100.0, video_id=1, similarity=0.8)
    weak_track = _track(5.0, 9, 200.0, video_id=2, similarity=0.05)

    result = AlignmentService(config=config).align_candidates(
        strong_track + weak_track,
        query_duration_seconds=9.5,
    )

    assert result.found
    assert result.video_id == 1
    assert len(result.segments) == 1
    assert result.segments[0].score == pytest.approx(0.8)
    assert result.unmatched_ranges == [UnmatchedRange(4.5, 9.5)]


def test_max_segments_keeps_highest_ranked_tracks_then_orders_by_query() -> None:
    config = AlignmentConfig(
        min_support=6,
        min_segment_duration_seconds=3.0,
        max_unmatched_gap_seconds=0.0,
        max_segments=2,
    )
    candidates = _track(0.0, 6, 100.0, video_id=1, similarity=0.8)
    candidates += _track(4.0, 6, 200.0, video_id=2, similarity=0.9)
    candidates += _track(8.0, 6, 300.0, video_id=3, similarity=0.7)

    segments = build_alignment_segments(candidates, config)

    assert [segment.video_id for segment in segments] == [1, 2]


def test_primary_uses_unbounded_ranking_score_not_bounded_confidence() -> None:
    config = AlignmentConfig(
        min_support=6,
        min_segment_duration_seconds=3.0,
        max_unmatched_gap_seconds=0.0,
    )
    # The shorter track has higher bounded confidence, but the longer rank-1
    # track has more total evidence and therefore the larger ranking score.
    candidates = _track(0.0, 8, 100.0, video_id=1, similarity=0.6, rank=0)
    candidates += _track(5.0, 12, 200.0, video_id=2, similarity=1.0, rank=1)

    result = AlignmentService(config=config).align_candidates(
        candidates,
        query_duration_seconds=12.0,
    )

    assert result.found
    assert result.video_id == 2
    assert result.score == pytest.approx(0.5)
    assert result.ranking_score == pytest.approx(6.0)
    assert all(0.0 <= segment.score <= 1.0 for segment in result.segments)
    assert max(segment.ranking_score for segment in result.segments) > 1.0


def test_unmatched_ranges_cover_internal_leading_and_trailing_gaps() -> None:
    config = AlignmentConfig(
        min_support=6,
        min_segment_duration_seconds=3.0,
        max_unmatched_gap_seconds=0.0,
    )
    candidates = _track(1.0, 6, 100.0, video_id=1)
    candidates += _track(6.0, 6, 200.0, video_id=2)
    segments = build_alignment_segments(candidates, config)

    assert unmatched_query_ranges(segments, 10.0) == [
        UnmatchedRange(0.0, 1.0),
        UnmatchedRange(4.0, 6.0),
        UnmatchedRange(9.0, 10.0),
    ]


def test_no_candidates_returns_fully_unmatched_duration() -> None:
    result = AlignmentService().align_candidates([], query_duration_seconds=7.25)

    assert not result.found
    assert result.segments == []
    assert result.unmatched_ranges == [UnmatchedRange(0.0, 7.25)]

    zero_duration = AlignmentService().align_candidates([], query_duration_seconds=0.0)
    assert zero_duration.unmatched_ranges == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("top_k", 0),
        ("fingerprint_hop_seconds", 0.0),
        ("offset_bin_seconds", 0.0),
        ("offset_tolerance_seconds", 0.0),
        ("max_unmatched_gap_seconds", -0.1),
        ("min_support", 0),
        ("min_segment_duration_seconds", 0.0),
        ("min_density", 0.0),
        ("min_density", 1.1),
        ("min_score", 0.0),
        ("min_score", 1.1),
        ("merge_query_gap_seconds", -0.1),
        ("merge_offset_tolerance_seconds", -0.1),
        ("max_segments", 0),
    ],
)
def test_alignment_config_rejects_invalid_thresholds(field: str, value: float) -> None:
    with pytest.raises(ValueError):
        AlignmentConfig(**{field: value})


@pytest.mark.parametrize("duration", [-1.0, float("nan"), float("inf")])
def test_align_candidates_rejects_invalid_duration(duration: float) -> None:
    with pytest.raises(ValueError):
        AlignmentService().align_candidates([], query_duration_seconds=duration)
