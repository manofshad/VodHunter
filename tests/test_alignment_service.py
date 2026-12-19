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
            fingerprint_id if fingerprint_id is not None else video_id * 100_000 + round((query_time + offset) * 2)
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


def test_unsorted_hits_on_both_tolerance_edges_support_the_same_track() -> None:
    candidates = [_candidate(i * 0.5, offset) for i, offset in enumerate([99, 99, 99, 100, 100, 100, 101, 101, 101])]
    candidates.extend(_track(0, 5, 100, video_id=2))
    candidates.extend(_track(0, 5, 500))
    segments = build_alignment_segments(reversed(candidates), AlignmentConfig())
    assert [(s.video_id, s.offset_seconds, s.supporting_fingerprints) for s in segments] == [(1, 100, 9)]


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
    assert (
        build_alignment_segments(
            _track(0.0, 5, 100.0),
            AlignmentConfig(min_support=6, min_segment_duration_seconds=1.0),
        )
        == []
    )

    assert (
        build_alignment_segments(
            _track(0.0, 6, 100.0),
            AlignmentConfig(min_support=4, min_segment_duration_seconds=4.0),
        )
        == []
    )

    sparse = [
        _candidate(0.0, 100.0),
        _candidate(0.5, 100.0),
        _candidate(4.0, 100.0),
        _candidate(4.5, 100.0),
    ]
    assert (
        build_alignment_segments(
            sparse,
            AlignmentConfig(
                min_support=4,
                min_segment_duration_seconds=1.0,
                min_density=0.5,
                max_unmatched_gap_seconds=10.0,
            ),
        )
        == []
    )

    gapped = [
        _candidate(0.0, 100.0),
        _candidate(0.5, 100.0),
        _candidate(2.0, 100.0),
        _candidate(2.5, 100.0),
    ]
    assert (
        build_alignment_segments(
            gapped,
            AlignmentConfig(
                min_support=4,
                min_segment_duration_seconds=1.0,
                max_unmatched_gap_seconds=0.5,
            ),
        )
        == []
    )


def _jump_cut_edit(offset_steps: list[float], *, video_ids: list[int] | None = None):
    candidates = []
    offset = 100.0
    for index, step in enumerate(offset_steps):
        offset += step
        candidates += _track(
            index * 2.0,
            4,
            offset,
            video_id=(video_ids or [1] * len(offset_steps))[index],
        )
    return candidates


def test_jump_cut_excerpts_that_advance_through_one_vod_are_recovered() -> None:
    candidates = _jump_cut_edit([0.0, 5.0, 12.0])
    assert build_alignment_segments(candidates, AlignmentConfig()) == []

    result = AlignmentService().align_candidates(candidates, query_duration_seconds=6.0)

    assert result.found
    assert result.video_id == 1
    assert result.reason.startswith("Recovered 3 jump-cut excerpts")
    assert [(s.query_start, s.vod_start) for s in result.segments] == [
        (0.0, 100.0),
        (2.0, 107.0),
        (4.0, 121.0),
    ]
    assert result.unmatched_ranges == []


@pytest.mark.parametrize(
    ("steps", "video_ids"),
    [
        ([0.0, -20.0, -20.0], None),
        ([0.0, 200.0, 200.0], None),
        ([0.0, 5.0, 5.0], [1, 2, 3]),
        ([0.0], None),
    ],
)
def test_jump_cut_recovery_rejects_unrelated_short_excerpts(steps, video_ids) -> None:
    candidates = _jump_cut_edit(steps, video_ids=video_ids)

    result = AlignmentService().align_candidates(candidates, query_duration_seconds=6.0)

    assert not result.found


def test_stronger_excerpt_from_another_vod_does_not_erase_jump_cut_evidence() -> None:
    candidates = _jump_cut_edit([0.0, 5.0, 12.0])
    candidates += _track(0.0, 4, 9000.0, video_id=2, similarity=0.99)

    result = AlignmentService().align_candidates(candidates, query_duration_seconds=6.0)

    assert result.found
    assert result.video_id == 1
    assert len(result.segments) == 3


def test_heavy_isolated_excerpt_does_not_hide_a_qualifying_chain() -> None:
    chain = (
        _track(0.0, 4, 100.0, similarity=0.5)
        + _track(2.0, 3, 105.0, similarity=0.5)
        + _track(3.5, 3, 110.0, similarity=0.5)
    )
    isolated = _track(6.0, 6, 5000.0, similarity=0.99)

    result = AlignmentService().align_candidates(chain + isolated, query_duration_seconds=9.0)

    assert result.found
    assert [segment.vod_start for segment in result.segments] == [100.0, 107.0, 113.5]


def test_heavier_chain_with_too_few_fingerprints_does_not_hide_a_qualifying_chain() -> None:
    valid = (
        _track(0.0, 4, 100.0, similarity=0.5)
        + _track(2.0, 3, 108.0, similarity=0.5)
        + _track(6.5, 3, 108.5, similarity=0.5)
    )
    distractor = _track(3.5, 6, 21.5, similarity=0.99)

    result = AlignmentService().align_candidates(valid + distractor, query_duration_seconds=8.0)

    assert result.found
    assert [segment.vod_start for segment in result.segments] == [100.0, 110.0, 115.0]


def test_stronger_overlapping_excerpt_elsewhere_in_the_vod_does_not_hide_the_chain() -> None:
    valid = (
        _track(0.0, 4, 100.0, similarity=0.5, rank=1)
        + _track(2.0, 3, 108.0, similarity=0.5)
        + _track(6.5, 3, 108.5, similarity=0.5)
    )
    distractor = _track(0.0, 4, 5000.0, similarity=0.99)

    result = AlignmentService().align_candidates(valid + distractor, query_duration_seconds=8.0)

    assert result.found
    assert [segment.vod_start for segment in result.segments] == [100.0, 110.0, 115.0]


def test_jump_cut_recovery_can_be_disabled() -> None:
    result = AlignmentService(AlignmentConfig(jump_cut_recovery=False)).align_candidates(
        _jump_cut_edit([0.0, 5.0, 12.0]),
        query_duration_seconds=6.0,
    )

    assert not result.found


@pytest.mark.parametrize("vod_times", [(0, 0, 1, 1, 2, 2, 3, 3), (0, 0.5, 1, 1, 2, 2, 3, 3)])
def test_repeated_hits_on_too_few_vod_fingerprints_do_not_establish_a_match(vod_times) -> None:
    candidates = [_candidate(i * 0.5, 100 + vod_time - i * 0.5) for i, vod_time in enumerate(vod_times)]
    assert not AlignmentService().align_candidates(candidates, query_duration_seconds=4).found


def test_repeated_nearest_hits_do_not_hide_an_exact_second_choice_track() -> None:
    exact = _track(0, 8, 100, similarity=0.85, rank=1)
    repeats = [_candidate(i * 0.5, 100 - (i % 2) * 0.5) for i in range(8)]
    result = AlignmentService().align_candidates(exact + repeats, query_duration_seconds=4)
    assert result.found
    assert result.timestamp_seconds == 100


def test_jump_cut_chain_cannot_reuse_hits_to_reach_minimum_support() -> None:
    candidates = [
        _candidate(start + i * 0.5, offset - (i % 2) * 0.5) for start, offset in [(0, 100), (3, 110)] for i in range(5)
    ]
    assert not AlignmentService().align_candidates(candidates, query_duration_seconds=6).found


def test_six_distinct_vod_fingerprints_are_enough_even_with_repeated_hits() -> None:
    candidates = [
        _candidate(i * 0.5, 100 + vod_time - i * 0.5) for i, vod_time in enumerate((0, 0.5, 1, 1, 2, 2, 3, 3.5))
    ]
    assert AlignmentService().align_candidates(candidates, query_duration_seconds=4).found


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
