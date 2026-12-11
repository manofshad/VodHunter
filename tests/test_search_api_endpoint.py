from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from backend.apps.public import create_public_app
from search.models import (
    SearchDateRange,
    SearchExecutionMetadata,
    SearchFeedbackRecord,
    SearchJobRecord,
    SearchRequestOutcome,
    SearchResult,
)
from storage.records import SearchableStreamer

SEARCH_TOKEN = "A" * 43
AUTH_HEADERS = {"Authorization": f"Bearer {SEARCH_TOKEN}"}


class StubSearchManager:
    def __init__(self):
        self.url_calls = 0
        self.last_streamer: str | None = None
        self.last_date_range: SearchDateRange | None = None
        self.raise_url: Exception | None = None

    def search_clip_url(
        self,
        url: str,
        streamer: str,
        date_range: SearchDateRange | None = None,
        on_stage_change=None,
    ) -> SearchRequestOutcome:
        self.url_calls += 1
        self.last_streamer = streamer
        self.last_date_range = date_range
        if self.raise_url is not None:
            raise self.raise_url
        return SearchRequestOutcome(
            result=SearchResult(
                found=False,
                streamer=streamer,
                profile_image_url="https://cdn/profile.png",
                reason="url test",
                thumbnail_url=None,
                video_url_at_timestamp=None,
            ),
            execution_metadata=SearchExecutionMetadata(result_reason="url test", found_match=False),
            input_type="tiktok_url",
            download_source="tiktok",
            download_host="www.tiktok.com",
            date_range=date_range,
        )


class StubStore:
    def __init__(self, streamers: list[SearchableStreamer] | None = None):
        self.streamers = streamers or [
            SearchableStreamer(name="xqc", profile_image_url="https://cdn/xqc.png"),
            SearchableStreamer(name="jason", profile_image_url=None),
        ]

    def list_searchable_streamers(self) -> list[SearchableStreamer]:
        return list(self.streamers)

    def get_creator_id_by_name(self, name: str) -> int | None:
        normalized_name = (name or "").strip().lower()
        mapping = {"xqc": 1, "jason": 2}
        return mapping.get(normalized_name)


class StubSearchJobService:
    def __init__(self):
        self.created_jobs: list[dict[str, object]] = []
        self.jobs: dict[str, SearchJobRecord] = {}

    def create_public_search_job(
        self,
        *,
        tiktok_url: str,
        streamer: str,
        creator_id: int | None,
        date_range: SearchDateRange | None = None,
    ) -> str:
        self.created_jobs.append(
            {
                "tiktok_url": tiktok_url,
                "streamer": streamer,
                "creator_id": creator_id,
                "date_range": date_range,
            }
        )
        return SEARCH_TOKEN

    def get_public_search_job(self, search_token: str) -> SearchJobRecord | None:
        return self.jobs.get(search_token)

    def save_public_search_feedback(self, search_token, rating):
        job = self.jobs.get(search_token)
        if job is None or job.status != "completed" or not job.result or not job.result.found:
            return None
        job.feedback = SearchFeedbackRecord(rating, "2026-10-12T12:00:00Z")
        return job.feedback


def build_client(app_factory):
    app = app_factory(enable_lifespan=False)
    app.state.videos = StubStore()
    app.state.search_manager = StubSearchManager()
    app.state.search_job_service = StubSearchJobService()
    return app, TestClient(app)


def feedback_job(*, status="completed", found=True):
    return SearchJobRecord(
        id=101,
        status=status,
        stage=None,
        created_at="2026-10-12T11:00:00Z",
        started_at=None,
        finished_at=None,
        result=SearchResult(found=found),
        error_code=None,
        error_message=None,
    )


def test_feedback_save_and_authenticated_reload_returns_confirmed_rating():
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = feedback_job()
    with client:
        response = client.put("/api/search/clip/feedback", headers=AUTH_HEADERS, json={"rating": "up"})
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["referrer-policy"] == "no-referrer"
        assert response.json() == {"rating": "up", "updated_at": "2026-10-12T12:00:00Z"}
        changed = client.put("/api/search/clip/feedback", headers=AUTH_HEADERS, json={"rating": "down"})
        assert changed.json()["rating"] == "down"
        assert client.get("/api/search/clip", headers=AUTH_HEADERS).json()["feedback"] == changed.json()


@pytest.mark.parametrize("authorization", [None, "Basic token", "Bearer short", "Bearer " + "B" * 43])
def test_feedback_rejects_missing_malformed_or_unissued_bearer(authorization):
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = feedback_job()
    with client:
        response = client.put(
            "/api/search/clip/feedback",
            json={"rating": "up"},
            headers={"Authorization": authorization} if authorization else {},
        )
    assert response.status_code == 404
    assert response.json() == {"detail": {"code": "SEARCH_NOT_FOUND", "message": "Search job was not found"}}
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert app.state.search_job_service.jobs[SEARCH_TOKEN].feedback is None


@pytest.mark.parametrize("status,found", [("queued", False), ("running", True), ("failed", True), ("completed", False)])
def test_feedback_rejects_ineligible_jobs(status, found):
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = feedback_job(status=status, found=found)
    with client:
        response = client.put("/api/search/clip/feedback", headers=AUTH_HEADERS, json={"rating": "down"})
    assert response.status_code == 404
    assert app.state.search_job_service.jobs[SEARCH_TOKEN].feedback is None


@pytest.mark.parametrize("payload", [{}, {"rating": "neutral"}, {"rating": True}, {"rating": None}])
def test_feedback_validates_rating_body(payload):
    _, client = build_client(create_public_app)
    with client:
        assert client.put("/api/search/clip/feedback", headers=AUTH_HEADERS, json=payload).status_code == 422


def test_searchable_streamers_are_browser_cacheable() -> None:
    _, client = build_client(create_public_app)

    with client:
        response = client.get("/api/search/streamers")

    assert response.status_code == 200
    assert response.headers["cache-control"] == ("public, max-age=300, stale-while-revalidate=3600")
    assert response.json() == [
        {"name": "xqc", "profile_image_url": "https://cdn/xqc.png"},
        {"name": "jason", "profile_image_url": None},
    ]


@pytest.mark.parametrize(
    "url",
    [
        "https://www.tiktok.com/@u/video/1",
        "https://www.instagram.com/reel/Cx123/",
        "https://www.youtube.com/shorts/BaW_jenozKc",
    ],
)
def test_public_search_endpoint_accepts_supported_clip_url(url: str) -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={"tiktok_url": url, "streamer": "jason"},
        )

    assert response.status_code == 202
    assert response.headers["cache-control"] == "no-store"
    assert "search_id" not in response.json()
    assert response.json() == {"search_token": SEARCH_TOKEN, "status": "queued", "stage": "validating"}
    assert app.state.search_manager.url_calls == 0
    assert app.state.search_job_service.created_jobs == [
        {
            "tiktok_url": url,
            "streamer": "jason",
            "creator_id": 2,
            "date_range": None,
        }
    ]


def test_internal_metrics_endpoint_is_available_to_private_api_clients() -> None:
    _, client = build_client(create_public_app)

    with client:
        response = client.get("/internal/metrics")

    assert response.status_code == 200
    assert "vodhunter_searches_total" in response.text


def test_public_search_endpoint_accepts_tiktok_short_share_url() -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={"tiktok_url": "https://www.tiktok.com/t/ZP8ctwC2V/", "streamer": "jason"},
        )

    assert response.status_code == 202
    assert app.state.search_job_service.created_jobs[0]["tiktok_url"] == "https://www.tiktok.com/t/ZP8ctwC2V/"


@pytest.mark.parametrize(
    "url",
    [
        "https://www.tiktok.com/@jasontheween",
        "https://www.instagram.com/profile/",
        "https://www.youtube.com/watch?v=BaW_jenozKc",
        "https://www.youtube.com.evil.test/shorts/BaW_jenozKc",
    ],
)
def test_public_search_endpoint_rejects_non_clip_url_before_queueing(url: str) -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={"tiktok_url": url, "streamer": "jason"},
        )

    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_TIKTOK_URL"
    assert app.state.search_job_service.created_jobs == []


def test_public_search_endpoint_requires_tiktok_url() -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={"streamer": "xqc"},
        )

    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_SEARCH_INPUT"
    assert app.state.search_job_service.created_jobs == []


def test_public_search_endpoint_validates_streamer() -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={"tiktok_url": "https://www.tiktok.com/@u/video/1", "streamer": "ronaldo"},
        )

    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_STREAMER"
    assert app.state.search_job_service.created_jobs == []


def test_public_search_endpoint_accepts_date_range() -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={
                "tiktok_url": "https://www.tiktok.com/@u/video/1",
                "streamer": "jason",
                "streamed_from": "2026-04-01",
                "streamed_to": "2026-04-07",
            },
        )

    assert response.status_code == 202
    date_range = app.state.search_job_service.created_jobs[0]["date_range"]
    assert date_range == SearchDateRange(
        streamed_from=datetime(2026, 4, 1, tzinfo=UTC),
        streamed_to=datetime(2026, 4, 8, tzinfo=UTC),
    )


def test_public_search_endpoint_rejects_invalid_date_range() -> None:
    app, client = build_client(create_public_app)

    with client:
        response = client.post(
            "/api/search/clip",
            data={
                "tiktok_url": "https://www.tiktok.com/@u/video/1",
                "streamer": "jason",
                "streamed_from": "2026-04-08",
                "streamed_to": "2026-04-07",
            },
        )

    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_DATE_RANGE"
    assert app.state.search_job_service.created_jobs == []


def test_public_search_job_endpoint_returns_job_status() -> None:
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = SearchJobRecord(
        id=101,
        status="completed",
        stage=None,
        created_at="2026-04-15T00:00:00Z",
        started_at="2026-04-15T00:00:01Z",
        finished_at="2026-04-15T00:00:02Z",
        result=SearchResult(found=False, streamer="jason", reason="url test"),
        error_code=None,
        error_message=None,
        tiktok_url="https://www.tiktok.com/@u/video/1",
        streamer="jason",
    )

    with client:
        response = client.get("/api/search/clip", headers=AUTH_HEADERS)

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert "search_id" not in response.json()
    assert response.json()["search_token"] == SEARCH_TOKEN
    assert response.json()["status"] == "completed"
    assert response.json()["tiktok_url"] == "https://www.tiktok.com/@u/video/1"
    assert response.json()["streamer"] == "jason"
    assert response.json()["result"]["reason"] == "url test"


def test_public_search_job_endpoint_returns_queued_job_context() -> None:
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = SearchJobRecord(
        id=101,
        status="queued",
        stage="validating",
        created_at="2026-04-15T00:00:00Z",
        started_at=None,
        finished_at=None,
        result=None,
        error_code=None,
        error_message=None,
        tiktok_url="https://www.tiktok.com/t/ZP8ctwC2V/",
        streamer="xqc",
    )

    with client:
        response = client.get("/api/search/clip", headers=AUTH_HEADERS)

    assert response.status_code == 200
    assert response.json() == {
        "search_token": SEARCH_TOKEN,
        "status": "queued",
        "stage": "validating",
        "tiktok_url": "https://www.tiktok.com/t/ZP8ctwC2V/",
        "input_type": "tiktok_url",
        "clip_filename": None,
        "streamer": "xqc",
        "created_at": "2026-04-15T00:00:00Z",
        "started_at": None,
        "finished_at": None,
        "result": None,
        "error": None,
        "feedback": None,
    }


def test_public_search_job_endpoint_returns_failed_job() -> None:
    app, client = build_client(create_public_app)
    app.state.search_job_service.jobs[SEARCH_TOKEN] = SearchJobRecord(
        id=101,
        status="failed",
        stage=None,
        created_at="2026-04-15T00:00:00Z",
        started_at="2026-04-15T00:00:01Z",
        finished_at="2026-04-15T00:00:02Z",
        result=None,
        error_code="DOWNLOAD_ERROR",
        error_message="TikTok could not be downloaded",
        tiktok_url="https://www.tiktok.com/@u/video/1",
        streamer="jason",
    )

    with client:
        response = client.get("/api/search/clip", headers=AUTH_HEADERS)

    assert response.status_code == 200
    assert response.json()["status"] == "failed"
    assert response.json()["result"] is None
    assert response.json()["error"] == {
        "code": "DOWNLOAD_ERROR",
        "message": "TikTok could not be downloaded",
    }


def test_public_search_job_endpoint_returns_restored_multi_segment_payload() -> None:
    app, client = build_client(create_public_app)
    restored_result = SearchResult.from_dict(
        {
            "found": True,
            "streamer": "jason",
            "video_id": 7,
            "video_url": "https://www.twitch.tv/videos/7",
            "video_url_at_timestamp": "https://www.twitch.tv/videos/7?t=1m40s",
            "timestamp_seconds": 100,
            "score": 0.91,
            "reason": "Accepted 2 supported segments",
            "segments": [
                {
                    "query_start": 0.0,
                    "query_end": 5.0,
                    "video_id": 7,
                    "vod_start": 100.0,
                    "vod_end": 105.0,
                    "score": 0.91,
                    "ranking_score": 8.0,
                    "offset_seconds": 100.0,
                    "mean_similarity": 0.94,
                    "density": 1.0,
                    "supporting_fingerprints": 10,
                    "top_rank_fingerprints": 8,
                    "video_url_at_timestamp": "https://www.twitch.tv/videos/7?t=1m40s",
                },
                {
                    "query_start": 8.0,
                    "query_end": 14.0,
                    "video_id": 8,
                    "vod_start": 500.0,
                    "vod_end": 506.0,
                    "score": 0.87,
                    "ranking_score": 9.0,
                    "offset_seconds": 492.0,
                    "mean_similarity": 0.90,
                    "density": 0.9,
                    "supporting_fingerprints": 11,
                    "top_rank_fingerprints": 7,
                    "video_url_at_timestamp": "https://www.twitch.tv/videos/8?t=8m20s",
                },
            ],
            "unmatched_ranges": [
                {"query_start": 5.0, "query_end": 8.0},
                {"query_start": 14.0, "query_end": 16.0},
            ],
            "query_duration_seconds": 16.0,
        }
    )
    app.state.search_job_service.jobs[SEARCH_TOKEN] = SearchJobRecord(
        id=101,
        status="completed",
        stage=None,
        created_at="2026-08-24T00:00:00Z",
        started_at="2026-08-24T00:00:01Z",
        finished_at="2026-08-24T00:00:02Z",
        result=restored_result,
        error_code=None,
        error_message=None,
    )

    with client:
        response = client.get("/api/search/clip", headers=AUTH_HEADERS)

    assert response.status_code == 200
    payload = response.json()["result"]
    assert payload["timestamp_seconds"] == 100
    assert payload["video_url_at_timestamp"] == "https://www.twitch.tv/videos/7?t=1m40s"
    assert [segment["video_id"] for segment in payload["segments"]] == [7, 8]
    assert payload["segments"][1] == {
        "query_start": 8.0,
        "query_end": 14.0,
        "video_id": 8,
        "vod_start": 500.0,
        "vod_end": 506.0,
        "video_url_at_timestamp": "https://www.twitch.tv/videos/8?t=8m20s",
        "score": 0.87,
    }
    assert payload["unmatched_ranges"] == [
        {"query_start": 5.0, "query_end": 8.0},
        {"query_start": 14.0, "query_end": 16.0},
    ]
    assert payload["query_duration_seconds"] == 16.0


def test_public_search_job_endpoint_returns_404_for_unknown_job() -> None:
    _app, client = build_client(create_public_app)

    with client:
        response = client.get("/api/search/clip", headers={"Authorization": f"Bearer {'B' * 43}"})

    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "SEARCH_NOT_FOUND"


@pytest.mark.parametrize(
    "authorization",
    [
        None,
        "",
        "Bearer 101",
        "Basic " + SEARCH_TOKEN,
        "Bearer " + "A" * 42,
        "Bearer " + "A" * 44,
    ],
)
def test_search_reads_require_an_exact_bearer_capability(authorization) -> None:
    app, client = build_client(create_public_app)

    # Invalid credentials must be rejected before a service lookup.
    def unexpected_lookup(token):
        raise AssertionError("Invalid credential reached search lookup")

    app.state.search_job_service.get_public_search_job = unexpected_lookup
    headers = {"Authorization": authorization} if authorization is not None else {}
    response = client.get("/api/search/clip", headers=headers)
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "SEARCH_NOT_FOUND"
    assert response.headers["cache-control"] == "no-store"


def test_numbered_search_route_is_removed_even_with_a_valid_token() -> None:
    _, client = build_client(create_public_app)
    for search_id in (1, 101, 161):
        response = client.get(f"/api/search/clip/{search_id}", headers=AUTH_HEADERS)
        assert response.status_code == 404


def test_query_string_tokens_do_not_grant_access() -> None:
    _, client = build_client(create_public_app)
    response = client.get("/api/search/clip", params={"search_token": SEARCH_TOKEN, "search_id": "101"})
    assert response.status_code == 404
