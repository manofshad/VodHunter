from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class VideoStatus(StrEnum):
    INDEXING = "indexing"
    SEARCHABLE = "searchable"
    UNAVAILABLE = "unavailable"
    DELETED = "deleted"
    REINDEX_REQUESTED = "reindex_requested"


@dataclass(frozen=True, slots=True)
class VideoRecord:
    id: int
    creator_id: int
    url: str
    title: str
    thumbnail_url: str | None
    status: VideoStatus | None
    processed: bool
    streamed_at: datetime | None
    creator_name: str | None = None
    creator_profile_image_url: str | None = None


@dataclass(frozen=True, slots=True)
class VodIngestStateRecord:
    vod_platform_id: str
    video_id: int
    streamer: str
    last_ingested_seconds: int
    last_seen_duration_seconds: int
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class SearchableStreamer:
    name: str
    profile_image_url: str | None
