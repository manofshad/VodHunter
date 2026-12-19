import argparse
import hashlib
import json
import math
import os
import subprocess
import sys
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import uuid4

from pydantic import BaseModel, Extra, Field

from search.models import SearchExecutionResult, SearchResult


class StrictModel(BaseModel):
    class Config:
        extra = Extra.forbid
        allow_inf_nan = False


class Record(StrictModel):
    streamer: str = Field(min_length=1)
    file: str = Field(min_length=1)
    seek: float = Field(default=0, ge=0)
    duration: float | None = Field(default=None, gt=0)


class Reference(Record):
    vod: str = Field(regex=r"^[0-9]+$")
    offset: float = Field(default=0, ge=0)


class Case(Record):
    name: str = Field(min_length=1)
    group: str = Field(min_length=1)
    vod: str | None = Field(...)
    start: float | None = Field(default=None, ge=0)
    tolerance: float = Field(default=5, ge=0)
    segments: list[tuple[float, float, float, float]] = Field(default_factory=list)
    edit: Literal["original", "speed115", "speed130", "aac"] = "original"


class Corpus(StrictModel):
    references: list[Reference]
    cases: list[Case]

    def validate_labels(self) -> None:
        owners = {ref.vod: ref.streamer for ref in self.references}
        if (
            len(owners) != len(self.references)
            or not self.cases
            or len({c.name for c in self.cases}) != len(self.cases)
        ):
            raise ValueError("Use unique VODs and unique case names with at least one case")
        for case in self.cases:
            if case.streamer not in owners.values() or (case.vod is not None and owners.get(case.vod) != case.streamer):
                raise ValueError(f"Unknown streamer or VOD for {case.name}")
            if (case.vod is not None) != (case.start is not None or bool(case.segments)):
                raise ValueError(f"Expected timing only for positive cases: {case.name}")
            if any(not (0 <= q < qe and 0 <= v < ve) for q, qe, v, ve in case.segments):
                raise ValueError(f"Invalid segment range for {case.name}")


def score_execution(case: Case, execution: SearchExecutionResult, vods: dict[int, str]) -> str:
    if not execution.metadata.query_fingerprint_count or execution.metadata.candidate_count is None:
        return "invalid"
    return classify(case, execution.result, vods)


def classify(case: Case, result: SearchResult, vods: dict[int, str]) -> str:
    if case.vod is None:
        return "false_positive" if result.found else "correct_rejection"
    if not result.found:
        return "miss"
    if result.video_id is None or vods.get(result.video_id) != case.vod:
        return "wrong_vod"
    if case.start is not None and (
        result.timestamp_seconds is None or abs(result.timestamp_seconds - case.start) > case.tolerance
    ):
        return "wrong_time"
    if case.segments:
        actual = sorted(result.segments, key=lambda s: s.query_start)
        if len(actual) != len(case.segments):
            return "wrong_segments"
        for segment, (query, query_end, vod, vod_end) in zip(actual, case.segments, strict=True):
            if (
                vods.get(segment.video_id) != case.vod
                or abs(segment.query_start - query) > case.tolerance
                or abs(segment.vod_start - vod) > case.tolerance
                or abs(segment.query_end - query_end) > case.tolerance
                or abs(segment.vod_end - vod_end) > case.tolerance
            ):
                return "wrong_segments"
    return "correct_match"


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    counts = Counter(row["outcome"] for row in rows)
    negatives = counts["false_positive"] + counts["correct_rejection"]
    times = sorted(row["ms"] for row in rows if row["outcome"] != "invalid")
    positives = len(times) - negatives
    return {
        "outcomes": dict(counts),
        "cases": len(rows),
        "positives": positives,
        "negatives": negatives,
        "correct_match_rate": counts["correct_match"] / positives if positives else None,
        "false_positive_rate": counts["false_positive"] / negatives if negatives else None,
        "median_ms": median(times) if times else None,
        "p95_ms": times[math.ceil(0.95 * len(times)) - 1] if times else None,
    }


@contextmanager
def isolated_database():
    import psycopg
    from psycopg import sql

    url = os.environ["VODHUNTER_TEST_DATABASE_URL"]
    parts = urlsplit(url)
    if (
        os.getenv("PGHOSTADDR")
        or os.getenv("PGSERVICE")
        or parts.hostname not in {"localhost", "127.0.0.1", "::1"}
        or parts.query
        or parts.path != "/vodhunter_test"
    ):
        raise ValueError("Use a local vodhunter_test database")
    name = "benchmark_" + uuid4().hex
    target = parts._replace(path="/" + name).geturl()
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            subprocess.run(
                [sys.executable, "-m", "alembic", "upgrade", "head"],
                env={**os.environ, "DATABASE_URL": target},
                check=True,
            )
            yield target
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def prepare(case: Case | Reference, source: Path, temp: Path) -> Path:
    edit = case.edit if isinstance(case, Case) else "original"
    if edit == "original" and case.duration is None and not case.seek:
        return source
    target = temp / ("clip.m4a" if edit == "aac" else "clip.wav")
    args = ["ffmpeg", "-v", "error", "-nostdin", "-y", "-ss", str(case.seek), "-i", str(source), "-vn"]
    if case.duration is not None:
        args.extend(["-t", str(case.duration)])
    if edit == "aac":
        args.extend(["-c:a", "aac", "-b:a", "32k"])
    if edit.startswith("speed"):
        args.extend(["-af", "atempo=" + {"speed115": "1.15", "speed130": "1.30"}[edit]])
    subprocess.run([*args, "-ar", "8000", "-ac", "1", str(target)], check=True)
    return target


def run(corpus: Corpus, root: Path, url: str, temp: Path) -> list[dict[str, Any]]:
    from backend.bootstrap_shared import build_repositories, build_search_stack
    from search.search_service import SearchService

    store = build_repositories(url)
    stack: Any = build_search_stack(store, None, download_temp_dir=str(temp), preprocess_temp_dir=str(temp))
    service: SearchService = stack.search_service
    vods = {}
    for ref in corpus.references:
        creator = store.videos.create_or_get_creator(name=ref.streamer, url="https://twitch.tv/" + ref.streamer)
        store.embedding_partitions.ensure_creator_partition(creator)
        video = store.videos.create_video(
            creator_id=creator,
            url="https://www.twitch.tv/videos/" + ref.vod,
            title=ref.vod,
            processed=True,
            status="searchable",
            streamed_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        vectors, timestamps = stack.query_embedder.embed(str(prepare(ref, root / ref.file, temp)))
        if not len(timestamps):
            raise ValueError(f"No fingerprints for {ref.vod}")
        ids = store.fingerprints.store_fingerprints(video, timestamps + ref.offset)
        store.fingerprints.append_vectors(vectors, ids, creator)
        vods[video] = ref.vod
    rows = []
    for case in corpus.cases:
        clip = prepare(case, root / case.file, temp)
        stack.query_embedder.clear_cache()
        started = perf_counter()
        execution = service.search_file(str(clip), case.streamer)
        ms = round((perf_counter() - started) * 1000, 2)
        result = execution.result
        rows.append(
            {
                "name": case.name,
                "group": case.group,
                "outcome": score_execution(case, execution, vods),
                "fingerprints": execution.metadata.query_fingerprint_count,
                "candidates": execution.metadata.candidate_count,
                "ms": ms,
                "vod": vods.get(result.video_id) if result.video_id is not None else None,
                "start": result.timestamp_seconds,
                "segments": [
                    [vods.get(s.video_id), s.query_start, s.query_end, s.vod_start, s.vod_end] for s in result.segments
                ],
                "score": result.score,
                "embed_ms": execution.metadata.embed_duration_ms,
                "vector_ms": execution.metadata.vector_query_duration_ms,
            }
        )
    return rows


def main() -> None:
    from pipeline.nmfp_inference import model_artifact_identity

    parser = argparse.ArgumentParser(description="Run labeled audio searches in a fresh local database")
    parser.add_argument("manifest", type=Path)
    parser.add_argument("media", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Choose a new output file")
    corpus = Corpus.parse_raw(args.manifest.read_bytes())
    corpus.validate_labels()
    files = sorted({item.file for item in [*corpus.references, *corpus.cases]})
    hashes = {}
    for file in files:
        with (args.media / file).open("rb") as source:
            hashes[file] = hashlib.file_digest(source, "sha256").hexdigest()
    with TemporaryDirectory() as temp, isolated_database() as url:
        rows = run(corpus, args.media, url, Path(temp))
    report = {
        "model": model_artifact_identity(),
        "corpus": corpus.dict(),
        "sha256": hashes,
        "summary": summarize(rows),
        "groups": {
            group: summarize([r for r in rows if r["group"] == group])
            for group in sorted({c.group for c in corpus.cases})
        },
        "results": rows,
    }
    with args.output.open("x") as output:
        output.write(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["summary"], indent=2))
    if any(row["outcome"] == "invalid" for row in rows):
        raise SystemExit("Invalid searches excluded from metrics. See the report.")


if __name__ == "__main__":
    main()
