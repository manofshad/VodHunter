import time
from concurrent.futures import ThreadPoolExecutor
from threading import Lock

import numpy as np

from pipeline.nmfp_inference import (
    NMFP_EMBEDDING_DIM,
    NMFP_MODEL_VERSION,
    NMFP_PREPROCESSING_VERSION,
    NMFPExtractionMetrics,
    NMFPExtractionResult,
)
from search.local_query_embedder import LocalQueryEmbedder


class RecordingEmbedder:
    model_version = NMFP_MODEL_VERSION
    preprocessing_version = NMFP_PREPROCESSING_VERSION
    embedding_dim = NMFP_EMBEDDING_DIM
    is_loaded = True

    def __init__(self):
        self._lock = Lock()
        self.active = 0
        self.max_active = 0
        self.order: list[str] = []

    def extract_bytes(self, audio: bytes) -> NMFPExtractionResult:
        audio_path = audio.decode()
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            self.order.append(audio_path)
        try:
            time.sleep(0.04)
            marker = 1.0 if audio_path == "first.wav" else 2.0
            return NMFPExtractionResult(
                embeddings=np.full((1, NMFP_EMBEDDING_DIM), marker, dtype=np.float32),
                timestamps=np.array([0.0], dtype=np.float32),
                model_version=self.model_version,
                preprocessing_version=self.preprocessing_version,
                embedding_dim=self.embedding_dim,
                metrics=NMFPExtractionMetrics(
                    cold_start=False,
                    model_load_duration_ms=0,
                    preprocessing_duration_ms=int(marker),
                    inference_duration_ms=2,
                    total_duration_ms=3,
                    audio_duration_seconds=1.0,
                    fingerprint_count=1,
                ),
            )
        finally:
            with self._lock:
                self.active -= 1


def test_local_query_embedding_is_fifo_and_single_consumer(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    for name in ["first.wav", "second.wav"]:
        (tmp_path / name).write_bytes(name.encode())
    embedder = RecordingEmbedder()
    query_embedder = LocalQueryEmbedder(embedder)
    try:
        with ThreadPoolExecutor(max_workers=2) as callers:
            first = callers.submit(query_embedder.embed, "first.wav")
            time.sleep(0.01)
            second = callers.submit(query_embedder.embed, "second.wav")
            first.result()
            second.result()

        assert embedder.order == ["first.wav", "second.wav"]
        assert embedder.max_active == 1
    finally:
        query_embedder.close()


def test_local_query_metrics_are_kept_per_calling_thread(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    for name in ["first.wav", "second.wav"]:
        (tmp_path / name).write_bytes(name.encode())
    query_embedder = LocalQueryEmbedder(RecordingEmbedder())

    def run(path: str):
        query_embedder.embed(path)
        return (
            query_embedder.last_result.metrics.preprocessing_duration_ms,
            query_embedder.last_queue_wait_duration_ms,
        )

    try:
        with ThreadPoolExecutor(max_workers=2) as callers:
            first = callers.submit(run, "first.wav")
            time.sleep(0.01)
            second = callers.submit(run, "second.wav")
            assert first.result()[0] == 1
            second_metrics = second.result()
            assert second_metrics[0] == 2
            assert second_metrics[1] >= 1
    finally:
        query_embedder.close()


def test_query_cache_evicts_the_least_recently_used_audio(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr("search.local_query_embedder.MAX_CACHED_QUERIES", 2)
    embedder = RecordingEmbedder()
    query = LocalQueryEmbedder(embedder)
    path = tmp_path / "clip.wav"
    try:
        for audio in [b"a", b"b", b"a", b"c", b"b"]:
            path.write_bytes(audio)
            query.embed(str(path))
        assert embedder.order == ["a", "b", "c", "b"]
    finally:
        query.close()


def test_oversized_vectors_do_not_enter_the_query_cache(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr("search.local_query_embedder.MAX_CACHE_ENTRY_BYTES", 1)
    embedder = RecordingEmbedder()
    query = LocalQueryEmbedder(embedder)
    path = tmp_path / "clip.wav"
    path.write_bytes(b"clip")
    try:
        query.embed(str(path))
        query.embed(str(path))
        assert len(embedder.order) == 2
    finally:
        query.close()


def test_reused_audio_skips_inference_without_sharing_mutable_outputs(tmp_path) -> None:
    first = tmp_path / "a.wav"
    second = tmp_path / "b.wav"
    first.write_bytes(b"first.wav")
    second.write_bytes(first.read_bytes())
    embedder = RecordingEmbedder()
    query = LocalQueryEmbedder(embedder)
    try:
        vectors, times = query.embed(str(first))
        vectors[:] = 0
        times[:] = 12
        vectors, times = query.embed(str(second))
        assert np.all(vectors == 1)
        assert times.tolist() == [0]
        assert query.last_result.metrics.inference_duration_ms == 0
        assert len(embedder.order) == 1
        second.write_bytes(b"second.wav")
        assert np.all(query.embed(str(second))[0] == 2)
        assert len(embedder.order) == 2
    finally:
        query.close()


def test_cache_hits_do_not_extend_expiry(tmp_path, monkeypatch) -> None:
    now = 0
    monkeypatch.setattr("search.local_query_embedder.monotonic", lambda: now)
    monkeypatch.setattr("search.local_query_embedder.CACHE_TTL_SECONDS", 10)
    embedder = RecordingEmbedder()
    query = LocalQueryEmbedder(embedder)
    path = tmp_path / "clip.wav"
    path.write_bytes(b"clip")
    try:
        for instant, expected_calls in [(0, 1), (9, 1), (10, 2)]:
            now = instant
            query.embed(str(path))
            assert len(embedder.order) == expected_calls
        query.clear_cache()
        query.embed(str(path))
        assert len(embedder.order) == 3
    finally:
        query.close()
