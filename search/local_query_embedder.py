from __future__ import annotations

import hashlib
import logging
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import local
from time import monotonic

import numpy as np

from pipeline.embedder import Embedder
from pipeline.nmfp_inference import NMFPExtractionResult

logger = logging.getLogger("uvicorn.error")
MAX_CACHED_QUERIES = 32
CACHE_TTL_SECONDS = 300
MAX_CACHE_ENTRY_BYTES = 256 * 1024


def _duration_ms(seconds: float) -> int:
    return max(0, round(float(seconds) * 1000.0))


class LocalQueryEmbedder:
    def __init__(self, embedder: Embedder):
        self.embedder = embedder
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nmfp-query")
        self._request_state = local()
        self._recent: OrderedDict[bytes, tuple[float, NMFPExtractionResult]] = OrderedDict()

    @property
    def model_version(self) -> str:
        return self.embedder.model_version

    @property
    def preprocessing_version(self) -> str:
        return self.embedder.preprocessing_version

    @property
    def embedding_dim(self) -> int:
        return self.embedder.embedding_dim

    @property
    def is_loaded(self) -> bool:
        return self.embedder.is_loaded

    @property
    def last_result(self):
        return getattr(self._request_state, "last_result", None)

    @property
    def last_queue_wait_duration_ms(self) -> int | None:
        return getattr(self._request_state, "last_queue_wait_duration_ms", None)

    def _extract(self, wav_path: str) -> tuple[NMFPExtractionResult, bool]:
        audio = Path(wav_path).read_bytes()
        key = hashlib.sha256(audio).digest()
        now = monotonic()
        for digest, (expires, _) in list(self._recent.items()):
            if expires <= now:
                del self._recent[digest]
        if key in self._recent:
            _, cached = self._recent[key]
            self._recent.move_to_end(key)
            vectors = cached.embeddings.copy()
            timestamps = cached.timestamps.copy()
            metrics = replace(
                cached.metrics,
                cold_start=False,
                model_load_duration_ms=0,
                preprocessing_duration_ms=0,
                inference_duration_ms=0,
            )
            return replace(cached, embeddings=vectors, timestamps=timestamps, metrics=metrics), True

        result = self.embedder.extract_bytes(audio)
        if result.embeddings.nbytes + result.timestamps.nbytes <= MAX_CACHE_ENTRY_BYTES:
            self._recent[key] = (
                monotonic() + CACHE_TTL_SECONDS,
                replace(result, embeddings=result.embeddings.copy(), timestamps=result.timestamps.copy()),
            )
            if len(self._recent) > MAX_CACHED_QUERIES:
                self._recent.popitem(last=False)
        return result, False

    def embed(self, wav_path: str) -> tuple[np.ndarray, np.ndarray]:
        queued_at = time.perf_counter()

        def extract():
            started = time.perf_counter()
            result, hit = self._extract(wav_path)
            metrics = replace(result.metrics, total_duration_ms=_duration_ms(time.perf_counter() - started))
            return replace(result, metrics=metrics), hit, _duration_ms(started - queued_at)

        result, cache_hit, queue_wait_ms = self._executor.submit(extract).result()
        self._request_state.last_result = result
        self._request_state.last_queue_wait_duration_ms = queue_wait_ms
        logger.info(
            "timing event=nmfp_local_extract queue_wait_ms=%d model_load_ms=%d "
            "preprocessing_ms=%d inference_ms=%d worker_total_ms=%d fingerprint_count=%d "
            "model_version=%s preprocessing_version=%s cache_hit=%s",
            queue_wait_ms,
            result.metrics.model_load_duration_ms,
            result.metrics.preprocessing_duration_ms,
            result.metrics.inference_duration_ms,
            result.metrics.total_duration_ms,
            result.metrics.fingerprint_count,
            result.model_version,
            result.preprocessing_version,
            cache_hit,
        )
        return result.embeddings, result.timestamps

    def clear_cache(self) -> None:
        self._executor.submit(self._recent.clear).result()

    def close(self, *, wait: bool = True) -> None:
        self._executor.shutdown(wait=wait, cancel_futures=True)
        if wait:
            self._recent.clear()
