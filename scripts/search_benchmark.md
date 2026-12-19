# Search accuracy benchmark

Run from the repository root with the backend runtime, pinned NMFP artifacts, FFmpeg and a local pgvector server. The role in `VODHUNTER_TEST_DATABASE_URL` must be able to create a database and install the migration extensions. Use the local `vodhunter_test` database without connection overrides. Each run creates, migrates and drops a separate database.

```sh
python -m scripts.search_benchmark scripts/search_benchmark.json /path/to/media baseline.json
```

Supply a new report filename each time. The starter manifest uses private saved media. Media and reports stay local. To use a different corpus, copy the manifest and replace the file paths and labels.

- A reference names one streamer and one unique Twitch VOD ID. File paths are relative to the media directory. Use mono 8 kHz WAV for untrimmed references. Optional `seek` and `duration` select an excerpt in seconds. Set `offset` to its start on the original VOD timeline.
- A case has a unique name, a reporting group, a streamer and a query file. Set `vod` to the expected ID and `start` to the expected playback time in seconds. Set `vod` to null for an expected rejection. Audit out-of-window negatives for repeated audio before treating them as confirmed false positives.
- For cuts, specify ordered `segments` as [query start, query end, VOD start, VOD end] in seconds. Each boundary and any labeled primary start must be within `tolerance` seconds (default 5). The number of segments must match.
- The optional `edit` values `speed115` and `speed130` use pitch-preserving FFmpeg tempo changes. The `aac` edit uses 32 kbps. Duration limits apply to the output.

Compare per-case outcomes using the same input hashes, labels, machine and runtime. A correct match requires both the VOD and labeled timing. Positive and negative rates have separate denominators. A skipped retrieval invalidates the run and is excluded from rates and latency. The CLI exits nonzero for invalid runs or execution errors. Ordinary misses remain reportable results.

Timing covers one sequential search per case, including query preprocessing and recovery. It excludes model startup, reference ingestion, fixture editing, downloads, queuing and browser overhead. The small index and related clips make this a regression suite, not a production accuracy estimate. Keep independent real-world clips aside for evaluating changes after tuning.

The benchmark clears cached query fingerprints before timing each case. Reference indexing and duplicate clips cannot warm this cache.
