
    ftdc-rs test session, 2026-12-02
    - Tests added: unit tests in src/varint.rs, src/decode.rs, src/extract.rs, src/archive.rs and src/export.rs. Integration tests in tests/cli.rs (runs the binary) and tests/real_data.rs (runs on test_data/), with shared helpers in tests/common/mod.rs.
    - Bug 1, size cap: metric_count × sample_count ≤ 1,000,000 matched the server's decompressor.cpp:99. The server's own compressor writes bigger chunks, for example 5176 × 281 in 8.0.11. The cap is now MAX_CHUNK_SAMPLE_BYTES = 1 GiB on metric_count × (sample_count + 1) × 8.
    - Real-data tests: they now search all of test_data/ recursively and run on every archive.
    - Bug 2, type changes: the 9.0.4 data has a field stored as int in one chunk and double in the next. The server allows mixed numeric types (util.cpp:220-226). The fix adds MetricKind::Number ("number") for numeric mixes. Any other type change keeps the first kind and logs a warning. Docs updated in the README, errors.rs, extract.rs and decode.rs.
    - Status: 72 lib tests pass. The full suite, including real data, was still running when I wrote this.
    - Reference: the server's FTDC source is in ~/CLionProjects/mongo/src/mongo/db/ftdc (r8.3.17).


