# Stage 11 Grand Unified Showdown — raw report

Run: `stage11-1796894236914786000`. Profile: host.

Bluesky B2: inclusive `1732206745283740`..`1732206745284239`, 63 leaves; ZoneMap pruned 0, SNARF pruned another 61.

The two ASTRSC05 readers share one AT-URI/key-ordered table per corpus. Footprint uses decimal MB; non-AMAX engines report their full size in `total_mb`. Cold means a new engine reader/cache, not an OS page-cache eviction. Plans are prepared before timing. Point pairs count as one serving request; 8T latency divides pair time by two. HTAP counts only completions within the shared window, drains every offered batch, and checks the final generation. All reported Rust samples passed exact parity.

- [stage11-grand-footprint.csv](stage11-grand-footprint.csv)
- [stage11-grand-8t-latency.csv](stage11-grand-8t-latency.csv)
- [stage11-grand-8c-qps.csv](stage11-grand-8c-qps.csv)
- [stage11-grand-live-htap.csv](stage11-grand-live-htap.csv)

## DuckDB 2.0.1

Both layouts read the Rust snapshot's exact `pk` and `doc` rows. Both store JSON and an ART primary-key index; Struct also stores typed query columns. Text filters use ASCII-only case folding and exact ASCII-alphanumeric token boundaries. All static and live answers passed exact parity. Each live reader ran in a transaction that pinned both the generation and the data; a single writer replayed all batches, with zero conflicts.

| Case | Engine | Verified reads | Read QPS | Durable ops/s |
|---|---|---:|---:|---:|
| BGL-4R1W | DuckDB-2.0.1-Struct | 12 | 1.6 | 8000.0 |
| BGL-4R1W | DuckDB-2.0.1-JSON | 5 | 0.2 | 8000.0 |
| Bluesky-4R1W | DuckDB-2.0.1-Struct | 465 | 46.1 | 6400.0 |
| Bluesky-8R1W | DuckDB-2.0.1-Struct | 721 | 71.3 | 6400.0 |
| Bluesky-4R1W | DuckDB-2.0.1-JSON | 57 | 5.3 | 6400.0 |
| Bluesky-8R1W | DuckDB-2.0.1-JSON | 82 | 7.4 | 6200.0 |
| HttpLogs-4R1W | DuckDB-2.0.1-Struct | 15 | 2.2 | 8000.0 |
| HttpLogs-4R1W | DuckDB-2.0.1-JSON | 10 | 1.2 | 8000.0 |
