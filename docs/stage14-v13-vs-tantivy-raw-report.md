# Stage 14 ASTRSC05-v13 vs. Tantivy 0.27.0

Full corpus run. End-to-end wall time was 524.9 seconds. MB is decimal throughout.

## Inputs and correctness

The benchmark reads the live Bluesky model and the original cached http_logs and BGL archives. Full coverage is 943,687 + 2,708,746 + 4,747,963 = **8,400,396 live base documents**. The log normalization and text fields are shared with Stage 11. All contenders index the same scalar fields for each query and use the same lowercase ASCII-alphanumeric tokens, 2 through 64 bytes inclusive, in the selected text field. Tantivy stores the original normalized JSON and primary key. The ASTRSC05 tables use 15,000-row target leaves, the original JSON representation, a path-scoped inverted sidecar, point Bloom filters, and timestamp SNARF range filters.

The independent row-wise JSON oracle computes exact counts, sums, nulls, and ordered group aggregates. It updates from old and new row versions before any contender starts. Each endurance reader query pins one generation. Both statements in a point pair use that generation and must match the same oracle version. The final live row count and all five query answers are checked after settling and after reopening durable state with fresh engine objects. Arena 2 and local tenants also check every timed request. The cloud oracle compares complete sorted primary-key lists including zero-key misses. Any mismatch aborts export.

## Arena 1 · Live HTAP endurance

Four independent writer runs start from the same per-corpus immutable base. Each does 80 back-to-back durable commits with eight concurrent readers, one execution thread per query, cycling all five queries with staggered starting positions. Quick uses nine commits against the first 8,192 cached records per corpus, 128-row leaves, 350 ms serving windows, and 40 cloud queries. The full Bluesky batch is 600 updates, 300 inserts, and 100 deletes. Each logs batch is 300 updates, 1,600 inserts, and 100 deletes. Workload inputs are fixed across contenders. Base rows are sampled at evenly spaced ordinals and shuffled with a fixed seed. Bluesky draws unique ranks per commit from a 32,768-key Zipf(1.2) hot pool, allowing hot keys to recur across generations. Log updates and all deletes use disjoint shuffled source keys. Inserts use new keys and cloned source templates. Mutations alter real JSON fields relevant to the benchmark predicates so generation checks exercise membership and aggregates.

ASTRSC05 appends and syncs its WAL before publication, flushes each batch with MOW bitmaps, and runs Lazy-Leveling (three runs per level, three levels) or Binomial (at most six mutable components plus the base). Tantivy uses eight indexing threads and the default LogMergePolicy for endurance. Updates delete by primary-key term then add the replacement. Each commit reloads the manual reader and publishes the searcher alongside the generation. Background merges run through the commit stream. The writer waits for merging threads at settlement after the last commit, followed by a garbage-collection pass after the endurance searchers are released.

Physical write accounting uses ASTRSC05 snapshot-store flushed and compacted bytes across .amax, .inv, and .flt. WAL and MOW checkpoint bytes are outside that counter and included in settled disk footprint. Tantivy counts bytes through its real mmap-backed Directory, including terminated segment and delete files and the full byte count of every successful atomic metadata replacement (including meta.json and .managed.json). The meter starts after the base is copied. Counting at the write boundary captures short-lived files that an after-commit directory scan could miss. The benchmark audits surviving outputs against file lengths after settling and counts committed merge publications by unchanged meta.json opstamp. These are filesystem payload bytes. Filesystem journaling, block allocation and SSD-internal amplification are outside both counters. Disk footprint uses the file lengths of the usable stack, counting the shared base once per contender. The denominator for amplification is the byte length of keys plus serialized replacement JSON, with keys alone for deletes.

Elapsed time and write throughput use the unthrottled commit loop. Individual commit samples include mutation submission and durable publication, including Tantivy reader reload, and exclude final settlement. Read throughput uses reads completed during the writer window. In-flight requests are drained and parity-checked. ASTRSC05 reports confiscated cache bytes after settlement and checks for leaks on reopen. Tantivy has no confiscation counter and records zero.

## Arena 2 · Settled 8-client serving

The settled Arena 1 files are reused directly. ASTRSC05 retains the exact runs, inverted indexes, and MOW bitmaps. Mutable run tiers come from their durable filenames and the immutable base occupies a separate bottom tier. The point portion of `.flt` is rebuilt in memory using Stage 13 Leaf-Probe Monkey, with physical per-leaf distinct point counts and actual leaf counts per tier. The 10 bpk point budget is rounded down to 64-byte Bloom lines. The SNARF time filters remain at 14 bpk settings. The disk column describes the persisted stack. The new filters are in-memory overlays and leave the original sidecars available for durable reopen. Tantivy uses the settled multisegment index and an independent hard-linked copy with separately copied metadata. The copy runs a force merge and verification of one live segment.

Eight readers warm up with one verified cycle each and then issue the five-query cycle for a shared five-second window. A Q1 point hit/miss pair counts as one request. MIXED reports all completed requests and Q1–Q5 show per-query contributions over the same denominator. Requests launched before the deadline may drain after it. Each sample includes answer construction and parity checking. Percentiles use the nearest-rank rule.

## Arena 3 · 16 tenants per corpus

Every source ordinal goes to tenant `ordinal mod 16`; the sizes differ by at most one. Each partition has its own independent ASTRSC05 table and Tantivy index. Both designs preserve the original keys. For each corpus, the two ASTRSC05 readers share the same physical tenant tables, which retain the on-disk SNARF filter, and the same 4 bpk active ElasticBF point overlay. ASTRSC05 cold-open timing includes a fresh shared block cache and opening all 16 tables with their persisted sidecars. Tantivy timing includes opening all indexes and constructing and pinning the initial searchers. OS caches remain in their natural state. Construction, ElasticBF calibration and query preparation are outside the open timings. The metadata-size column compares active ElasticBF payload bytes in RAM with on-disk Tantivy .term, .idx and .fast file bytes. It does not measure process RSS or resident mmap pages.

Eight warmed readers use independent seeded Zipf(2.0) tenant selections for five seconds. Mixed serving cycles Q1 and Q3–Q5, with a tenant-local point hit and certified misses. A second five-second pass uses only point misses, sampled from 16 verified absent values per tenant. Both passes reuse their query plans and compare exact answers. Each query uses one execution thread.

Cloud uses the same 16 AMAX tables per corpus with metadata bundles and uncached data Range GETs through MeteredBlobStore. Each sample is a DataFusion SQL point selection on `$.did`, `$.clientip`, or `$.node`, returning exact primary keys. The 400 deterministic Zipf(2.0) probes for each policy and budget use 320 misses and 80 hits. A separate 1,600-probe Zipf stream trains ElasticBF through each leaf's real point-filter hook, including its ZoneMap guard. The sum of distinct non-null point keys within each tenant defines requested 2 and 4 bpk caps. ElasticBF allocates 64-byte slices with a configured 16 bpk maximum using observed probe heat. Uniform distributes the exact same active payload bytes by per-leaf distinct key counts. Cache-line granularity can leave the budgets below the nominal targets. The effective bpk column reports the actual shared allocation. Sidecar preparation, metadata opens, training, and query planning occur outside the timed GET accounting.

GET counts are real local Range GET calls through the metered blob interface. Modeled S3 Standard latency adds 20 ms per GET plus transfer time at 1,000 MB/s and the measured execution wall time. The model serializes the charged GET latency and issues no remote S3 requests. Cost uses the S3 Standard GET rate of $0.0004 per 1,000 requests and excludes storage and transfer charges. Miss GETs use miss-only denominators; total GETs, latency, and cost use all probes.

## Query definitions

The point hit uses the first available value at or after the median base ordinal. Log time ranges start at the median base timestamp and span 60 seconds inclusive. Unlike the Bluesky window selected for SNARF pruning, log timestamp ranges can be pruned by ZoneMap because the source archives are timestamp-ordered.

### bluesky

943687 base documents.

Bluesky range pruning audit from the initial AMAX table.

`{"low":1732206745283740,"high":1732206745284239,"leaves":63,"zonemap_pruned":0,"snarf_extra_pruned":61}`

- Q1 (`B1`, point-hit-miss)
  - `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.commit.record.text'))) FROM events WHERE json_get_str(_doc, '$.did') = '<base point anchor>'`
  - `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.commit.record.text'))) FROM events WHERE json_get_str(_doc, '$.did') = '~stage11-miss~'`
- Q2 (`B2`, orthogonal-range)
  - `SELECT COUNT(*) FROM events WHERE json_get_i64(_doc, '$.time_us') BETWEEN 1732206745283740 AND 1732206745284239`
- Q3 (`B3`, rare-text)
  - `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '00056')`
- Q4 (`B4`, hybrid-group)
  - `SELECT json_get_str(_doc, '$.commit.collection'), COUNT(*) FROM events WHERE json_has_all_tokens(_doc, '$.commit.record.text', 'thank you') GROUP BY 1 ORDER BY 1 ASC NULLS FIRST`
- Q5 (`B5`, analytical-group)
  - `SELECT json_get_str(_doc, '$.commit.collection'), COUNT(*) FROM events GROUP BY 1 ORDER BY 2 DESC, 1 ASC NULLS FIRST LIMIT 10`

### http_logs

2708746 base documents.

- Q1 (`H1`, point-hit-miss)
  - `SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM events WHERE json_get_str(_doc, '$.clientip') = '<base point anchor>'`
  - `SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM events WHERE json_get_str(_doc, '$.clientip') = '~stage11-miss~'`
- Q2 (`H2`, standalone-time-range)
  - `SELECT COUNT(*) FROM events WHERE json_get_i64(_doc, '$.timestamp') BETWEEN 894072545 AND 894072604`
- Q3 (`H3`, rare-text)
  - `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.request', 'saphoto3')`
- Q4 (`H4`, hybrid-group)
  - `SELECT json_get_i64(_doc, '$.status'), COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM events WHERE json_has_token(_doc, '$.request', 'html') AND json_get_i64(_doc, '$.timestamp') >= 894221995 GROUP BY 1 ORDER BY 1 ASC NULLS FIRST`
- Q5 (`H5`, analytical-group)
  - `SELECT json_get_i64(_doc, '$.status'), COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM events GROUP BY 1 ORDER BY 1 ASC NULLS FIRST`

### bgl

4747963 base documents.

- Q1 (`L1`, point-hit-miss)
  - `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM events WHERE json_get_str(_doc, '$.node') = '<base point anchor>'`
  - `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM events WHERE json_get_str(_doc, '$.node') = '~stage11-miss~'`
- Q2 (`L2`, standalone-time-range)
  - `SELECT COUNT(*) FROM events WHERE json_get_i64(_doc, '$.timestamp') BETWEEN 1121599607 AND 1121599666`
- Q3 (`L3`, rare-text)
  - `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.message', '0x0639e2e0')`
- Q4 (`L4`, hybrid-group)
  - `SELECT json_get_str(_doc, '$.component'), COUNT(*) FROM events WHERE json_has_token(_doc, '$.message', 'machine') AND json_get_str(_doc, '$.level') = 'FATAL' GROUP BY 1 ORDER BY 1 ASC NULLS FIRST`
- Q5 (`L5`, analytical-group)
  - `SELECT json_get_str(_doc, '$.level'), COUNT(*) FROM events GROUP BY 1 ORDER BY 1 ASC NULLS FIRST`


## Raw exports

- [Sustained live HTAP](stage14-htap-endurance.csv)
- [Post-churn mixed serving](stage14-8c-mixed-qps.csv)
- [Local 16-tenant serving](stage14-multitenant-tight-ram.csv)
- [Cloud 16-tenant point probes](stage14-multitenant-cloud-s3.csv)
