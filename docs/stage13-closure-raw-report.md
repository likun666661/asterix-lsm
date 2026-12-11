# Stage 13 closure raw report

The **full** run took **260.2 s**. DataFusion 56.0 executed all SQL.

The published live-compaction CSV retains the original Exp 1 measurements used in Figure 64 A and B. The repeated Exp 1 measurements are in the full run directory under `bench-data/stage6-work`.

- [Live MOW compaction](stage13-schemaless-compaction.csv)
- [Uniform, Naive PK-Monkey and Leaf-Probe Monkey cloud and local reads](stage13-monkey-flt-cloud.csv)
- [Per-tier Monkey allocation](stage13-monkey-flt-levels.csv)
- [Cloud multi-tenant ElasticBF](stage13-cloud-elastic-multitenant.csv)
- [ElasticBF heat and slice allocation](stage13-cloud-elastic-slices.csv)

Reproduce the full run with `target/release/lsm-schemaless-bench stage13 bench-data/jsonbench-run bench-data/stage6-work`. Add `--quick` for a smaller run on the same cached sources. The plot script accepts the output directory through `--in-dir`.

The input consists of read-only prefixes of cached Bluesky, HTTP Logs and BGL records. Bluesky stores the event timestamp at `$.time_us`, which is the path used by SNARF and the SQL range predicate. The four live readers check query results against the independent model for the exact generation pinned by each scan. The settled and reopened native snapshots are checked against the complete winning-key model. Write amplification counts AMAX, inverted and leaf-filter bytes and uses logical key and JSON bytes as its denominator.

Cloud scans are backed by a real MeteredBlobStore over local files. AMAX Range-GET counts and returned bytes are measured. Query latency adds 20 ms per GET and 1 ms per decimal MB to observed local SQL execution time. One SQL scan partition is used for these measurements, so GETs are modeled serially within the query. The model executes with zero artificial sleep and excludes table opens, filter preparation, planning and ElasticBF warmup. Local and modeled cloud query passes use no decoded block cache. Operating-system filesystem caches may still be warm. GET prices use the repository's S3 Standard same-region profile.

Point and range results are compared as sorted primary keys against source-derived oracles. False-positive leaves are scanned leaves without a matching row.

Exp 2 uses identical AMAX runs for all three point-filter policies. The full stacks contain a 320,000-row Bluesky or 830,000-row BGL Base and an L2 of 60,000 or 150,000 rows. Base and L2 use up to 15,000 rows per leaf. Both corpora use the same SnapshotStore-sized upper flushes, with three 4,000-row L1 runs and eight 1,000-row L0 runs. Each upper run fits in a single leaf. A seeded shuffle distributes each corpus across its stack. Both Monkey policies weight each tier by its share of distinct keys. Naive PK-Monkey counts one probe per run, and Leaf-Probe Monkey counts one potential probe per leaf. Page Zero pruning still applies during the SQL scans. Each policy uses the same seeded set of 900 distinct point misses at 2–8 bits per distinct key. The 12-bit case extends that set to 6,000 misses to measure rare false positives. In the tier CSV, `monkey_bpk` is Naive PK-Monkey and `leaf_monkey_bpk` is Leaf-Probe Monkey. The Bluesky 500 μs range scan runs as a separate SNARF control at a nominal 8 bits per timestamp key.

Exp 3 queries one of 16 tenants per query using a Zipf distribution with exponent 2.0. The independently seeded warmup and measurement streams use 80% misses and 20% hits, with hit keys sampled uniformly from the selected tenant's distinct keys. ElasticBF retains observed probe heat across the ascending budget sweep. All tenants occupy one tier, where Monkey produces the same allocation as Uniform. `miss_s3_gets_per_query` reports measured GETs per point miss. `fp_s3_gets_per_query` spreads those wasted GETs across all queries. Total GETs and mean cloud latency include both hits and misses.

The point-filter budgets sum distinct keys within each leaf across the relevant runs or tenants. A key present in two leaves consumes space in both. Filter RAM measures payload allocation. Static Blooms use whole 64-byte cache lines and reserve one line for each positive target when the budget can cover those lines. Exp 2 matches the byte budgets with up to 63 bytes of reserved alignment space per policy. Exp 3 caps ElasticBF at the nominal byte budget and matches both static policies to the actual active slice bytes. Each nonempty slice targets 2 bits per distinct key before cache-line rounding. The CSVs report nominal and realized budgets.

Every emitted row with a parity field passed its independent check. Compaction runs also passed reopen parity and returned all confiscated cache bytes.
