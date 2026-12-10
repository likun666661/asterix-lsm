# Stage 12 LSM arena

Full scale run. Every measured result and reopen sample matched the exact BTreeMap oracle.

| Experiment | Rows | Results |
|---|---:|---|
| Compaction RUM | 33 | [Compaction CSV](stage12-compaction-rum.csv) |
| Bloom Memory Wars | 60 | [Bloom CSV](stage12-bloom-wars.csv) · [Monkey levels](stage12-monkey-levels.csv) · [ElasticBF slices](stage12-elastic-slices.csv) |
| Combo Synergy | 5 | [Combo CSV](stage12-combo-synergy.csv) |

Write amplification counts flush and compaction SSTable bytes divided by logical key/value write bytes.
Space amplification divides live SSTable bytes by live logical key/value bytes. Write throughput includes
flush and compaction drain. Write and query timings exclude workload generation and oracle checks. Every measured phase clears the engine
block cache, and block reads count file reads through the engine, including those served by the OS page cache.

Each Bloom comparison reopens the same immutable SSTable layout and uses the same query stream.
The nominal memory cap is rounded to bytes. Filters allocate in whole cache lines, and ElasticBF allocates
whole groups of lines per slice. Uniform and Monkey use exactly the bytes ElasticBF spends for that tree,
budget and query distribution. The CSV records both the nominal cap and the actual matched bytes.

The skewed stream draws key-space windows by Zipf rank (s = 1.25), then samples keys within each window.
Missing-key suffixes vary within the same hot windows. ElasticBF adapts after a separate mixed warmup.
The slice diagnostic ranks SSTables by observed warmup probes and reports their actual allocated bits.
The Monkey diagnostic reports actual post-rounding bits/key per level for the uniform query comparison.
With four single-run levels and exact T=10 geometric entry weights, the continuous Monkey objective puts
the bottom-level bypass threshold at approximately 0.53 bits/key. The actual threshold depends on entry
counts and run counts. [Monkey paper](https://stratos.seas.harvard.edu/publications/monkey-optimal-navigable-key-value-store)

ElasticBF uses one heat counter per SSTable and rebalances whole slices as described by the arena spec.
[ElasticBF paper](https://www.usenix.org/conference/atc19/presentation/li-yongkun)
