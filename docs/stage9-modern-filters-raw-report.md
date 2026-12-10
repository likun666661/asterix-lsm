# Stage 9 modern filters raw report

| Experiment | CSV | Measurements | Verification |
| --- | --- | ---: | --- |
| Filter Pareto sweep | [stage9-filter-pareto.csv](stage9-filter-pareto.csv) | 480 | Zero false negatives |
| Temporal skew | [stage9-aeris-temporal-skew.csv](stage9-aeris-temporal-skew.csv) | 176 | Zero false negatives after adaptation |
| Global and per-run filters | [stage9-grf-lsm-multirun.csv](stage9-grf-lsm-multirun.csv) | 30 | Zero false negatives in current and pinned GRF snapshots |
| ASTRSC05 leaf pruning | [stage9-astrsc05-leaf-pruning.csv](stage9-astrsc05-leaf-pruning.csv) | 32 | Exact leaf and row-ordinal parity |

Each synthetic dataset uses 1000000 distinct keys. The settled Bluesky table has 943687 distinct timestamps and 177106 distinct DIDs. The BGL table has 69252 distinct node values.

The Pareto sweep times 100000 empty probes per series and checks present keys separately. String windows advance in lexical order over the final eight base-32 digits. Proteus trains on a separate sample of 2048 empty queries.

Temporal-skew series replay 500000 empty probes from a deterministic query pool. Aeris probe time excludes repairs, and its actual bits per key include the in-memory reverse map and extensions.

The 12-run LSM uses approximate 10× per-run size growth. GRF verification also queries an older shape with an L0 run that has since compacted into L1.

Leaf scans use Page Zero zone maps, real column decoders, and the OS page cache. Each series has 1024 queries. The timer includes leaf probes, column scans and Aeris repairs.

## Selected measurements

- SNARF had 0.1020% FPR at 14.60 actual bits/key on uniform 16-value windows at 16 target bits/key.
- Aeris applied 389 repairs and had 0.0778% effective FPR on Bluesky short ranges under Zipf(1.5) at 12 target bits/key.
- GRF averaged 1.00 probes and 0.0050 false-positive runs per short query at 16 target bits/key.
- Adding SuRF-Real to the zone map averaged 20.29 leaf scans with 1.4866 ms median latency for uniform Bluesky 500 µs windows.
