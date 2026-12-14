# Stage 16 column codecs

`lsm-fastlanes` implements the integer and string streams used by ASTRSC06.
The default `arrow` feature enables `GermanStringColumn::to_string_view`.
The standalone engine disables this feature. It reads both ASTRSC05 and
ASTRSC06 and continues to write ASTRSC05 by default.

```rust
use lsm_engine::schemaless::{TableOptions, ValueEncoding};

let options = TableOptions {
    value_encoding: ValueEncoding::FastLanes,
    ..TableOptions::default()
};
```

Pass these options to `TableWriter::create_with_options`. ASTRSC06 uses the
packed page directory and array delimiters. The historical ASTRSC03 and
ASTRSC04 options are incompatible with FastLanes. Definition levels,
overflow buckets and other value types keep their existing encodings.

## Wire layout

The page CRC covers the structural streams and the length-prefixed value
stream. Tags 8, 9 and 10 skip the legacy value compression wrapper.
All fixed-width integers are little-endian.

* **8 / FastLanesInt** uses blocks of 1,024 integers. A width byte with
  bit 7 clear precedes a single minimum. With bit 7 set it precedes 16
  lane bases. Each lane starts with zero and continues with ZigZag deltas
  from 16 positions earlier. A short final block always uses a minimum
  and contiguous packed bits.
* **9 / Fsst12Strings** stores the value count, FSST12 table, one 16-byte
  German string header per value and a compressed arena. A header holds
  a 32-bit byte length and four prefix bytes. Its last eight bytes hold
  either the inline suffix or a pair of 32-bit arena offset and size fields.
* **10 / DictFsst12** stores the dictionary and row counts, followed by
  the table, headers and arena for unique values. Packed u32 IDs follow
  the arena. A trailing u32 gives the size of the ID stream. The writer
  selects this encoding at or below 55% distinct values. The dictionary
  API also supports an explicit cardinality limit.

The integer and ID streams end with one u32 byte offset per block after
the first. The external count determines the directory size. Each ID block
starts with a u32 minimum and one width byte. Full blocks use the
[FastLanes transposed layout](https://docs.rs/fastlanes/latest/fastlanes/).
The FSST12 table stores a u16 trained-symbol count and length-prefixed
symbols. Literals 0–255 and unused slots are implicit. A pair of codes
occupies three bytes. An odd final code occupies two bytes.

The string readers borrow the wire payload. A query scans the headers and
resolves inline values in place. Prefixes up to four bytes require no FSST
calls. Exact equality and longer prefixes can decode candidates that pass
the length and prefix checks. Dictionary filtering scans each distinct
header once and tests IDs against a bitmap. The filter counters describe
headers, so their sum equals the dictionary size for tag 10 and the number
of present strings for tag 9. The scan maps matching value ordinals back
to live document rows using the existing levels.

## Benchmark

From the workspace root, run the smoke test with synthetic documents.

```sh
RUSTFLAGS="-C target-cpu=native" cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage16 --fixture --samples 2 \
  --work /tmp/asterix-stage16-work --out /tmp/asterix-stage16-results
```

For a separate host run with the prepared corpora, use the following command.

```sh
target/release/lsm-schemaless-bench stage16 --source bench-data \
  --work /tmp/asterix-stage16-work --out docs/stage16
```

* `stage16-codec-arena.csv` contains 64 measurements across ten columns.
  Each column contains its present typed values. Raw UTF-8 includes a
  u32 offset array. LZ4, Zstd-3 and the standalone delta-varint plus
  Zstd baseline use independent 1,024-row frames. The actual legacy
  engine uses optional LZ4. Each contender checks the entire round trip,
  10,000 deterministic point reads and the ordered equality and prefix
  matches. String prefixes use up to four leading bytes. Integer prefixes
  compare the high seven bytes. Prefix pruning measures rejected headers.
* `stage16-e2e-astrsc06.csv` contains 22 measurements across six string
  predicates and five compute queries at one and eight threads. Each row
  includes the corresponding pure timestamp scan timings. The benchmark
  uses 15,000-row leaves on real data, disables the decoded-column cache,
  resets plan state on each execution, rotates execution order and reports
  medians after one warm-up. `--samples` controls measured plan executions
  (two for fixtures and three for real inputs by default). Planning,
  compilation and result verification are outside the timers.
  String counts are checked against the input documents. Compute results
  use Stage 15's exact integer and group checks and relative tolerance
  for floating-point reductions. On Apple Silicon macOS, the five compute
  queries must use the fused TPDE operator. String queries use scan
  pushdown in the JIT-enabled session. Unsupported platforms use the
  existing native fallback.
