# Stage 16 Specification: `ASTRSC06` Next-Gen Columnar Codec — FastLanes 1024-Lane + FSST8/FSST12 + `DICT_FSST12` + Umbra German Strings

## 1. Objective

Build a clean, pure-Rust next-generation columnar encoding library (`crates/lsm-fastlanes`) implementing the CWI/TUM 2023–2025 storage-format breakthroughs:

1. **FastLanes 1024-Value Unified Transposed Layout** (`FOR + BitPacking` & `Parallel Delta + BitPacking` for `u32` and `i64`, compile-time specialized bit-widths `0..=32` / `0..=64`, NEON-friendly zero-shuffle unpacking);
2. **FSST8 (VLDB'20)** & **FSST12 (12-bit 4,096-symbol table, zero escape byte, FastLanes PVLDB'25)** with Boncz 5-round sampling trainer, branchless 8-byte SWAR `ptr::write_unaligned` decoder, and **O(1) single-string random-access decompression**;
3. **Umbra German Strings (`#[repr(C)]`, 16 bytes: `len(4B) + prefix(4B) + payload(8B)`)** supporting inline `<= 12B` strings, 1-instruction 64-bit `(len + prefix)` rejection, and **compressed-state lazy FSST12 decompression** (plus Arrow 60.2 `StringViewArray` bridge);
4. **Cascaded `DICT_FSST12` String Codec** (DuckDB & FastLanes PVLDB'25 flagship): supports up to 65,536+ distinct entries per leaf, encoding dictionary IDs with **FastLanes 1024-lane `u32` FOR+BitPacking** and dictionary values with **FSST12 + 4B German Prefixes**, enabling **zero-decompression equality & prefix filtering**;

Then integrate `lsm-fastlanes` directly into `asterix-lsm`'s schemaless columnar engine (`crates/lsm-engine` as **`ASTRSC06` opt-in `ValueEncoding::FastLanes`**, 100% backwards-compatible with existing `ASTRSC05` files & tests!) and run a brutal 2-part benchmark (**Stage 16**) across all **3 real corpora (`Bluesky` 944K, `HttpLogs` 182K, `BGL` 4.75M = 5.87M real JSON docs!)**.

---

## 2. Crate 1: `crates/lsm-fastlanes` (Pure Rust, Zero C++/LLVM)

Add `"crates/lsm-fastlanes"` to `asterix-lsm/Cargo.toml` workspace members.

```text
crates/lsm-fastlanes/
├── Cargo.toml
└── src/
    ├── lib.rs
    ├── fastlanes.rs   # Unified 1024-lane FLS_ORDER transposition, u32 FOR+BitPack, i64 FOR/Delta+BitPack, L1 bitmap filter
    ├── fsst8.rs       # 8-bit FSST (255 symbols + escape 255), 5-round trainer, SWAR 8B branchless decoder, O(1) decode_one
    ├── fsst12.rs      # 12-bit FSST12 (0..255 literal, 256..4095 trained 2-8B symbols, 3B/2-code packed, ZERO escape byte), SWAR 8B decoder, O(1) decode_one
    ├── german.rs      # 16-byte #[repr(C)] GermanString + GermanStringColumn (uncompressed & lazy-FSST12 backed) + Arrow StringView bridge
    └── dict_fsst.rs   # Cascaded DICT_FSST12 (FastLanes u32 IDs + FSST12 dict + 4B prefixes) + Fsst12WithPrefix + zero-decomp filter_eq/filter_prefix + O(1) get_row
```

### 2.1 `fastlanes.rs` — FastLanes 1024-Lane Unified Transposed Layout
- **Exact Canonical `FLS_ORDER`** for 1024-element vectors (`1024 = 8 unified lanes × 128` or `32-bit` 1024-value transposed order `[0, 4, 2, 6, 1, 5, 3, 7]` across 8 mini-lanes so 128-bit NEON `uint32x4` / `uint64x2` loads 4/2 consecutive lanes with ZERO cross-lane shuffles!).
- **`FastLanesU32`**:
  - `encode_u32_slice(values: &[u32], out: &mut Vec<u8>)`:
    - Processes each full 1024-value block: computes `base = min`, `max_delta = max - min`, `bw = (32 - max_delta.leading_zeros()) as u8` (`0..=32`), writes `(base: u32, bw: u8)` + transposed bit-packed payload (`1024 * bw / 8` bytes).
    - Tail (`len % 1024` remaining values): compact FOR + bit-packed tail so arbitrary leaf sizes (e.g., `15,000` rows = 14 full 1024 blocks + 664 tail!) round-trip losslessly.
  - `decode_u32_slice(src: &[u8], len: usize, out: &mut Vec<u32>) -> Result<()>`:
    - Compile-time specialized `bit_width` macro dispatch (`0..=32`) for the 1024-value block loop, fusing bit-unpack + `+ base` in 4-wide NEON-vectorizable loops (or explicit `#[cfg(target_arch = "aarch64")]` NEON intrinsics where cleaner), zero branches inside the hot loop!
  - `filter_u32_in_bitmap(src: &[u8], len: usize, match_bits: &[u64], out_rows: &mut Vec<u32>) -> Result<()>`:
    - Decodes each 1024-element block into an L1 stack buffer `[u32; 1024]` and checks `(match_bits[id >> 6] >> (id & 63)) & 1 != 0`, pushing matching row indices without allocating a full-column `Vec<u32>`.
  - `get_u32(src: &[u8], len: usize, row: usize) -> Result<u32>`: O(1) single-block random access (jumps directly to block `row / 1024` using block-offset directory or fixed-width scan!).
- **`FastLanesI64`**:
  - Processes each 1024-value block, comparing TWO modes and automatically picking the smaller bit-width per block:
    1. **FOR + BitPack** (`u64::wrapping_sub(v, min_val)`, unsigned bit-width `0..=64`);
    2. **FastLanes Parallel Lane-Delta + BitPack** (for monotonic/sorted columns like `timestamp`, `time_us`: stores 16/8 lane base values, computes parallel per-lane deltas `v[lane, i] - v[lane, i-1]` with ZigZag + bit-width `0..=64`, so decoding runs 100% SIMD-parallel prefix-sum across lanes with ZERO sequential dependency across all 1024 elements!).
  - Compile-time specialized `bit_width` unpack dispatch (`0..=64`).
  - `decode_i64_slice(src: &[u8], len: usize, out: &mut Vec<i64>) -> Result<()>` (plus `get_i64` O(1) random access!).

### 2.2 `fsst8.rs` & `fsst12.rs` — Boncz FSST8 & 12-Bit FSST12
- **`Fsst8Encoder` / `Fsst8Decoder`**:
  - Standard Boncz & Leis (VLDB'20) 8-bit FSST: up to 255 symbols (`1..=8` bytes), escape byte `255` (`0xFF`).
  - 5-round sampling trainer (samples up to 128 KiB, tracks single-symbol & adjacent-pair frequencies, picks top symbols by `gain = count * len`, accelerates encoding via 2-byte prefix hash table + 1-byte fallback).
  - Branchless 8-byte SWAR decoder (`ptr::write_unaligned` into buffer with 8-byte safety pad, advancing `dst += sym_len[code]`).
  - `decode_one(compressed: &[u8], out: &mut Vec<u8>)`: O(1) single-string random access.
- **`Fsst12Encoder` / `Fsst12Decoder`** (PVLDB'25 FastLanes flagship!):
  - **4,096-entry symbol table**:
    - Codes `0..=255`: fixed 1-byte literal byte (`[code as u8]`) — **ZERO escape byte ever!**
    - Codes `256..=4095`: up to `3,840` trained 2–8 byte substrings!
  - **12-bit wire packing**: packs every pair of 12-bit codes `(c0, c1)` into **3 bytes**:
    - `b0 = (c0 & 0xFF) as u8`
    - `b1 = (((c0 >> 8) & 0x0F) | ((c1 & 0x0F) << 4)) as u8`
    - `b2 = ((c1 >> 4) & 0xFF) as u8`
    - Odd trailing code stored in 2 bytes (or flagged cleanly via `code_count` / byte length: `len % 3 == 0` → `2 * (len / 3)` codes, `len % 3 == 2` → `2 * (len / 3) + 1` codes! Verify `len % 3 != 1` invariant — ZERO extra length prefix needed per string!).
  - **5-round Boncz-style FSST12 trainer**: samples up to 256 KiB of strings, iterates 5 rounds scoring single + merged-pair symbols by `gain = freq * (len - 1)` (actually `freq * len` minus 1.5B cost!), populates codes `256..4095`, and builds a fast hash/direct lookup table (`2-byte` + `3-byte` prefix buckets) so encoding throughput is high (`> 100 MB/s`).
  - **Branchless 8-byte SWAR decoder**: decodes 2 codes per 3 input bytes with two unaligned 8-byte `u64` stores (`sym_words[c]`) + `dst += sym_lens[c]`, with guaranteed 8-byte tail slack in output buffer (`unsafe` strictly audited and bounds-checked!).
  - **O(1) Random-Access `decode_one`**: decodes a single compressed string slice directly without touching adjacent strings!

### 2.3 `german.rs` — Umbra German Strings (`#[repr(C)]`, 16 Bytes)
- Exact 16-byte struct (compile-time `const _: () = assert!(std::mem::size_of::<GermanString>() == 16);`):
  - `len: u32` (original uncompressed byte length)
  - `prefix: [u8; 4]` (first `min(len, 4)` bytes, zero-padded!)
  - `payload: [u8; 8]`:
    - When `len <= 12`: bytes `4..len` stored inline (zero-padded) — **0 pointer chases, 0 FSST calls EVER!**
    - When `len > 12`: stores `(offset: u32, aux: u32)` where in uncompressed mode `aux` is buffer index (1:1 compatible with Arrow `StringView`!) and in **Lazy-FSST12 mode** `(comp_offset: u32, comp_len: u32)` points into the compressed FSST12 byte arena!
- **`GermanString::len_and_prefix(&self) -> u64`**: single 64-bit comparison key!
- **`GermanStringColumn`**:
  - Supports both `Backing::Raw(Vec<u8>)` (uncompressed arena) and `Backing::Fsst12 { decoder: Fsst12Decoder, arena: Vec<u8> }` (compressed-state lazy decompression!).
  - `filter_eq(&self, needle: &[u8]) -> (Vec<u32>, FilterStats)`:
    - Precomputes `needle_lp: u64` (`len` + 4B `prefix`).
    - Tight loop checks `gs.len_and_prefix() == needle_lp` FIRST! Rejects >95% of non-matching rows in **1 single 64-bit compare** (`stats.prefix_rejected += 1`).
    - If `needle.len() <= 12`: resolves directly via inline `payload` compare (`stats.inline_resolved += 1`, **0 FSST decodes!**).
    - If `needle.len() > 12`: lazily calls `fsst12.decode_one` on ONLY that candidate row (`stats.fsst_decoded += 1`) and compares!
  - `filter_prefix(&self, prefix: &[u8]) -> (Vec<u32>, FilterStats)`:
    - Checks `gs.len >= prefix.len()` AND masked 4B prefix compare FIRST!
    - If `prefix.len() <= 4`: **100% resolved with ZERO FSST decodes!**
    - If `prefix.len() <= 12` and `gs.len <= 12`: resolved inline with **ZERO FSST decodes!**
    - Otherwise lazily decodes ONLY prefix-matching rows!
  - `get_into(&self, row: usize, scratch: &mut Vec<u8>) -> &[u8]`: O(1) random access!
  - `to_flat_bytes(&self) -> (Vec<u8>, Vec<u32>)`: fast full materialization.

### 2.4 `dict_fsst.rs` — Cascaded `DICT_FSST12` + `Fsst12WithPrefix`
- **`DictFsst12Column`**:
  - Supports up to `65,536` distinct strings per leaf (configurable, far beyond `ASTRSC05`'s old `256` cap!).
  - **Wire format**:
    1. `dict_len: u32`, `row_count: u32`
    2. `fsst12_table` (serialized 4,096-entry symbol table)
    3. `dict_headers: [GermanString; dict_len]` (each entry has uncompressed `len`, 4B `prefix`, and either inline bytes `<= 12B` OR `(comp_offset, comp_len)` into `dict_fsst12_arena`!)
    4. `dict_fsst12_arena` (FSST12 compressed bytes for all dict entries with `len > 12`)
    5. `fastlanes_ids` (`FastLanesU32` 1024-lane FOR+BitPacked dictionary IDs for all `row_count` rows!)
  - **Zero-Decompression Query APIs**:
    - `filter_eq(encoded, needle) -> (Vec<u32>, FilterStats)`: Scans ONLY `dict_headers` (using 4B German prefix + lazy FSST12 decode on matching dict entries!) → builds `match_bits` (or single `target_id` fast path for equality!) → scans `FastLanesU32` IDs in L1 1024-element stack chunks!
    - `filter_prefix(encoded, prefix) -> (Vec<u32>, FilterStats)`: Same — builds `match_bits` over `dict_len` entries, then runs `FastLanesU32::filter_u32_in_bitmap`!
    - `get_row(encoded, row, scratch)`: O(1) `FastLanesU32::get_u32` + O(1) `dict_header` inline/FSST12 single-entry decode!
    - `decode_to_dict(encoded) -> (Vec<u8>, Vec<u32>, Vec<u32>)`: Decodes dictionary values ONCE + FastLanes-unpacks `ids: Vec<u32>` straight into `lsm-engine`'s `DictBytes` (which feeds DataFusion's Arrow `DictionaryArray<UInt32Type>` with zero per-row string copying!).
- **`Fsst12PrefixColumn`** (for high-cardinality string columns where dictionary cardinality > 55% of rows, e.g. `text`, `request`, `message`):
  - Wire format: `row_count: u32` + `fsst12_table` + `row_headers: [GermanString; row_count]` (with `<= 12B` inline + 4B prefix + lazy FSST12 handle) + `fsst12_arena`.
  - Supports `filter_eq`, `filter_prefix` (with exact `FilterStats`), `get_row` O(1) random access, and fast full decode!

---

## 3. `ASTRSC06` Integration into `asterix-lsm` (`crates/lsm-engine` & `crates/lsm-table`)

1. Add `lsm-fastlanes` dependency to `crates/lsm-engine/Cargo.toml`.
2. Add `ValueEncoding` enum to `lsm-engine::schemaless::TableOptions`:
   ```rust
   #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
   pub enum ValueEncoding {
       /// ASTRSC05 legacy encodings (Delta+Varint / 256-entry Dict / Raw + Zstd/LZ4).
       #[default]
       Legacy,
       /// ASTRSC06 FastLanes 1024-lane + FSST12 + DICT_FSST12 + German String prefixes (no Zstd/LZ4 wrapper).
       FastLanes,
   }
   ```
   - Default remains `Legacy` so **100% of existing 195 workspace tests & existing `.amax` files stay 100% unchanged and green**!
3. Extend `Encoding` enum in `crates/lsm-engine/src/schemaless/codec.rs` with tags `8, 9, 10`:
   - `Encoding::FastLanesInt = 8` (`VariantTag::Int64`)
   - `Encoding::Fsst12Strings = 9` (`VariantTag::Str | VariantTag::Number`)
   - `Encoding::DictFsst12 = 10` (`VariantTag::Str | VariantTag::Number`)
   - **CRITICAL**: For these 3 `ASTRSC06` encodings, `codec::encode` MUST store the value stream **UNWRAPPED (bypassing Zstd/LZ4 `pack()` compression, writing raw length-prefixed bytes directly!)** so decode runs at full SIMD/SWAR memory speed with zero double compression!
4. Wire `codec.rs` + `typed.rs` + `execute.rs` + `lsm-table/src/schemaless_sql/scan.rs` so:
   - `FastLanesInt` decodes directly into `TypedValues::Int64(Vec<i64>)` via `FastLanesI64::decode_i64_slice`;
   - `DictFsst12` decodes directly into `TypedValues::DictStrings(DictBytes)` AND supports **pushed-down string equality / prefix filtering** directly on compressed `DictFsst12` bytes (avoiding full string materialization when filtering!);
   - `Fsst12Strings` supports **German-String 4B-prefix lazy-decompression filtering** directly on compressed bytes AND fast full decode into `TypedValues::FlatStrings(FlatBytes)`;
   - Update `lsm-table`'s `SchemalessScanExec` / `PushedPredicate` (if needed, or add `StrEq` / `StrPrefix` pushdown path where clean!) so DataFusion SQL queries like `WHERE json_get_str(_doc, '$.did') = '...'` or `WHERE json_get_str(_doc, '$.clientip') LIKE '199.%'` hit the zero-decompression `DictFsst12` / `Fsst12Strings` filter path end-to-end!
   - Add integration tests in `lsm-engine` & `lsm-table` proving `ValueEncoding::FastLanes` round-trips ALL 3 corpus fixtures + SQL queries with bit-for-bit parity against `ValueEncoding::Legacy`!

---

## 4. Stage 16 Brutal 2-Part Benchmark (`crates/lsm-schemaless-bench/src/stage16/`)

Add subcommand **`stage16`** to `lsm-schemaless-bench` (`lsm-schemaless-bench stage16 --source bench-data --work /tmp/asterix-stage16-work --out docs/stage16` plus `--fixture` mode for fast unit/CI test).

### Part A — Standalone Codec Arena (`docs/stage16/stage16-codec-arena.csv`)
Extract **10 real columns** from the 3 real corpora (`Bluesky` 944K, `HttpLogs` 182K, `BGL` 4.75M):
- **Integer columns (3)**: `bluesky.time_us` (944K), `http_logs.timestamp` (182K), `bgl.timestamp` (4.75M)
  - Contenders: `Raw-I64`, `ASTRSC05-Varint+Zstd`, `LZ4`, `Zstd-3`, **`FastLanes-1024`**
- **String columns (7 — covering low, medium, and high cardinality!)**:
  - Low-card: `bluesky.collection`, `bgl.component`
  - Medium-card (breaks old 256-entry dict!): `bluesky.did`, `http_logs.clientip`, `bgl.node`
  - High-card dirty text: `http_logs.request`, `bgl.message`
  - Contenders: `Raw-UTF8`, `LZ4`, `Zstd-3`, `FSST8`, **`FSST12`**, **`DICT_FSST12`**, **`German-Lazy-FSST12`**
- **Columns in `stage16-codec-arena.csv`**:
  `corpus,column,kind,rows,distinct_cnt,contender,raw_mb,compressed_mb,ratio,encode_mb_s,decode_gb_s,random_10k_us,filter_eq_ms,filter_prefix_ms,prefix_prune_pct,verified`
- Every single contender MUST verify 100% exact round-trip & filter match-set equality against `Raw`!

### Part B — End-to-End `asterix-lsm` `ASTRSC05` vs `ASTRSC06 (FastLanes + DICT_FSST12)` + `TPDE-JIT` (`docs/stage16/stage16-e2e-astrsc06.csv`)
Across ALL 3 real corpora (`Bluesky` 944K, `HttpLogs` 182K, `BGL` 4.75M), build BOTH:
- **`ASTRSC05-Legacy`** (`ValueEncoding::Legacy`)
- **`ASTRSC06-FastLanes`** (`ValueEncoding::FastLanes`)

Compare at **`1T` and `8T`**:
1. **Storage footprint** (`amax_mb` on disk: `ASTRSC05` vs `ASTRSC06`);
2. **Pure `Int64` Scan Floor** (`scan_ms` on `time_us` / `timestamp` — directly testing how much `FastLanes-1024` slashes Stage 15's `11.24 ms` (1T) / `2.53 ms` (8T) BGL scan floor!);
3. **End-to-End String Equality & Prefix Queries** (`WHERE did = ...`, `WHERE collection = ...`, `WHERE clientip LIKE ...`, `WHERE node = ...`, `WHERE component = ...`, `WHERE message LIKE ...`);
4. **End-to-End "Three Holy Grails Combined" (`ASTRSC06 FastLanes` + `TPDE-JIT` Compute)** on `BS1-PolyScore`, `HL1-SlaBilling`, `HL2-StatusRollup`, `BGL1-DecayScore`, `BGL3-HourRollup` comparing `ASTRSC05 + DF-Native` vs `ASTRSC06 + DF-Native` vs **`ASTRSC06 + TPDE-JIT`**!

- **Columns in `stage16-e2e-astrsc06.csv`**:
  `corpus,rows,query,threads,amax_v5_mb,amax_v6_mb,v5_native_ms,v6_native_ms,v6_jit_ms,v5_scan_ms,v6_scan_ms,scan_speedup,e2e_v6jit_vs_v5native,verified`

---

## 5. Verification Requirements

1. **`lsm-fastlanes` Exhaustive Unit & `proptest` Fuzz Suite**:
   - `proptest` (`>= 256` cases) testing arbitrary random byte slices, UTF-8 strings (empty, 1..12B inline, 13..500B long, repeated patterns, random incompressible bytes), `u32` arrays (0, 1, 1023, 1024, 1025, 4096, all-equal `bw=0`, full-32-bit `bw=32`), and `i64` arrays (monotonic timestamps, negative values, `i64::MIN`/`i64::MAX` extremes) across `FastLanesU32`, `FastLanesI64`, `FSST8`, `FSST12`, `GermanStringColumn`, `DictFsst12Column`, and `Fsst12PrefixColumn`.
2. **`cargo test --workspace`** passes 100% (all existing 195 tests + all new `lsm-fastlanes`, `lsm-engine`, `lsm-table`, and `stage16 --fixture` tests).
3. **`cargo clippy --workspace --all-targets -- -D warnings`** passes with 0 warnings.
4. **`RUSTFLAGS="-C target-cpu=native" cargo build --release -p lsm-schemaless-bench`** builds cleanly.
5. Do NOT touch `SPEC-STAGE15-LSM-SURVEY-ARENA-PART2.md` and do NOT run the full 5.87M-doc host benchmark inside Codex (run `--fixture` smoke test only; I will run the full host benchmark myself!).
