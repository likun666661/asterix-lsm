# SPEC: Stage 6.8 — Single-Stream Array-Delimiter-Level (`AD`) Encoding for Nested Arrays (Alkowaileet & Carey PVLDB 2022, §3.1)

## 1. Objective
Implement Alkowaileet & Carey's signature §3.1 structural encoding innovation — **eliminating both the `repetition` stream and the `coordinates` stream for repeated columns (`depth >= 1`) by collapsing them into a single RLE+LZ4 `Array-Delimiter-Level (AD)` stream** — inside `crates/lsm-engine/src/schemaless/`, with **zero new external dependencies** and **full backward read compatibility for `ASTRSC01`, `ASTRSC02`, and `ASTRSC03`**.

## 2. Mathematical Design (`codec.rs`, `format.rs`)

### 2.1 Generalized Lossless `AD` Single-Stream Automaton (Depth $d = \text{max\_rep} \ge 1$)
Previously, every repeated column (`depth >= 1`) wrote **three** separate LZ4-framed structural streams per page: `definition` + `repetition` + `coordinates` (varint per element).
With Alkowaileet §3.1 **`Array-Delimiter-Level (AD)`**, we replace all three with **ONE single RLE + LZ4 `ad_levels` stream** using symbols `0 ..= d + 1` (valid for all `1 <= d <= 128`, matching our `MAX_DEPTH = 128` JSON nesting limit):

- **`sym == 0`**: **End of row / outermost array (`AD = 0`)**. Terminates the current row and resets `coords = [0; d]`. Every row `0..rows` terminates with exactly one `0` (whether empty or populated), so `total_zeros == rows` is a strict corruption check!
  - **O(1) RLE run skip**: A run `(0, k)` closes the current row (if already started) and skips the remaining `k - 1` (or `k`) consecutive empty rows in `O(1)`.
- **`1 <= sym < d`**: **Inner array delimiter at axis `axis = (sym - 1) as usize`**. Advances `coords[axis] = coords[axis].checked_add(run_len)` and zeroes `coords[axis + 1..]` in **`O(1)`**!
- **`sym == d`**: **Innermost hole / absent array element** (handles sparse objects inside arrays and Union array elements without any separate `coordinates` stream!). Advances `coords[d - 1] = coords[d - 1].checked_add(run_len)` in **`O(1)`**!
- **`sym == d + 1`**: **Present value(s)**. Emits `run_len` consecutive values from the `values` stream at `(c_0, ..., c_{d-1}), (c_0, ..., c_{d-1} + 1), ...`, advancing `coords[d - 1] += run_len`!

**Example check (`d = 2`, e.g., `facets[].features[].$type`)**:
- Empty row: `[0]`
- `[(0,0): "PC"]`: `[3, 0]`
- `[(0,0): "PC", (0,1): "PS4", (1,0): "PS4"]`: `[3, 3, 1, 3, 0]` (Notice `[3, 3]` is ONE RLE run `(3, 2)`!)
- Sparse hole `[(0,2): "A", (2,1): "B"]`: `[2, 2, 3, 1, 1, 2, 3, 0]` -> `100%` lossless even across arbitrary sparse holes & Union variants!
- Dense 1,000-element 1D array: `[(2, 1000), (0, 1)]` = **4 bytes raw** instead of 1,000 varint coordinates (~1,872 bytes)!

### 2.2 Format Versioning & Clean A/B Ablation Support
- Freeze a compact **`ASTRSC03`** fixture in `crates/lsm-engine/src/schemaless/fixtures/astrsc03.amax` (covering repeated 1D/2D arrays + sparse holes + Unions + `KeySeqBlock`!) BEFORE changing the writer default.
- Introduce **`ASTRSC04`** as the new default writer magic (keeping `Table::open` seamlessly reading **`ASTRSC01`, `ASTRSC02`, `ASTRSC03`, and `ASTRSC04`**!).
  - In `ASTRSC04`, every repeated column (`max_rep >= 1`) uses the single-stream **`AD`** encoding (zero `repetition` stream, zero `coordinates` stream!); flat columns (`max_rep == 0`) remain unchanged.
  - Expose an optional `LevelEncoding` knob on `TableOptions` (or bench/test helper: `ArrayDelimiter` default for `ASTRSC04` vs legacy `RepCoords` writing `ASTRSC03`) so we can run **strict same-session A/B ablations** comparing `3-stream Def+Rep+Coords (ASTRSC03)` vs `1-stream AD (ASTRSC04)`!
- **Fast Vectorized Decode for `AD`**:
  - When decoding an `AD` repeated page into `TypedColumn`:
    - Reconstruct `offsets: Vec<u32>` and `coordinates: Vec<u32>` in a tight single pass over `RunReader` with `O(1)` RLE skips for empty rows, inner delimiters, and holes, and tight inner loop for `(d + 1, run_len)` present runs!
    - Enforce `total_zeros == rows` and `emitted_values == values.len()` and `u32` checked-add overflow checks against malformed/corrupt streams!

## 3. Anti-Slop Verification Gates
Add/extend tests in `crates/lsm-engine/src/schemaless/tests.rs`:
1. **`AD` Exhaustive Edge-Case & 500-Case `proptest` Round-Trip**:
   - Explicitly test 1D, 2D, and 3D nested arrays, empty arrays `[]`, nested empty arrays `[[], [[]], []]`, huge sparse gaps (e.g., index `0` and index `100_000` in a Union array — verifying O(1) RLE encoding uses `< 64 bytes` and zero OOM!), mixed `Union(Object, Str)` inside arrays, and all 500 `proptest` heterogeneous random JSON cases -> 100% `JsonValue::semantic_eq`!
2. **Corrupt `AD` Stream Rejection Tests**:
   - Verify malformed `AD` streams (missing trailing `0`, wrong `total_zeros != rows`, invalid symbol `> d + 1`, `u32` coordinate overflow from adversarial RLE run) return `Err(Error::Corrupt(...))` without panicking or allocating huge memory!
3. **4-Generation Backward Compatibility Test (`ASTRSC01`, `ASTRSC02`, `ASTRSC03`, `ASTRSC04`)**:
   - Verify frozen `astrsc01.amax`, `astrsc02.amax`, AND `astrsc03.amax` fixtures all pass `Table::open`, `lookup_key`, `get_document`, vectorized queries, and compaction/migration to `ASTRSC04`!

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
Run **two same-session A/B benchmarks** comparing **`ASTRSC03` (3-stream `Def+Rep+Coords`)** vs **`ASTRSC04` (1-stream Alkowaileet §3.1 `AD`)**:

1. **Exp A — Real Bluesky 1M (`943,687` live docs, `max_leaf_rows = 4,096` and `15,000`)**:
   - Measure total file bytes, **repeated-column total wire bytes & raw bytes** (isolating all columns with `max_rep >= 1`, including `langs[]` and `facets[].features[].$type`!), full `943,687`-doc `semantic_eq` verification, and **`SQ1`–`SQ7` cold/warm medians** (3 pairs, single-threaded, 100% exact parity — paying special attention to repeated-column queries `SQ4` and `SQ6`!).
2. **Exp B — Nested-Array Intensive Benchmark (Alkowaileet §6 `sensors`/`wos`-style multi-level arrays)**:
   - Deterministic synthetic dataset of **`50,000` documents** with realistic multi-level nested arrays (modeled after Alkowaileet Fig. 3 & `sensors`/`wos`):
     - 1D dense array: `readings[]` (`32` integers/doc = `1.6M` elements),
     - 2D nested array of objects: `games[].consoles[]` (`4` games × `3` consoles = `12` strings/doc, plus optional `games[].title` with 25% sparse holes!),
     - 3D nested array: `matrix[][][]` (`2 × 2 × 4` ints/doc = `16` elements/doc).
   - Compare **`ASTRSC03` (3-stream `Def+Rep+Coords`)** vs **`ASTRSC04` (1-stream `AD`)** on:
     - Repeated-column wire bytes & raw structural bytes (before LZ4 & after LZ4) and total file MB;
     - Flush build time;
     - Cold & warm vectorized scan latency across 1D (`readings[]`), 2D (`games[].consoles[]`, `games[].title` with holes), and 3D (`matrix[][][]`) projections + full `50,000`-doc `semantic_eq` verification!

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.8-ad-bluesky.csv`
- `docs/stage6.8-ad-nested-arrays.csv`
- `docs/stage6.8-array-delimiter-raw-report.md`

Ensure `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings, verify `crates/lsm-engine/Cargo.toml` and `Cargo.lock` have zero new dependencies, clean up temporary work dirs under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
