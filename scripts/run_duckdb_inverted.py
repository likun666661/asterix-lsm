#!/usr/bin/env python3
"""Verify and time Stage 4 on the cached, settled DuckDB database."""
import argparse
import csv
import json
import math
import platform
import re
import statistics
import time
from pathlib import Path

import duckdb

VERSION = "2.0.1"
REPEATS = 3
ASCII_UPPER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
ASCII_LOWER = "abcdefghijklmnopqrstuvwxyz"
PATH = "$.commit.record.text"
ENGINE = "DuckDB-2.0.1"
TIERS = ("single", "pair", "for_delta", "roaring")
METRICS = (
    "inline_hits", "for_delta_hits", "roaring_hits", "pst_bytes_read",
    "dict_bytes_read", "bitmap_rows_filtered", "primary_column_bytes_read",
    "raw_json_bytes_read", "primary_block_reads", "components_pruned", "components_total",
)


def token_predicate(term):
    """Match whole ASCII alphanumeric runs, with only ASCII case folding."""
    term = term.translate(str.maketrans(ASCII_UPPER, ASCII_LOWER))
    if not re.fullmatch(r"[a-z0-9]{2,64}", term):
        return "FALSE"
    value = "TRY_CAST(raw_json AS JSON)"
    text = (f"CASE WHEN json_type({value}, '{PATH}') = 'VARCHAR' "
            f"THEN json_extract_string({value}, '{PATH}') END")
    normalized = f"translate({text}, '{ASCII_UPPER}', '{ASCII_LOWER}')"
    return f"COALESCE(regexp_matches({normalized}, '(^|[^a-z0-9]){term}([^a-z0-9]|$)'), FALSE)"


def where(terms, any_term=False, min_time=None):
    separator = " OR " if any_term else " AND "
    clause = separator.join(map(token_predicate, terms))
    return clause if min_time is None else f"({clause}) AND time_us >= {int(min_time)}"


def stage4_fixture(path):
    records = [
        ("one", "create", 10, "RARETOKEN fox"),
        ("two", "create", 20, "rareToken fox caT"),
        ("three", "create", 30, "fox cat stale"),
        ("four", "create", 40, "fox cat deletedtoken"),
        ("three", "update", 50, "Dog KELVIN aé42 a " + "x" * 65 + " " + "z" * 64),
        ("four", "delete", 60, None),
        ("five", "create", 70, {"not": "text"}),
        ("six", "create", 80, "FoX_cat \t café aB123"),
    ]
    events = []
    queries = [
        ("inline", "has_token(raw_json, 'RARETOKEN')", ["RARETOKEN"], False, None),
        ("and", "has_token(raw_json, 'fox') AND has_token(raw_json, 'cat')",
         ["fox", "cat"], False, None),
        ("or", "has_token(raw_json, 'dog') OR has_token(raw_json, 'aB123')",
         ["dog", "aB123"], True, None),
        ("or_time", "(has_token(raw_json, 'cat') OR has_token(raw_json, 'dog')) AND time_us >= 40",
         ["cat", "dog"], True, 40),
        ("all_udf", "has_all_tokens(raw_json, ' cat Fox ')", ["cat", "Fox"], False, None),
        ("any_udf", "has_any_tokens(raw_json, '?? stale DOG')", ["??", "stale", "DOG"], True, None),
        ("no_unicode_casefold", "has_token(raw_json, 'kelvin')", ["kelvin"], False, None),
        ("unicode_separator", "has_token(raw_json, 'elvin')", ["elvin"], False, None),
        ("no_subwords", "has_token(raw_json, 'xxy') OR has_token(raw_json, 'xx')",
         ["xxy", "xx"], True, None),
        ("max_size", f"has_token(raw_json, '{'z' * 64}')", ["z" * 64], False, None),
        ("min_size", "has_token(raw_json, '42') OR has_token(raw_json, 'a')", ["42", "a"], True, None),
        ("deleted_or_updated", "has_token(raw_json, 'deletedtoken') OR has_token(raw_json, 'stale')",
         ["deletedtoken", "stale"], True, None),
        ("non_string", "has_token(raw_json, 'text')", ["text"], False, None),
    ]
    with duckdb.connect(config={"threads": 1}) as conn:
        conn.execute("CREATE TABLE bluesky (pk VARCHAR PRIMARY KEY, time_us BIGINT, raw_json VARCHAR)")
        for key, operation, stamp, value in records:
            did = "did:plc:fixture"
            pk = f"{did}/app.bsky.feed.post/{key}"
            raw = json.dumps({"commit": {"record": {"text": value}}})
            events.append(dict(pk=pk, did=did, collection="app.bsky.feed.post", kind="commit",
                               operation=operation, time_us=stamp, raw_json=raw))
            if operation == "delete":
                conn.execute("DELETE FROM bluesky WHERE pk = ?", [pk])
            else:
                conn.execute("INSERT OR REPLACE INTO bluesky VALUES (?, ?, ?)", [pk, stamp, raw])
        references = []
        for label, clause, terms, any_term, min_time in queries:
            predicate = where(terms, any_term, min_time)
            count, total = conn.execute(
                f"SELECT COUNT(*), SUM(LENGTH(raw_json)) FROM bluesky WHERE {predicate}"
            ).fetchone()
            keys = [row[0] for row in conn.execute(
                f"SELECT pk FROM bluesky WHERE {predicate} ORDER BY pk"
            ).fetchall()]
            references.append(dict(id=label, clause=clause, count=count, length_sum=total, keys=keys))
    write_json(path, dict(duckdb=VERSION, flush_after=4, events=events, queries=references))


def connect(root):
    return duckdb.connect(str(root / "duckdb-indexed-single.duckdb"),
                          read_only=True, config={"threads": 1})


def measure(root, rust, keys):
    with connect(root) as conn:
        version, threads, count = conn.execute(
            "SELECT version(), current_setting('threads'), COUNT(*) FROM bluesky"
        ).fetchone()
        if (version, threads, count) != (f"v{VERSION}", 1, rust["corpus"]["live_rows"]):
            raise ValueError(f"Unexpected DuckDB baseline: {version}, {threads} threads, {count} rows")
    results = []
    for query in rust["queries"]:
        ident = query["id"]
        clause = where(query["terms"], query["any"], query["min_time"])
        fields = "COUNT(*)" if query["count_only"] else "COUNT(*), AVG(LENGTH(raw_json))"
        sql = f"SELECT {fields} FROM bluesky WHERE {clause}"
        exact_sql = f"SELECT COUNT(*), SUM(LENGTH(raw_json)) FROM bluesky WHERE {clause}"
        expected = query["rows"], query["length_sum"]
        samples = []
        for _ in range(REPEATS):
            with connect(root) as conn:
                pair = []
                for phase in ("cold", "warm"):
                    started = time.perf_counter()
                    row = conn.execute(sql).fetchone()
                    elapsed = (time.perf_counter() - started) * 1000
                    pair.append((phase, row, elapsed))
                for phase, row, elapsed in pair:
                    exact = conn.execute(exact_sql).fetchone()
                    if (row[0] != expected[0] or exact != expected
                            or (len(row) == 2 and not math.isclose(
                                row[1], expected[1] / expected[0], rel_tol=0, abs_tol=1e-9))):
                        raise ValueError(f"{ident} {phase}: {row} / {exact}, expected {expected}")
                    samples.append(dict(phase=phase, sample=dict(
                        elapsed_ms=elapsed, rows=exact[0], length_sum=exact[1],
                        average=row[1] if len(row) == 2 else None, metrics={})))
        with connect(root) as conn:
            actual = [row[0] for row in conn.execute(
                f"SELECT pk FROM bluesky WHERE {clause} ORDER BY pk").fetchall()]
            if actual != keys[ident]:
                raise ValueError(f"{ident}: DuckDB row identities differ from the live model")
            plan = "\n".join(row[-1] for row in conn.execute(f"EXPLAIN ANALYZE {sql}").fetchall())
        print(f"Stage 4 {ENGINE} {ident}: {expected[0]} rows, sum {expected[1]}", flush=True)
        results.append(dict(engine=ENGINE, id=ident, samples=samples, plan=plan, sql=sql,
                            exact_sql=exact_sql))
    return results


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                         encoding="utf-8")
    temporary.replace(path)


def write_csv(path, header, rows):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    temporary.replace(path)


def ablation_csv(path, ablation):
    fields = ("components", "fst_bytes", "dct_bytes", "pst_bytes", "total_inv_bytes",
              "build_ms", "bits_per_posting")
    header = ["layout", "policy", *fields]
    for metric in ("terms", "postings", "bytes"):
        header.extend(f"tag_{tier}_{metric}" for tier in TIERS)
    for tier in TIERS:
        header.extend(f"df_{tier}_{field}" for field in ("samples", "cold_ns", "warm_ns"))
    rows = []
    for row in ablation:
        m = row["metrics"]
        rows.append([row["layout"], row["policy"], *(m[field] for field in fields),
                     *m["terms_by_tag"], *m["postings_by_tag"], *m["bytes_by_tag"],
                     *(lookup[field] for lookup in m["lookup_by_df"]
                       for field in ("samples", "cold_ns", "warm_ns"))])
    write_csv(path, header, rows)


def sql_csv(path, sql):
    expected = {}
    rows = []
    for run in sql:
        if [row["phase"] for row in run["samples"]] != ["cold", "warm"] * REPEATS:
            raise ValueError(f"Incomplete pairs for {run['engine']} {run['id']}")
        for index, row in enumerate(run["samples"]):
            sample = row["sample"]
            exact = sample["rows"], sample["length_sum"]
            if expected.setdefault(run["id"], exact) != exact:
                raise ValueError(f"Cross-engine mismatch for {run['engine']} {run['id']}")
            rows.append([run["engine"], run["id"], index // 2 + 1, row["phase"],
                         sample["elapsed_ms"], *exact, sample["average"],
                         *(sample["metrics"].get(name) for name in METRICS)])
    if len(rows) != 4 * 5 * REPEATS * 2:
        raise ValueError("Incomplete SQL comparison")
    write_csv(path, ("engine", "query", "pair", "phase", "elapsed_ms",
                     "row_count", "length_sum", "avg_length", *METRICS), rows)


def report(path, rust, duck):
    corpus = rust["corpus"]
    qmap = {run["id"]: run for run in duck}
    blocks = [
        "# Stage 4 Bluesky inverted index",
        "",
        f"Measured on {platform.platform()} with DataFusion target partitions and Tokio worker threads "
        f"both set to 1, and DuckDB {VERSION} with threads set to 1.",
        f"The cached snapshot contains {corpus['live_rows']:,} live rows after "
        f"{rust['events']:,} events, {rust['edits']:,} historical updates and {rust['deletes']:,} "
        f"historical deletes. The Rust snapshot matched every input row in `live-model.csv`.",
        "",
        "## Corpus",
        "",
        f"{corpus['tokenized_rows']:,} live rows contained at least one token. "
        f"There are {corpus['unique_terms']:,} unique terms and {corpus['postings']:,} distinct "
        "term–document pairs. Tokenization splits decoded JSON text at non-ASCII-alphanumeric bytes, "
        "lowercases only ASCII A–Z, and keeps whole runs of length 2–64.",
        "",
        "| Global document frequency | Terms | % of terms | Postings | % of postings |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for label, terms, postings in zip(("1", "2", "3–2,048", ">2,048"),
                                      corpus["terms_by_df"], corpus["postings_by_df"]):
        blocks.append(f"| {label} | {terms:,} | {100 * terms / corpus['unique_terms']:.3f}% | "
                      f"{postings:,} | {100 * postings / corpus['postings']:.3f}% |")
    blocks.extend([
        "",
        "## Codec and dictionary ablation",
        "",
        "All codecs index the same live physical ordinals in copies of the settled PAX SSTables. "
        "Byte totals include section metadata, checksums and frame directories. Build time includes "
        "live-row extraction, tokenization, durable sidecar writes and manifest publication.",
        "The lookup workload takes up to eight deterministic FNV-1a-ranked terms per local document "
        "frequency class per SSTable, selected from the hybrid index. All six configurations "
        "measure the same term/ordinal cases. First and immediately repeated lookups use an open "
        "reader with its FST resident. The OS page cache is shared across runs.",
        "",
        "| Layout | Policy | SSTables | FST B | DCT B | PST B | Total B | Build ms | Bits/posting |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for row in rust["ablation"]:
        m = row["metrics"]
        blocks.append(f"| {row['layout']} | {row['policy']} | {m['components']} | {m['fst_bytes']:,} | "
                      f"{m['dct_bytes']:,} | {m['pst_bytes']:,} | {m['total_inv_bytes']:,} | "
                      f"{m['build_ms']:.2f} | {m['bits_per_posting']:.2f} |")
    blocks.extend([
        "",
        "| Layout | Policy | df=1 ns | df=2 ns | df=3–2,048 ns | df>2,048 ns |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ])
    for row in rust["ablation"]:
        timings = [f"{bucket['cold_ns']:.0f} / {bucket['warm_ns']:.0f}"
                   for bucket in row["metrics"]["lookup_by_df"]]
        blocks.append(f"| {row['layout']} | {row['policy']} | " + " | ".join(timings) + " |")
    blocks.extend([
        "",
        "Lookup cells are mean first / repeat times. The ablation CSV includes sample counts "
        "and terms, postings and bytes per physical tag.",
        "",
        "## Full-text SQL",
        "",
        "FTQ1 uses the bytewise-first token with global df=2. FTQ2 uses the bytewise-first "
        "token with df=100–500, a FOR-Delta component and a recent match. FTQ3 uses the "
        "highest-frequency term with global df>5,000 and a Roaring component (bytewise tie-break). "
        "FTQ4 uses the first distinct medium token with a recent match that intersects FTQ3 "
        "inside a component where the two postings use FOR-Delta and Roaring. FTQ5 uses the two "
        "medium terms and the last 30 seconds relative to the native stream end.",
        "",
        "| Query | Tokens (global df) | Minimum time_us | Count | Exact length sum |",
        "| --- | --- | ---: | ---: | ---: |",
    ])
    for query in rust["queries"]:
        tokens = ", ".join(f"`{term}` ({df:,})" for term, df
                           in zip(query["terms"], query["document_frequencies"]))
        blocks.append(f"| {query['id']} | {tokens} | {query['min_time'] or '–'} | "
                      f"{query['rows']:,} | {query['length_sum']:,} |")
    if any(q["id"] == "FTQ3" and q["terms"] == ["edit"] for q in rust["queries"]):
        blocks.extend([
            "",
            "The dense term `edit` is present in the cached historical mutation marker "
            "`[jsonbench edit NNNNN]`. Its measured density reflects the replayed workload.",
        ])
    blocks.extend([
        "",
        "Each engine ran three cold/warm pairs per query, serially. Cold Rust samples start after "
        "clearing the engine block cache, with resident FST metadata and scan cache fill disabled. "
        "Cold DuckDB samples use a new read-only connection. Warm samples follow immediately. "
        "The OS page cache is shared. Timings include planning and result collection. "
        "Separate count-and-integer-sum queries validate every timed sample, including the count-only "
        "FTQ3. The sorted matching primary keys also agree with the live model for every engine and query.",
        "",
        "| Engine | Query | Median cold ms | Median warm ms | .pst B | Raw JSON B |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ])
    for run in rust["sql"] + duck:
        cold = statistics.median(r["sample"]["elapsed_ms"] for r in run["samples"] if r["phase"] == "cold")
        warm = statistics.median(r["sample"]["elapsed_ms"] for r in run["samples"] if r["phase"] == "warm")
        metrics = run["samples"][0]["sample"]["metrics"]
        blocks.append(f"| {run['engine']} | {run['id']} | {cold:.3f} | {warm:.3f} | "
                      f"{metrics.get('pst_bytes_read', '–')} | {metrics.get('raw_json_bytes_read', '–')} |")
    blocks.extend(["", "## SQL and execution plans", ""])
    for query in rust["queries"]:
        blocks.extend([f"### {query['id']}", "", "DataFusion", "", "```sql", query["sql"], "```",
                       "", "DuckDB", "", "```sql", qmap[query["id"]]["sql"], "```", ""])
        for run in [r for r in rust["sql"] + duck if r["id"] == query["id"]]:
            blocks.extend([f"<details><summary>{run['engine']} EXPLAIN ANALYZE</summary>", "",
                           "```text", run["plan"].rstrip(), "```", "", "</details>", ""])
    blocks.extend([
        "## Reproduction", "",
        "```sh",
        "cargo test --workspace",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo build --release -p lsm-jsonbench",
        "target/release/lsm-jsonbench run-inverted bench-data/jsonbench-run",
        "uv run --no-project --with duckdb==2.0.1 python scripts/run_duckdb_inverted.py bench-data/jsonbench-run",
        "```", "",
        "The cached run must contain the settled `lsm-htap-single` and "
        "`duckdb-indexed-single.duckdb` from the original native and churn CSV replay. "
        "Stage 4 copies the Rust snapshot and opens the DuckDB snapshot read-only. "
        "Use a fresh output directory for a rerun and pass the same path as `--work-dir` "
        "to the DuckDB script.", "",
    ])
    path.write_text("\n".join(blocks), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", nargs="?", type=Path)
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--docs-dir", type=Path, default=Path("docs"))
    parser.add_argument("--write-fixture", type=Path)
    args = parser.parse_args()
    if duckdb.__version__ != VERSION:
        raise RuntimeError(f"DuckDB {VERSION} required, found {duckdb.__version__}")
    if args.write_fixture:
        stage4_fixture(args.write_fixture)
        return
    if not args.run_dir:
        parser.error("run_dir is required for benchmarks")
    work = args.work_dir or args.run_dir / "stage4-inverted"
    rust = json.loads((work / "rust.json").read_text(encoding="utf-8"))
    keys = json.loads((work / "expected-keys.json").read_text(encoding="utf-8"))
    duck = measure(args.run_dir, rust, keys)
    write_json(work / "duckdb.json", duck)
    sql_csv(args.docs_dir / "stage4-inverted-sql.csv", rust["sql"] + duck)
    ablation_csv(args.docs_dir / "stage4-inverted-ablation.csv", rust["ablation"])
    report(args.docs_dir / "stage4-inverted-raw-report.md", rust, duck)


if __name__ == "__main__":
    main()
