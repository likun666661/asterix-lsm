#!/usr/bin/env python3
"""Verify JSONBench results and generate the comparison artifacts."""

import argparse
import csv
from fractions import Fraction
import hashlib
import itertools
import json
import math
from pathlib import Path
import platform
import statistics

ENGINES = ("duckdb-scan", "duckdb-indexed")
MODES = ("single", "microbatch")
QUERY_IDS = ("JQ1", "JQ2", "JQ3", "JQ4", "JQ5", "JQ6", "JQ6-json")
AVERAGE_COLUMNS = {"JQ3": 1, "JQ5": 2, "JQ6": 1, "JQ6-json": 1}


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def verify_lsm_live(root, expected):
    with (
        (root / "live-model.csv").open(newline="", encoding="utf-8") as model,
        (root / "lsm-live.csv").open(newline="", encoding="utf-8") as actual,
    ):
        count = 0
        for count, (a, b) in enumerate(itertools.zip_longest(csv.reader(model), csv.reader(actual)), 1):
            require(a == b, f"LSM live row {count - 1} differs from the model")
    require(count - 1 == expected, f"LSM verified {count - 1} rows, expected {expected}")


def verify_query(query):
    query_id = query["id"]
    for state in ("cold", "warm"):
        samples = query[f"{state}_ms"]
        require(len(samples) == 3 and all(math.isfinite(ms) and ms > 0 for ms in samples),
                f"{query_id}: invalid {state} samples")
    avg = AVERAGE_COLUMNS.get(query_id)
    if avg is None:
        require(query["rows"] == query["exact_rows"], f"{query_id}: integer results differ")
        return
    for result, exact in itertools.zip_longest(query["rows"], query["exact_rows"]):
        require(result is not None and exact is not None, f"{query_id}: missing average row")
        require(result[:avg] == exact[:avg] and result[avg + 1:] == exact[avg + 1:],
                f"{query_id}: non-average columns differ")
        count, total = exact[avg - 1], exact[avg]
        require(isinstance(count, int) and (count == 0 or isinstance(total, int)),
                f"{query_id}: missing integral count or sum")
        expected = None if count == 0 else float(Fraction(total, count))
        require(result[avg] == expected, f"{query_id}: average differs from exact sum/count")


def verify(root):
    manifest = read_json(root / "manifest.json")
    require(manifest["events"] == 1_000_000, "expected one million native events")
    require(sum(manifest["native_operations"].values()) == 1_000_000, "native event counts differ")
    require(manifest["historical_edits"] + manifest["historical_deletes"] == 50_000,
            "expected 50,000 historical mutations")
    lsm = read_json(root / "lsm-results.json")
    verify_lsm_live(root, manifest["live"])
    duck = [read_json(root / f"{engine}-{mode}.json") for engine in ENGINES for mode in MODES]
    reference = {query["id"]: query for query in lsm["queries"]}
    for run in [lsm, *duck]:
        label = f"{run['engine']} {run['mutations'][0]['mode']}"
        require(run["native"]["operations"] == 1_000_000, f"{label}: incomplete replay")
        require(run["mutations"][0]["operations"] == 50_000, f"{label}: incomplete churn")
        require(run["live"] == manifest["live"], f"{label}: live row count differs")
        require(tuple(query["id"] for query in run["queries"]) == QUERY_IDS,
                f"{label}: query suite differs")
        for query in run["queries"]:
            query_id = query["id"]
            verify_query(query)
            for key in ("rows", "exact_rows"):
                require(query[key] == reference[query_id][key], f"{label}: {query_id} {key} differ")
    for run, (engine, mode) in zip(duck, itertools.product(ENGINES, MODES)):
        require(run["engine"] == engine and run["mutations"][0]["mode"] == mode,
                f"unexpected DuckDB run identity for {engine} {mode}")
        require(run["sql_engine"] == "DuckDB v2.0.1", f"unexpected DuckDB version {run['sql_engine']}")
    require(reference["JQ4"]["rows"] == [[manifest["target_count"]]], "target DID count differs")
    require(reference["JQ4"]["cold_primary_block_reads"] == [0, 0, 0], "JQ4 read primary blocks")
    return manifest, lsm, duck


def native_total(native):
    return native["ingest_ms"] + native["drain_ms"]


def ops_per_sec(ops, elapsed_ms):
    return ops * 1_000 / elapsed_ms


def median(query, state):
    return statistics.median(query[f"{state}_ms"])


def write_engine_csv(path, runs):
    fields = (
        "engine", "sql_engine", "mode", "metric", "query", "cache", "operations",
        "elapsed_ms", "ops_per_sec", "disk_bytes", "transaction_size",
        "p50_ms", "p99_ms", "rep1_ms", "rep2_ms", "rep3_ms", "primary_block_reads",
        "results_json", "exact_results_json",
    )
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fields, lineterminator="\n")
        writer.writeheader()
        seen = set()
        for run in runs:
            engine = run["engine"]
            identity = {"engine": engine, "sql_engine": run["sql_engine"]}
            native = run["native"]
            if engine not in seen:
                seen.add(engine)
                for metric, elapsed in (
                    ("native_ingest", native["ingest_ms"]),
                    ("native_drain", native["drain_ms"]),
                    ("native_total", native_total(native)),
                ):
                    writer.writerow(dict(
                        identity, metric=metric, operations=native["operations"], elapsed_ms=f"{elapsed:.6f}",
                        ops_per_sec=f"{ops_per_sec(native['operations'], elapsed):.6f}" if metric != "native_drain" else "",
                        disk_bytes=native["size_bytes"] if metric == "native_total" else "",
                    ))
            for mutation in run["mutations"]:
                writer.writerow(dict(
                    identity, metric="historical", mode=mutation["mode"],
                    operations=mutation["operations"], elapsed_ms=f"{mutation['elapsed_ms']:.6f}",
                    ops_per_sec=f"{ops_per_sec(mutation['operations'], mutation['elapsed_ms']):.6f}",
                    disk_bytes=mutation["size_bytes"], transaction_size=mutation["transaction_size"],
                    p50_ms=f"{mutation['p50_ms']:.6f}", p99_ms=f"{mutation['p99_ms']:.6f}",
                ))
                writer.writerow(dict(
                    identity, metric="historical_checkpoint", mode=mutation["mode"],
                    elapsed_ms=f"{mutation['checkpoint_ms']:.6f}",
                ))
            for query in run["queries"]:
                for state in ("cold", "warm"):
                    samples = query[f"{state}_ms"]
                    writer.writerow(dict(
                        identity, metric="query", mode=run["mutations"][0]["mode"], query=query["id"],
                        cache=state, elapsed_ms=f"{median(query, state):.6f}",
                        **{f"rep{i}_ms": f"{value:.6f}" for i, value in enumerate(samples, 1)},
                        primary_block_reads=json.dumps(query["cold_primary_block_reads"])
                        if state == "cold" and "cold_primary_block_reads" in query else "",
                        results_json=json.dumps(query["rows"], ensure_ascii=False),
                        exact_results_json=json.dumps(query["exact_rows"], ensure_ascii=False),
                    ))


def write_comparison(path, lsm, duck):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow((
            "query", "cache", "duckdb_engine", "duckdb_mutation_mode", "lsm_median_ms",
            "duckdb_median_ms", "duckdb_over_lsm", "result_rows", "exact_match",
        ))
        for lsm_query in lsm["queries"]:
            for state in ("cold", "warm"):
                lsm_ms = median(lsm_query, state)
                for run in duck:
                    query = next(query for query in run["queries"] if query["id"] == lsm_query["id"])
                    duck_ms = median(query, state)
                    writer.writerow((
                        query["id"], state, run["engine"], run["mutations"][0]["mode"],
                        f"{lsm_ms:.6f}", f"{duck_ms:.6f}", f"{duck_ms / lsm_ms:.6f}",
                        len(query["rows"]), "true",
                    ))


def mb(size):
    return size / 1_000_000


def report(root, output, source, manifest, lsm, duck):
    runs = [lsm, *duck]
    host_file = root / "host.txt"
    host = host_file.read_text().strip() if host_file.exists() else f"{platform.platform()}. Host load was unrecorded."
    bitmap = lsm["bitmap_churn"]
    counts = ", ".join(f"{name} {count:,}" for name, count in manifest["native_operations"].items())
    lines = [
        "# Bluesky 1M JSONBench raw report",
        "",
        f"All seven queries matched exactly across asterix-lsm + {lsm['sql_engine']} and all four "
        f"{duck[0]['sql_engine']} variants. The ordered live model matched every field of "
        f"**{manifest['live']:,} rows** in every final database. Each timed cold and warm repetition "
        "also matched its engine’s reference result. For every average, the suite separately checked "
        "the exact integer length sum and denominator and required the reported float to equal "
        "their correctly rounded ratio.",
        "",
        "## Workload and environment",
        "",
        f"- **Host** — {host}",
        "- **Input** — [ClickHouse JSONBench `bluesky/file_0001.json.gz`](https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz).",
        f"- **Compressed source SHA-256** — `{digest(source)}`.",
        f"- **Native CSV SHA-256** — `{digest(root / 'native.csv')}`. "
        f"**Churn CSV SHA-256** — `{digest(root / 'churn.csv')}`.",
        f"- **Native replay** — {manifest['events']:,} events and {manifest['raw_bytes']:,} raw bytes. "
        "Events were stably ordered by microsecond timestamp with original file order breaking ties "
        f"({manifest['timestamp_inversions']:,} adjacent timestamp inversions in the file). "
        f"Timestamps spanned {manifest['native_min_us']}–{manifest['native_max_us']}. Event counts were "
        f"{counts}. {manifest['native_updates_deletes_after_create']:,} native updates/deletes "
        f"named a key created earlier in the stream, and {manifest['native_updates_deletes_on_live_key']:,} "
        f"found a live key at replay time. Native replay left {manifest['native_live']:,} live keys.",
        f"- **Historical churn** — {manifest['historical_edits']:,} post/profile edits and "
        f"{manifest['historical_deletes']:,} post/like deletes selected without replacement from live "
        "keys created in the first 500,000 timestamp-ordered events. Both edit payloads and timestamps "
        "were updated. JQ5 and JQ6 use 30-second windows anchored to the native source timestamps.",
        f"- **Selective DID** — `{manifest['target_did']}` with {manifest['target_count']:,} final rows. "
        "Selection minimized distance from 150 live rows and broke ties lexicographically.",
        "- **Ingestion** — all variants load the same parsed CSV and retain original JSON for native "
        "rows. LSM applies each event with a buffered WAL and waits for flush and eligible compactions. "
        "DuckDB stages the CSV and applies 50,000 events per transaction. Each key’s events execute in "
        "order in separate MERGE waves, including deletes. DuckDB groups independent keys in each wave. "
        "The indexed variant maintains primary-key and DID ART indexes during replay. "
        "The DuckDB databases use the v2.0.0 storage format.",
        "- **Online acknowledgements** — LSM syncs each per-tree WAL write and recovers the secondary "
        "trees from primary on reopen. DuckDB commits each row or each 1,000-row micro-batch. The scan "
        "variant uses UPDATE for edits of known existing keys. The indexed variant uses INSERT OR "
        "REPLACE. Both DuckDB modes start from independent copies of the same native database for their "
        "engine configuration. Checkpoint times are separate from acknowledgment throughput. Micro-batch "
        "percentiles are end-to-end transaction latencies for 1,000 operations.",
        "- **SQL timing** — one query at a time, one DataFusion target partition and one DuckDB "
        "thread. Each query runs three cold/warm pairs. LSM clears its decoded block caches, and DuckDB "
        "reopens its database to reset internal buffers and ART cache. Each warm run immediately follows "
        "its cold run. Filesystem caches remain available in all runs. Times include SQL planning, "
        "execution, and consuming the result. EXPLAIN ANALYZE and full state comparison ran "
        "outside the timed query samples. Sizes are logical file bytes after flush/checkpoint, in decimal MB.",
        "- **SQL variants** — `collection ASC` breaks aggregate count ties. JQ6 keeps the specified "
        "collection/time query. `JQ6-json` adds nested `commit.record.text` extraction and a nonempty "
        "filter, using the DataFusion UDF and DuckDB native JSON extraction respectively.",
        "",
        "## Native 1M replay",
        "",
        "| Engine | Ingest s | Drain s | Total s | Events/s including drain | Disk MB |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for run in [lsm, duck[0], duck[2]]:
        native = run["native"]
        total = native_total(native)
        lines.append(f"| {run['engine']} | {native['ingest_ms'] / 1000:.3f} | {native['drain_ms'] / 1000:.3f} "
                     f"| {total / 1000:.3f} | {ops_per_sec(native['operations'], total):,.0f} | {mb(native['size_bytes']):.2f} |")
    lines += [
        "",
        "## Historical 50k mutations",
        "",
        "| Engine | Ops/transaction | Total s | Ops/s | p50 ms | p99 ms | Checkpoint s | Disk MB |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for run in runs:
        mutation = run["mutations"][0]
        lines.append(f"| {run['engine']} | {mutation['transaction_size']:,} | {mutation['elapsed_ms'] / 1000:.3f} "
                     f"| {ops_per_sec(mutation['operations'], mutation['elapsed_ms']):,.0f} "
                     f"| {mutation['p50_ms']:.3f} | {mutation['p99_ms']:.3f} | {mutation['checkpoint_ms'] / 1000:.3f} "
                     f"| {mb(mutation['size_bytes']):.2f} |")
    lines += [
        "",
        f"LSM marked {bitmap['disk_entries_invalidated']:,} old disk entries in mutable bitmaps during "
        f"churn. {bitmap['side_mutations']:,} marks were queued against active compactions and "
        f"{bitmap['side_transfers']:,} were transferred to output bitmaps.",
        "",
        "## Query medians",
        "",
        "Each cell is cold / warm latency in milliseconds. The engine CSVs retain all six samples.",
        "",
        "| Query | LSM single | DuckDB scan single | DuckDB scan 1k | DuckDB indexed single | DuckDB indexed 1k |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for i, query_id in enumerate(QUERY_IDS):
        cells = [f"{median(run['queries'][i], 'cold'):.3f} / {median(run['queries'][i], 'warm'):.3f}" for run in runs]
        lines.append(f"| {query_id} | " + " | ".join(cells) + " |")
    queries = {query["id"]: query for query in lsm["queries"]}
    reads = {name: int(statistics.median(queries[name]["cold_primary_block_reads"]))
             for name in ("JQ1", "JQ3", "JQ5", "JQ6")}
    lines += [
        "",
        "JQ4 read **zero LSM primary blocks** in all three cold samples. "
        f"Median cold primary block reads were {reads['JQ3']:,} for JQ3, {reads['JQ5']:,} for "
        f"JQ5 and {reads['JQ6']:,} for JQ6. The full JQ1 scan read {reads['JQ1']:,} blocks.",
    ]
    if all("Index Scan" in query["plan"]
           for run in duck if run["engine"] == "duckdb-indexed"
           for query in run["queries"] if query["id"] in ("JQ3", "JQ4")):
        lines.append("DuckDB used the DID ART index for JQ3 and JQ4 under both indexed mutation modes.")
    lines += ["", "## SQL and exact result rows", ""]
    for sql, query in zip(manifest["queries"], lsm["queries"]):
        lines += [
            f"### {sql['id']}", "", "```sql", sql["sql"], "```", "", "```json",
            json.dumps(query["rows"], ensure_ascii=False), "```", "",
        ]
        if query["id"] in AVERAGE_COLUMNS:
            lines += [
                "The verification projection replaces the average with its integer sum.", "",
                "```json", json.dumps(query["exact_rows"], ensure_ascii=False), "```", "",
            ]
    lines += ["## EXPLAIN ANALYZE", ""]
    for run in runs:
        lines += [f"### {run['engine']} · {run['mutations'][0]['mode']}", ""]
        for query in run["queries"]:
            plan = [line.rstrip() for line in query["plan"].strip("\n").splitlines()]
            lines += ["<details>", f"<summary>{query['id']}</summary>", "", "```text", *plan, "```", "", "</details>", ""]
    lines += [
        "## Reproduce",
        "",
        "```sh",
        'export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"',
        "cargo test --workspace",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo build --release -p lsm-jsonbench",
        "target/release/lsm-jsonbench prepare bench-data/bluesky_file_0001.json.gz bench-data/jsonbench-run",
        "target/release/lsm-jsonbench run bench-data/jsonbench-run",
        "uv run --with 'duckdb==2.0.1' scripts/run_duckdb_jsonbench.py",
        "uv run python3 scripts/report_jsonbench.py",
        "```",
        "",
    ]
    output.write_text("\n".join(lines), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, default=Path("bench-data/jsonbench-run"))
    parser.add_argument("--source", type=Path, default=Path("bench-data/bluesky_file_0001.json.gz"))
    parser.add_argument("--output-dir", type=Path, default=Path("docs"))
    args = parser.parse_args()
    manifest, lsm, duck = verify(args.run_dir)
    write_engine_csv(args.output_dir / "jsonbench-lsm.csv", [lsm])
    write_engine_csv(args.output_dir / "jsonbench-duckdb.csv", duck)
    write_comparison(args.output_dir / "jsonbench-comparison.csv", lsm, duck)
    report(args.run_dir, args.output_dir / "jsonbench-raw-report.md", args.source, manifest, lsm, duck)
    print(f"Verified {manifest['live']:,} live rows and {len(QUERY_IDS)} queries across all five runs")


if __name__ == "__main__":
    main()
