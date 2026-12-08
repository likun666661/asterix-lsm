#!/usr/bin/env python3
"""Run the Stage 5.5 DuckDB series and publish the verified combined report."""

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import tempfile
import time
from collections import defaultdict
from pathlib import Path

import duckdb

from run_duckdb_logbench import (
    DUCK, PAIRS, TEMPERATURES, check_tokenizers, connect, ingest, query_sql, require,
    timed_query,
)

DIRECT = "asterix-lsm-DirectFst"
BLOCK = "asterix-lsm-BlockFst"
MULTI = "Tantivy-MultiSeg"
THREADS = (1, 2, 4, 8)
READ_QUERIES = ("BGL3", "BGL6", "BGL2")
INTRA_QUERIES = {"bgl": ("BGL3", "BGL4"), "http_logs": ("HTTP6",)}
APIS = ((DIRECT, "direct"), (DIRECT, "datafusion"), (MULTI, "searcher"), (DUCK, "sql"))
FIELDS = (
    "dataset", "engine", "api", "query", "mode", "threads", "pair",
    "temperature", "elapsed_ms", "rows", "sum",
)
METHOD = "prefilter-boundary"


def benchmark_duckdb(work, truth):
    results = []
    with tempfile.TemporaryDirectory(prefix="duckdb-concurrency-", dir=work) as scratch:
        for dataset, ids in INTRA_QUERIES.items():
            path, _, footprint = ingest(
                work, dataset, truth[dataset]["corpus"], Path(scratch) / f"{dataset}.duckdb",
            )
            time.sleep(3)
            for query, expected in truth[dataset]["queries"]:
                if query["id"] not in ids:
                    continue
                mode = "group-by" if query["group"] else "payload-agg"
                statement = query_sql(dataset, query, mode, METHOD)
                for threads in THREADS:
                    for pair in range(1, PAIRS + 1):
                        # The Stage 5 cold rule is a fresh connection. The warm
                        # query reuses it, including its DuckDB buffer cache.
                        with connect(path) as connection:
                            connection.execute(f"SET threads = {threads}")
                            require(connection.execute("SELECT current_setting('threads')").fetchone()
                                    == (threads,), "DuckDB thread setting mismatch")
                            for temperature in TEMPERATURES:
                                elapsed, rows, total, _ = timed_query(
                                    connection, statement, dataset, query, mode, expected,
                                )
                                results.append({
                                    "dataset": dataset, "engine": DUCK, "api": "sql",
                                    "query": query["id"], "mode": mode, "threads": threads, "pair": pair,
                                    "temperature": temperature, "elapsed_ms": elapsed,
                                    "rows": rows, "sum": total,
                                })
                    print(f"B {DUCK} {query['id']} {threads}T verified", flush=True)
            print(f"{dataset} {DUCK}: {footprint['components']} settled row groups", flush=True)
    return results


def read_csv(path, expected_fields=None):
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        if expected_fields is not None:
            require(tuple(reader.fieldnames) == expected_fields, f"unexpected header in {path}")
        return list(reader)


def replace_csv(path, samples):
    stream = tempfile.NamedTemporaryFile(
        mode="w", newline="", encoding="utf-8", dir=path.parent, delete=False,
    )
    temporary = Path(stream.name)
    try:
        with stream:
            writer = csv.DictWriter(stream, FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(samples)
        temporary.chmod(path.stat().st_mode & 0o777)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def suffix(output, name):
    return output / f"stage5-concurrency-{name}"


def validate(read, intra, mixed, truth, run):
    answers = {
        query["id"]: answer["total"]
        for spec in truth.values() for query, answer in spec["queries"]
    }
    remaining = {(engine, query, threads) for engine in (DIRECT, BLOCK, MULTI)
                 for query in READ_QUERIES for threads in THREADS}
    baseline = {(row["engine"], row["query"]): float(row["qps"])
                for row in read if int(row["threads"]) == 1}
    for row in read:
        engine, query = row["engine"], row["query"]
        remaining.remove((engine, query, int(row["threads"])))
        qps = float(row["qps"])
        require(row["dataset"] == "bgl" and row["mode"] == "payload-agg"
                and float(row["duration_s"]) == 5.0 and qps > 0
                and qps == int(row["total_queries"]) / 5.0
                and math.isclose(float(row["speedup_vs_1t"]), qps / baseline[engine, query])
                and 0 < float(row["p50_ms"]) <= float(row["p95_ms"]) <= float(row["p99_ms"]),
                f"invalid read scaling record {row}")
    require(not remaining, f"missing read scaling records {remaining}")

    remaining = {
        (dataset, engine, api, query, threads, pair, temp)
        for dataset, ids in INTRA_QUERIES.items() for query in ids for engine, api in APIS
        for threads in THREADS for pair in range(1, PAIRS + 1) for temp in TEMPERATURES
    }
    for row in intra:
        query = row["query"]
        key = (row["dataset"], row["engine"], row["api"], query, int(row["threads"]),
               int(row["pair"]), row["temperature"])
        remaining.remove(key)
        require((int(row["rows"]), int(row["sum"])) == (answers[query]["rows"], answers[query]["sum"])
                and row["mode"] == ("group-by" if query == "HTTP6" else "payload-agg")
                and math.isfinite(float(row["elapsed_ms"])) and float(row["elapsed_ms"]) > 0,
                f"invalid intra-query record {row}")
    require(not remaining, f"missing intra-query records {remaining}")

    verification = {(row["engine"], row["phase"]): row for row in run["mixed"]}
    remaining = {(engine, phase) for engine in (BLOCK, MULTI) for phase in ("read-only", "mixed-htap")}
    for row in mixed:
        key = (row["engine"], row["phase"])
        remaining.remove(key)
        record = verification[key]
        writing = row["phase"] == "mixed-htap"
        commits, rows = int(row["write_commits"]), int(row["write_rows"])
        low, high = int(row["bgl6_min_rows"]), int(row["bgl6_max_rows"])
        reads = int(row["read_total_queries"])
        require(int(row["reader_threads"]) == 4 and int(row["writer_threads"]) == int(writing)
                and float(row["duration_s"]) == 10.0 and rows == commits * 1_000
                and float(row["write_rows_per_s"]) == rows / 10.0
                and sum(record["measured_queries"]) == reads > 0 and float(row["read_qps"]) == reads / 10.0
                and record["starting_rows"] == truth["bgl"]["corpus"]["bulk_rows"]
                and record["final_rows"] == record["starting_rows"] + 1_000 * record["all_commits"]
                and record["all_commits"] >= commits
                and ((high > low and commits > 0 and record["bgl6_readers_with_growth"] > 0) if writing
                     else (high == low and commits == record["all_commits"] == 0))
                and all(0 < float(row[f"{query}_p50_ms"]) <= float(row[f"{query}_p95_ms"])
                        <= float(row[f"{query}_p99_ms"]) for query in ("bgl3", "bgl6"))
                and ((0 < float(row["write_p50_ms"]) <= float(row["write_p95_ms"])
                      <= float(row["write_p99_ms"])) if writing else
                     all(float(row[f"write_p{p}_ms"]) == 0 for p in (50, 95, 99))),
                f"invalid HTAP record {row}")
    require(not remaining, f"missing mixed records {remaining}")
    return answers


def write_report(path, work, source, read, intra, mixed, truth, run, answers):
    host_sample = (work / "concurrency" / "host-before-a.log").read_text(encoding="utf-8").splitlines()
    host = platform.platform()
    if platform.system() == "Darwin":
        def sysctl(key):
            return subprocess.check_output(["sysctl", "-n", key], text=True).strip()

        host = (f"{sysctl('machdep.cpu.brand_string')}, {sysctl('hw.perflevel0.physicalcpu')} performance cores, "
                f"{sysctl('hw.perflevel1.physicalcpu')} efficiency cores, {int(sysctl('hw.memsize')) / 2**30:.0f} GiB RAM, "
                f"{host}")
    lines = [
        "# Stage 5.5 multi-core scalability and mixed HTAP", "",
        f"Host was {host}. Rust ran Suites A, B and C serially, followed by DuckDB Suite B.",
        "",
        f"The host sample before Suite A was taken at {host_sample[0]}.",
    ]
    if len(host_sample) > 1:
        lines[-1] += " CPU usage was " + host_sample[-1].partition(": ")[2].strip().rstrip(".") + "."
    lines.extend(["", "## Datasets and query parity", ""])
    for dataset, spec in truth.items():
        lines.append(f"- {dataset} used {spec['corpus']['rows']:,} rows in the full snapshot.")
    for dataset in INTRA_QUERIES:
        for engine in (DIRECT, BLOCK):
            directory = work / "concurrency" / dataset / engine
            if directory.is_dir():
                count = sum(1 for _ in directory.glob("*.sst"))
                lines.append(f"- {dataset} {engine} had {count} settled SSTables.")
    for snapshot in run["snapshots"]:
        lines.append(f"- {snapshot['dataset']} {snapshot['engine']} had {snapshot['components']} settled segments.")
    for name in ("BGL.zip", "documents-181998.json.bz2"):
        with (source / name).open("rb") as stream:
            lines.append(f"- {name} SHA-256 `{hashlib.file_digest(stream, 'sha256').hexdigest()}`.")
    lines.extend(["", "| Query | Oracle rows | Oracle integer sum |",
                  "|---|---:|---:|"])
    for query in ("BGL2", "BGL3", "BGL4", "BGL6", "HTTP6"):
        total = answers[query]
        lines.append(f"| {query} | {total['rows']:,} | {total['sum']:,} |")
    lines.extend([
        "",
        f"Suite A verified every execution against the archive oracle, including "
        f"{sum(int(row['total_queries']) for row in read):,} timed queries. "
        f"Suite B verified all {len(intra)} timed answers, including each HTTP6 status bucket.",
        "",
        "## Suite A concurrent read QPS", "",
        "Cells show QPS (speedup over one reader). Every query used the BGL message-length aggregate.",
        "",
        "| Engine | Query | 1 reader | 2 readers | 4 readers | 8 readers |",
        "|---|---|---:|---:|---:|---:|",
    ])
    read_by = {(row["engine"], row["query"], int(row["threads"])): row for row in read}
    for engine in (DIRECT, BLOCK, MULTI):
        for query in READ_QUERIES:
            cells = []
            for threads in THREADS:
                row = read_by[engine, query, threads]
                cells.append(f"{float(row['qps']):,.1f} ({float(row['speedup_vs_1t']):.2f}×)")
            lines.append(f"| {engine} | {query} | " + " | ".join(cells) + " |")

    lines.extend(["", "## Suite B intra-query latency", "",
                  "Cells show cold / warm median milliseconds across three serial pairs. The final column "
                  "divides the one-thread warm median by the eight-thread warm median.", "",
                  "| Query | Engine | API | 1 thread | 2 threads | 4 threads | 8 threads | Warm 8T speedup |",
                  "|---|---|---|---:|---:|---:|---:|---:|"])
    timing = defaultdict(list)
    for row in intra:
        key = (row["query"], row["engine"], row["api"], int(row["threads"]), row["temperature"])
        timing[key].append(float(row["elapsed_ms"]))
    for query in ("BGL3", "BGL4", "HTTP6"):
        for engine, api in APIS:
            series = [[statistics.median(timing[query, engine, api, threads, temp]) for temp in TEMPERATURES]
                      for threads in THREADS]
            cells = " | ".join(f"{cold:.3f} / {warm:.3f}" for cold, warm in series)
            lines.append(f"| {query} | {engine} | {api} | {cells} | {series[0][1] / series[-1][1]:.2f}× |")

    lines.extend([
        "", "## Suite C mixed reads and durable writes", "",
        "| Engine | Phase | Read QPS | Measured commits | Durable rows/s | Commit p50 / p95 / p99 (ms) | "
        "BGL3 read p50 / p95 / p99 (ms) | BGL6 read p50 / p95 / p99 (ms) | BGL6 observed rows |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])

    def triple(row, key):
        return " / ".join(f"{float(row[f'{key}_p{p}_ms']):.3f}" for p in (50, 95, 99))

    mixed_by = {(row["engine"], row["phase"]): row for row in mixed}
    for row in mixed:
        lines.append(
            f"| {row['engine']} | {row['phase']} | {float(row['read_qps']):,.1f} | {int(row['write_commits']):,} "
            f"| {float(row['write_rows_per_s']):,.0f} | {triple(row, 'write') if int(row['writer_threads']) else '—'} "
            f"| {triple(row, 'bgl3')} | {triple(row, 'bgl6')} | {int(row['bgl6_min_rows']):,}–{int(row['bgl6_max_rows']):,} |"
        )
    lines.extend([
        "", "| Engine | Mixed / baseline read QPS | BGL3 p99 ratio | BGL6 p99 ratio |",
        "|---|---:|---:|---:|",
    ])
    for engine in (BLOCK, MULTI):
        baseline, writing = (mixed_by[engine, phase] for phase in ("read-only", "mixed-htap"))
        ratio = [float(writing[key]) / float(baseline[key]) for key in ("read_qps", "bgl3_p99_ms", "bgl6_p99_ms")]
        lines.append(f"| {engine} | {ratio[0]:.1%} | {ratio[1]:.2f}× | {ratio[2]:.2f}× |")
    lines.extend(["", "Each phase started from a fresh copy of the settled 4,697,963-row BGL bulk snapshot. "
                  "All four readers alternated BGL6 and BGL3. Each reader's counts for both queries stayed "
                  "monotonic, and its row counts and sums matched the set of complete durable batch prefixes. "
                  "Both engines reopened with the expected final corpus count and exact answers.", "",
                  "BGL6 matched zero rows in the bulk snapshot. Its mixed-phase latency includes "
                  "materializing the growing result set as well as concurrent read and write work.", "",
                  "| Engine | Phase | Measured BGL6 / BGL3 queries | Readers with BGL6 growth | "
                  "All acknowledged commits | Reopened rows |",
                  "|---|---|---:|---:|---:|---:|"])
    for row in run["mixed"]:
        bgl6, bgl3 = row["measured_queries"]
        lines.append(
            f"| {row['engine']} | {row['phase']} | {bgl6:,} / {bgl3:,} | {row['bgl6_readers_with_growth']}/4 "
            f"| {row['all_commits']:,} | {row['final_rows']:,} |"
        )
    lines.extend([
        "", "## Measurement protocol", "",
        "- Suite A primed the query cache and used 1 second of warmup before each 5-second window. "
        "Each reader used a single query thread. Tantivy readers took a Searcher from the shared IndexReader.",
        "- Suite B cleared the 256 MiB asterix-lsm decoded cache, built a fresh Tantivy IndexReader with "
        "100 DocStore blocks per segment, or opened a fresh DuckDB connection before each cold sample. "
        "The warm sample reused that state. The OS file cache stayed in place.",
        "- Direct queries fan out over SSTables with scoped threads. DataFusion exposes the same partition "
        "count to its SQL optimizer and runs on a matching Tokio pool. Timings include SQL planning. "
        "Tantivy schedules segment aggregation on its fixed-size search pool and runs inline at one thread. "
        "DuckDB explicitly sets and verifies its thread count and uses the Stage 5 prefilter-boundary predicate.",
        "- Suite C warmed all active workers for 1 second before each 10-second window. Each write included "
        "batch assembly and durable WAL sync on asterix-lsm or Tantivy commit followed by reader reload. "
        "The writer cycled the 50,000 real tail records with increasing row IDs and timestamps starting at "
        "1136390405. Asterix-lsm could publish via the active MemTable before SSTable flush. Tantivy retained "
        "background merges and stored the benchmark row IDs as a fast field in the mixed snapshots.",
        "- These are serial measurements on one host. Suite A and C each use one measured window per "
        "configuration. Suite B exposes the individual cold and warm timings for all three pairs.",
        "- Throughputs include operations that started and finished within the measured window. A query "
        "or commit spanning a boundary was still checked as applicable and could affect state. "
        "Latencies use nearest-rank percentiles of all included operations. Reported BGL6 extrema use the "
        "measured completions. Reopened counts include warmup and boundary commits.",
        "", "## Reproduction", "", "```sh",
        "cargo test --workspace",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo build --release -p lsm-logbench",
        "target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-concurrency-run",
        "# Wait briefly for host CPU activity to settle.",
        "target/release/lsm-logbench concurrency bench-data/stage5-concurrency-run",
        "uv run --with 'duckdb==2.0.1' scripts/run_duckdb_concurrency.py",
        "```", "",
        "[Read QPS](stage5-concurrency-read-qps.csv) · [Intra-query samples](stage5-concurrency-intra-query.csv) · "
        "[Mixed HTAP](stage5-concurrency-mixed-htap.csv)", "",
    ])
    path.write_text("\n".join(lines), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage5-concurrency-run"))
    parser.add_argument("--source", type=Path, default=Path("bench-data/logbench"))
    parser.add_argument("--output", type=Path, default=Path("docs"))
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"unexpected DuckDB version {duckdb.__version__}")
    check_tokenizers()
    truth = {
        dataset: json.loads((args.work / f"{dataset}-truth.json").read_text(encoding="utf-8"))
        for dataset in INTRA_QUERIES
    }
    run = json.loads((args.work / "concurrency" / "run.json").read_text(encoding="utf-8"))
    intra_path = suffix(args.output, "intra-query.csv")
    # Replace prior DuckDB rows when repeating a run, with one atomic CSV update.
    intra = [row for row in read_csv(intra_path, FIELDS) if row["engine"] != DUCK]
    read = read_csv(suffix(args.output, "read-qps.csv"))
    mixed = read_csv(suffix(args.output, "mixed-htap.csv"))
    intra.extend(benchmark_duckdb(args.work, truth))
    answers = validate(read, intra, mixed, truth, run)
    replace_csv(intra_path, intra)
    write_report(
        suffix(args.output, "raw-report.md"), args.work, args.source, read, intra, mixed, truth, run, answers,
    )
    print(f"Verified and published {len(read)} read series, {len(intra)} intra-query samples, and {len(mixed)} HTAP phases")


if __name__ == "__main__":
    main()
