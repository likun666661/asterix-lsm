#!/usr/bin/env python3
"""Benchmark DuckDB 2.0.1 and publish the verified Stage 6.15 comparison."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import math
import os
from pathlib import Path
import platform
import statistics
import tempfile
import threading
import time

import duckdb


CLIENTS = (1, 4, 8)
SECONDS = 5.0
LAYOUTS = ("Struct", "JSON")
DF = "ASTRSC05-15K + DataFusion 56.0"
DATAFUSION = ("DataFusion-56-SQL", "DataFusion-56-Prepared")
DUCK = tuple(f"DuckDB-2.0.1-{layout}" for layout in LAYOUTS)
QUERIES = {
    "bluesky": ("SQ1", "SQ3", "SQ6", "SQ7", "SQ8"),
    "http_logs": ("HQ1", "HQ3", "HQ4"),
    "bgl": ("BQ1", "BQ3", "BQ4"),
}
CORPUS_COUNTS = {"bluesky": 943687, "http_logs": 2708746, "bgl": 4747963}
RELATIONAL = {"RQ1": "bluesky", "RQ2": "bluesky", "RQ3": "http_logs", "RQ4": "bgl"}
QPS_FILE = "stage6.15-sql-concurrent-qps.csv"
REL_FILE = "stage6.15-relational-sql.csv"
LIVE_FILE = "stage6.15-live-htap-sql.csv"
REPORT = "stage6.15-full-sql-htap-raw-report.md"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def latest(work, stage):
    name = (work / f"{stage}-latest").read_text().strip()
    require(name.startswith(f"{stage}-") and name.removeprefix(f"{stage}-").isdecimal(),
            f"invalid {stage} run pointer")
    return work / name


def duck_path(work, corpus, layout):
    if corpus == "bluesky":
        previous = latest(work, "stage612")
        filename = f"{layout}-8t.duckdb"
    else:
        previous = latest(work, "stage613")
        filename = f"{corpus}-DuckDB-2.0.1-{layout}.duckdb"
    matches = sorted(previous.glob(f"duckdb-*/{filename}"))
    require(matches, f"no settled DuckDB {layout} for {corpus}; run the Stage 6.12/6.13 DuckDB driver")
    return matches[-1]


def exact(actual, expected, label):
    actual = [list(row) for row in actual]
    require(actual == expected, f"{label}: exact result mismatch\nexpected {expected!r}\nactual {actual!r}")
    return actual


def relational(path, query, corpus, layout, sql, expected):
    engine = f"DuckDB-2.0.1-{layout}"
    label = f"{engine} {query}"
    rows = []
    for threads in CLIENTS:
        for pair in (1, 2, 3):
            with duckdb.connect(str(path), read_only=True, config={"threads": threads}) as db:
                for cache in ("cold", "warm"):
                    start = time.perf_counter()
                    actual = db.execute(sql).fetchall()
                    elapsed_ms = (time.perf_counter() - start) * 1000
                    exact(actual, expected, f"{label} {threads}T pair {pair} {cache}")
                    rows.append(dict(
                        corpus=corpus, engine=engine, query=query, threads=threads, pair=pair,
                        cache=cache, elapsed_ms=elapsed_ms,
                        exact_result_json=json.dumps(expected, ensure_ascii=False, separators=(",", ":")),
                    ))
    print(f"{label}: all 18 exact results verified", flush=True)
    return rows


def serving(path, layout, sql, expected):
    engine = f"DuckDB-2.0.1-{layout}"
    rows = []
    baseline = None
    for readers in CLIENTS:
        deadline = 0.0

        def arm():
            nonlocal deadline
            deadline = time.perf_counter() + SECONDS

        gate = threading.Barrier(readers, action=arm)

        def client(_):
            samples = []
            try:
                with duckdb.connect(str(path), read_only=True, config={"threads": 1}) as db:
                    exact(db.execute(sql).fetchall(), expected, f"{engine} SQ8 warmup")
                    gate.wait()
                    while time.perf_counter() < deadline:
                        start = time.perf_counter()
                        result = db.execute(sql).fetchall()
                        end = time.perf_counter()
                        exact(result, expected, f"{engine} SQ8")
                        if end <= deadline:
                            samples.append((end - start) * 1000)
            except BaseException:
                gate.abort()
                raise
            return samples

        with ThreadPoolExecutor(max_workers=readers) as pool:
            timings = sorted(ms for samples in pool.map(client, range(readers)) for ms in samples)
        require(timings, f"{engine} SQ8 had no {readers}-client completions")
        qps = len(timings) / SECONDS
        if readers == 1:
            baseline = qps
        rows.append(dict(
            corpus="bluesky", engine=engine, query="SQ8", readers=readers, duration_s=SECONDS,
            requests=len(timings), qps=qps, speedup_vs_1t=qps / baseline,
            **{f"p{p}_ms": timings[math.ceil(len(timings) * p / 100) - 1] for p in (50, 95, 99)},
            method=f"sql-{layout.lower()}", source="6.15",
        ))
    print(f"{engine} SQ8: all serving windows verified", flush=True)
    return rows


def reused_qps(docs):
    for stage, file in (
        ("6.12", "stage6.12-concurrent-qps.csv"),
        ("6.13", "stage6.13-multicorpus-qps.csv"),
    ):
        for row in read_csv(docs / file):
            corpus = row.get("corpus", "bluesky")
            if (row["engine"] in DUCK and row["query"] in QUERIES.get(corpus, ())
                    and int(row["readers"]) in CLIENTS):
                yield dict(corpus=corpus, **{k: v for k, v in row.items() if k != "corpus"}, source=stage)


def validate(qps, timings, live, specs, ablation):
    require(Counter((r["corpus"], r["query"], r["engine"], int(r["readers"])) for r in qps)
            == Counter((c, q, e, n) for c, ids in QUERIES.items() for q in ids
                       for e in DATAFUSION + DUCK for n in CLIENTS), "incomplete serving matrix")
    require(all(float(r["duration_s"]) == SECONDS and int(r["requests"]) > 0
                and float(r["qps"]) == int(r["requests"]) / SECONDS
                and 0 < float(r["p50_ms"]) <= float(r["p95_ms"]) <= float(r["p99_ms"])
                for r in qps), "invalid serving timing")
    require(Counter((r["corpus"], r["query"], r["engine"], int(r["threads"]),
                     int(r["pair"]), r["cache"]) for r in timings)
            == Counter((c, q, e, t, p, k) for q, c in RELATIONAL.items()
                       for e in (DF,) + DUCK for t in CLIENTS for p in (1, 2, 3)
                       for k in ("cold", "warm")), "incomplete relational matrix")
    require(all(json.loads(r["exact_result_json"]) == specs[r["query"]]["answer"]
                and float(r["elapsed_ms"]) > 0 for r in timings), "relational parity failure")
    require(Counter((r["query"], r["mode"], int(r["pair"])) for r in ablation)
            == Counter((q, m, p) for q in ("SQ1", "BQ1") for m in ("Utf8", "Dictionary")
                       for p in range(1, 13))
            and all(float(r["elapsed_ms"]) > 0 for r in ablation), "incomplete dictionary ablation")
    require([r["engine"] for r in live] == [
        "ASTRSC05-15K-NoCompact", "ASTRSC05-15K-BgCompact", "ASTRSC05-15K-BgCompact-DataFusionSQL",
    ], "incomplete live matrix")
    require(all(
        float(r["duration_s"]) == 10 and int(r["readers"]) == 4
        and int(r["confiscated_after_bytes"]) == 0 and int(r["checked_documents"]) == 192
        and int(r["flushes"]) > 0 and int(r["peak_confiscated_bytes"]) > 0
        and (int(r["compactions"]) > 0) == ("BgCompact" in r["engine"])
        and int(r["final_docs"]) == CORPUS_COUNTS["bluesky"] + 250 * int(r["all_commits"])
        and int(r["verified_reads"]) >= int(r["read_requests"]) > 0
        for r in live), "invalid live measurements")


def report(docs, run, qps, timings, live, ablation, specs):
    lines = [
        "# Stage 6.15 full SQL and live HTAP", "",
        f"Measured on {platform.system()} {platform.release()} ({platform.machine()}, "
        f"{os.cpu_count()} logical CPUs), with Apache DataFusion 56.0 and DuckDB {duckdb.__version__}. "
        f"The settled corpus contains {sum(CORPUS_COUNTS.values()):,} live documents.", "",
        "## Concurrent SQL serving", "",
        "Each cell reports QPS over a five-second warm window with one query thread per client. "
        "DataFusion SQL plans every request. Each prepared client reuses one physical plan and resets execution state. "
        "DuckDB SQ8 was measured in this stage. The DuckDB rows for the other workloads come from "
        "the verified Stage 6.12 and 6.13 files. Warmups and responses that crossed the deadline "
        "also underwent parity checks. The QPS CSV records the measurement stage and nearest-rank latency percentiles.", "",
        "| Corpus | Query | Engine | 1 client | 4 clients | 8 clients |",
        "|---|---|---|---:|---:|---:|",
    ]
    measured = {(r["query"], r["engine"], int(r["readers"])): float(r["qps"]) for r in qps}
    for corpus, queries in QUERIES.items():
        for query in queries:
            for engine in DATAFUSION + DUCK:
                series = " | ".join(f"{measured[query, engine, n]:,.1f}" for n in CLIENTS)
                lines.append(f"| {corpus} | {query} | {engine} | {series} |")

    stage614 = read_csv(docs / "stage6.14-sql-multicore-showdown.csv")
    lines.extend([
        "", "## Dictionary-direct GROUP BY", "",
        "The before and after measurements use the same corpus, warmed decoded cache, eight execution "
        "threads, and 12 alternating pairs of prepared-plan executions. The Stage 6.14 column is "
        "historical context and includes SQL planning. Both Stage 6.15 modes exactly matched the "
        "independent corpus answers. EXPLAIN showed a dictionary scan feeding the aggregate and a cast "
        "to Utf8 in the output projection.", "",
        "| Query | Stage 6.14 warm ms | Stage 6.15 Utf8 ms | Stage 6.15 dictionary ms | Same-run speedup |",
        "|---|---:|---:|---:|---:|",
    ])
    for query in ("SQ1", "BQ1"):
        historical = statistics.median(float(r["elapsed_ms"]) for r in stage614
                                       if r["query"] == query and r["threads"] == "8" and r["cache"] == "warm")
        before, after = (statistics.median(float(r["elapsed_ms"]) for r in ablation
                                          if r["query"] == query and r["mode"] == mode)
                         for mode in ("Utf8", "Dictionary"))
        lines.append(f"| {query} | {historical:.3f} | {before:.3f} | {after:.3f} | {before / after:.2f}× |")
    lines.extend(["", "| Query | Pair | Utf8 ms | Dictionary ms |", "|---|---:|---:|---:|"])
    raw = {(r["query"], r["mode"], int(r["pair"])): float(r["elapsed_ms"]) for r in ablation}
    for query in ("SQ1", "BQ1"):
        for pair in range(1, 13):
            lines.append(f"| {query} | {pair} | {raw[query, 'Utf8', pair]:.3f} | {raw[query, 'Dictionary', pair]:.3f} |")
    for query in ("SQ1", "BQ1"):
        plan = (run / f"{query}-Dictionary.plan").read_text()
        lines.extend(["", f"<details><summary>{query} EXPLAIN</summary>", "", "```text",
                      plan.strip(), "```", "", "</details>"])

    lines.extend([
        "", "## Relational SQL", "",
        f"All {len(timings)} samples matched the exact ordered results across all three engines. "
        "Each cell gives median cold / warm milliseconds over three pairs. A cold sample starts with "
        "a cleared AMAX decoded cache or a fresh DuckDB connection. The OS page cache remains available.", "",
        "- RQ1 joins Bluesky events to 15 collection rows, filters on recent time, and sums integer weights by category.",
        "- RQ2 ranks Bluesky events by descending timestamp and ascending primary key and keeps three per collection.",
        "- RQ3 aggregates HTTP response bytes by client IP, filters by the byte threshold, and returns the top 20.",
        "- RQ4 joins BGL events to the severity dimension and counts distinct nodes by alert tier and component.", "",
        "| Corpus | Query | Engine | 1 thread | 4 threads | 8 threads | Result rows |",
        "|---|---|---|---:|---:|---:|---:|",
    ])
    grouped = defaultdict(list)
    for row in timings:
        grouped[row["query"], row["engine"], int(row["threads"]), row["cache"]].append(float(row["elapsed_ms"]))
    for query, corpus in RELATIONAL.items():
        for engine in (DF,) + DUCK:
            cells = " | ".join(" / ".join(f"{statistics.median(grouped[query, engine, n, c]):,.3f}"
                                         for c in ("cold", "warm")) for n in CLIENTS)
            lines.append(f"| {corpus} | {query} | {engine} | {cells} | {len(specs[query]['answer'])} |")

    lines.extend([
        "", "## Live HTAP", "",
        "Four readers rotated SQ1, SQ3, SQ6, and SQ7 while one writer committed 1,000 operations "
        "per WAL fsync for ten seconds. Each commit contained 500 updates, 375 inserts, and 125 deletes. "
        "The flush threshold was 8,000 operations. The compactor merged four older L0 runs, plus "
        "the previous L1 when present, while the settled base remained pinned. Disk-run counts include the base.", "",
        "| Engine | Read QPS | Write ops/s | Flushes | Compactions | Peak / final runs | Peak / remaining confiscated B | Reopened docs |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for row in live:
        lines.append(f"| {row['engine']} | {float(row['read_qps']):.1f} | {float(row['write_docs_per_s']):,.0f} | "
                     f"{row['flushes']} | {row['compactions']} | {row['peak_disk_runs']} / {row['final_disk_runs']} | "
                     f"{int(row['peak_confiscated_bytes']):,} / {row['confiscated_after_bytes']} | {int(row['final_docs']):,} |")
    lines.extend([
        "",
        "Every live reader response matched the independent ledger at the pinned generation. "
        "Each reopened store matched the final document count and all four SQL answers. "
        "The benchmark checked 64 updated, 64 inserted, and 64 deleted keys per store.", "",
        "| Historical Stage 6.12 engine | Read QPS | Write ops/s |",
        "|---|---:|---:|",
    ])
    for row in read_csv(docs / "stage6.12-mixed-htap.csv"):
        if row["engine"] == "ASTRSC05-15K" or "Tantivy" in row["engine"]:
            lines.append(f"| {row['engine']} | {float(row['read_qps']):.1f} | {float(row['write_docs_per_s']):,.0f} |")
    lines.extend([
        "", "## Reproduction", "",
        "Use the settled Stage 6.12 and 6.13 DuckDB databases under the benchmark work directory. "
        "The runner opens them read-only, verifies corpus sizes, and compares every new DuckDB result "
        "with the Rust answers before exporting.", "", "```sh",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo test --workspace",
        "cargo build --release -p lsm-schemaless-bench",
        "target/release/lsm-schemaless-bench stage615 bench-data/jsonbench-run bench-data/stage6-work",
        "uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_15_sql.py",
        "```", "",
        f"[Concurrent serving]({QPS_FILE}) · [Relational results]({REL_FILE}) · [Live HTAP]({LIVE_FILE})", "",
    ])
    return "\n".join(lines)


def publish(docs, files, markdown, report_name=REPORT):
    with tempfile.TemporaryDirectory(dir=docs, prefix=".stage6-") as folder:
        staging = Path(folder)
        for name, rows in files.items():
            with (staging / name).open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
        (staging / report_name).write_text(markdown, encoding="utf-8")
        for name in (*files, report_name):
            (staging / name).replace(docs / name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"DuckDB 2.0.1 required, found {duckdb.__version__}")
    run = latest(args.work, "stage615")
    specs = read_json(run / "duckdb-queries.json")
    qps = read_csv(run / QPS_FILE)
    timings = read_csv(run / REL_FILE)
    live = read_csv(run / LIVE_FILE)
    ablation = read_csv(run / "dictionary.csv")
    for layout in LAYOUTS:
        paths = {corpus: duck_path(args.work, corpus, layout) for corpus in QUERIES}
        for corpus, path in paths.items():
            with duckdb.connect(str(path), read_only=True, config={"threads": 1}) as db:
                count = db.execute("SELECT count(*) FROM events").fetchone()[0]
                require(count == CORPUS_COUNTS[corpus], f"{corpus} {layout}: unexpected document count {count}")
        for query, corpus in RELATIONAL.items():
            spec = specs[query]
            require(spec["corpus"] == corpus, f"invalid corpus for {query}")
            timings.extend(relational(paths[corpus], query, corpus, layout, spec[layout], spec["answer"]))
        qps.extend(serving(paths["bluesky"], layout, specs["SQ8"][layout], specs["SQ8"]["answer"]))
    qps.extend(reused_qps(args.docs))
    validate(qps, timings, live, specs, ablation)
    qps.sort(key=lambda r: (r["corpus"], r["query"], r["engine"], int(r["readers"])))
    timings.sort(key=lambda r: (r["query"], r["engine"], int(r["threads"]), int(r["pair"]), r["cache"] != "cold"))
    publish(args.docs, {QPS_FILE: qps, REL_FILE: timings, LIVE_FILE: live},
            report(args.docs, run, qps, timings, live, ablation, specs))
    print(f"Stage 6.15 published {len(qps)} serving rows and {len(timings)} exact relational samples", flush=True)


if __name__ == "__main__":
    main()
