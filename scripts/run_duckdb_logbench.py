#!/usr/bin/env python3
"""Run DuckDB and publish the verified Stage 5 benchmark results."""

import argparse
import csv
import hashlib
import json
import math
import platform
import statistics
import subprocess
import time
from collections import defaultdict
from pathlib import Path

import duckdb


DATASETS = ("bgl", "http_logs")
DUCK = "DuckDB-2.0.1"
PATHS = {
    ("asterix-lsm-BlockFst", "direct"): "BlockFst Rust",
    ("asterix-lsm-BlockFst", "datafusion"): "BlockFst SQL",
    ("asterix-lsm-DirectFst", "direct"): "DirectFst Rust",
    ("asterix-lsm-DirectFst", "datafusion"): "DirectFst SQL",
    ("Tantivy-MultiSeg", "searcher"): "Tantivy MultiSeg",
    ("Tantivy-1Seg", "searcher"): "Tantivy 1Seg",
    (DUCK, "sql"): "DuckDB SQL",
}
BATCH = 1_000
PAIRS = 3
TEMPERATURES = ("cold", "warm")
COLUMNS = {
    "bgl": {
        "ts": "BIGINT", "level": "VARCHAR", "component": "VARCHAR",
        "node": "VARCHAR", "message": "VARCHAR",
    },
    "http_logs": {
        "ts": "BIGINT", "status": "BIGINT", "size": "BIGINT",
        "clientip": "VARCHAR", "request": "VARCHAR",
    },
}
METHODS = ("boundary", "prefilter-boundary", "token-list")
UPPER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
LOWER = "abcdefghijklmnopqrstuvwxyz"


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def connect(path):
    connection = duckdb.connect(str(path))
    connection.execute("SET threads = 1")
    connection.execute("SET preserve_insertion_order = true")
    require(connection.execute("SELECT current_setting('threads')").fetchone() == (1,),
            "DuckDB connection is not single-threaded")
    return connection


def token_predicate(text, term, method):
    if not (2 <= len(term) <= 64 and term.isascii() and term.isalnum()):
        return "false"
    term = term.lower()
    if method == "token-list":
        # Extract maximal runs first. A 65-byte run has no 64-byte token.
        return (
            "list_contains(regexp_extract_all("
            f"translate({text}, '{UPPER}', '{LOWER}'), '[a-z0-9]+'), {sql_string(term)})"
        )
    chars = "".join(f"[{c}{c.upper()}]" if c.isalpha() else c for c in term)
    regex = sql_string(f"(^|[^A-Za-z0-9]){chars}([^A-Za-z0-9]|$)")
    boundary = f"regexp_matches({text}, {regex})"
    if method == "prefilter-boundary":
        return f"(contains(lower({text}), {sql_string(term)}) AND {boundary})"
    return boundary


def check_tokenizers():
    examples = [
        ("error", "error", True), ("a:ERROR-é", "error", True),
        ("errors", "error", False), ("Aerror", "error", False),
        ("error9", "error", False), ("ÉERrorİ", "error", True),
        ("K9", "k9", False), ("x" * 64, "x" * 64, True),
        ("x" * 65, "x" * 64, False), ("x" * 65, "x" * 65, False),
        ("a error", "a", False), ("ERROR", "Error", True),
    ]
    with connect(":memory:") as connection:
        for method in METHODS:
            for text, term, expected in examples:
                predicate = token_predicate("text", term, method)
                actual = connection.execute(
                    f"SELECT {predicate} FROM (SELECT ? AS text)", [text]
                ).fetchone()[0]
                require(actual == expected, f"{method}: tokenizer check failed for {text!r}")


def elapsed_ms(start):
    return (time.perf_counter() - start) * 1_000


def ingest_row(dataset, phase, rows, commits, online, settled, latencies=()):
    latencies = sorted(latencies)

    def percentile(percent):
        return latencies[math.ceil(percent * len(latencies) / 100) - 1] if latencies else ""

    return {
        "dataset": dataset, "engine": DUCK, "phase": phase, "rows": rows,
        "commits": commits, "online_ms": online, "settled_ms": settled,
        "online_rows_per_s": rows * 1_000 / online,
        "settled_rows_per_s": rows * 1_000 / settled,
        "p50_commit_ms": percentile(50), "p99_commit_ms": percentile(99),
    }


def ingest(work, dataset, corpus, database_path=None):
    path = database_path if database_path is not None else work / f"{dataset}.duckdb"
    require(not path.exists(), f"benchmark database already exists: {path}")
    schema = COLUMNS[dataset]
    names = ", ".join(schema)
    layout = ", ".join(f"{column} {kind}" for column, kind in schema.items())
    rows, bulk_rows = corpus["rows"], corpus["bulk_rows"]
    with connect(path) as connection:
        connection.execute(f"CREATE TABLE {dataset} ({layout})")
        connection.execute(
            "CREATE TEMP TABLE source AS SELECT row_number() OVER () - 1 AS input_id,"
            f" {names} FROM read_csv(?, columns={schema}, header=true, strict_mode=true,"
            f" force_not_null={list(schema)}, auto_detect=false, parallel=false)",
            [str(work / f"{dataset}.csv")],
        )
        require(connection.execute("SELECT count(*), min(ts), max(ts) FROM source").fetchone()
                == (rows, corpus["first_ts"], corpus["last_ts"]), f"{dataset} source count/bounds")
        if bulk_rows < rows:
            connection.execute(f"CREATE TEMP TABLE tail AS SELECT * FROM source WHERE input_id >= {bulk_rows}")

        def insert(relation, low, high):
            connection.execute("BEGIN TRANSACTION")
            connection.execute(
                f"INSERT INTO {dataset} SELECT {names} FROM {relation} "
                "WHERE input_id >= ? AND input_id < ?",
                [low, high],
            )
            connection.execute("COMMIT")

        start = time.perf_counter()
        insert("source", 0, bulk_rows)
        online = elapsed_ms(start)
        connection.execute("CHECKPOINT")
        results = [ingest_row(dataset, "bulk", bulk_rows, 1, online, elapsed_ms(start))]
        require(connection.execute(f"SELECT count(*) FROM {dataset}").fetchone() == (bulk_rows,),
                f"{dataset} bulk checkpoint count")
        if rows > bulk_rows:
            require((rows - bulk_rows) % BATCH == 0, "partial stream batch")
            commits = []
            start = time.perf_counter()
            for low in range(bulk_rows, rows, BATCH):
                batch_start = time.perf_counter()
                insert("tail", low, low + BATCH)
                commits.append(elapsed_ms(batch_start))
            online = elapsed_ms(start)
            connection.execute("CHECKPOINT")
            results.append(ingest_row(dataset, "streaming", rows - bulk_rows, len(commits),
                                      online, elapsed_ms(start), commits))
        compare = " OR ".join(f"d.{column} IS DISTINCT FROM s.{column}" for column in schema)
        actual = connection.execute(
            f"SELECT count(*), count(*) FILTER (WHERE s.input_id IS NULL OR {compare}) "
            f"FROM {dataset} d LEFT JOIN source s ON d.rowid = s.input_id",
        ).fetchone()
        require(actual == (rows, 0), f"{dataset} DuckDB ordered round trip {actual}")
        row_groups = connection.execute(
            f"SELECT count(DISTINCT row_group_id) FROM pragma_storage_info('{dataset}')",
        ).fetchone()[0]

    size = path.stat().st_size
    wal = path.with_suffix(".duckdb.wal")
    require(not wal.exists() or wal.stat().st_size == 0, f"{dataset} retained WAL")
    footprint = {
        "dataset": dataset, "engine": DUCK, "rows": rows, "components": row_groups,
        "data_bytes": size, "index_bytes": 0, "dictionary_bytes": 0, "postings_bytes": 0,
        "fast_field_bytes": 0, "bitmap_bytes": 0, "wal_bytes": 0,
        "metadata_other_bytes": 0, "total_bytes": size,
        "bytes_per_row": size / rows, "force_merge_ms": "",
    }
    print(f"{dataset} {DUCK}: {rows:,} rows verified in source order", flush=True)
    return path, results, footprint


def modes(dataset, query):
    if query["group"]:
        return ("group-by",)
    return ("count-only", "payload-agg" if dataset == "bgl" else "metric-agg")


def has_sum(dataset, mode):
    return mode in ("payload-agg", "metric-agg") or (dataset == "http_logs" and mode == "group-by")


def query_sql(dataset, query, mode, method):
    _, group, size, _, text = COLUMNS[dataset]
    group_by = mode == "group-by"
    columns = [group] if group_by else []
    columns.append("count(*)")
    if has_sum(dataset, mode):
        columns.append("sum(length(message))" if dataset == "bgl" else f"sum({size})")
    predicates = [token_predicate(text, term, method) for term in query["terms"]]
    if query["level"] is not None:
        predicates.append(f"level = {sql_string(query['level'])}")
    if query["status"] is not None:
        predicates.append(f"status = {query['status']}")
    if query["min_ts"] is not None:
        predicates.append(f"ts >= {query['min_ts']}")
    statement = f"SELECT {', '.join(columns)} FROM {dataset}"
    if predicates:
        statement += f" WHERE {' AND '.join(predicates)}"
    if group_by:
        statement += f" GROUP BY {group}"
    return statement


def verify_answer(dataset, mode, expected, count, total, groups, label):
    require(count == expected["total"]["rows"], f"{label}: count mismatch ({count})")
    expected_sum = expected["total"]["sum"] if has_sum(dataset, mode) else None
    require(total == expected_sum, f"{label}: sum mismatch ({total} vs {expected_sum})")
    require(groups == expected["groups"], f"{label}: group mismatch ({groups})")


def timed_query(connection, statement, dataset, query, mode, expected):
    start = time.perf_counter()
    records = connection.execute(statement).fetchall()
    elapsed = elapsed_ms(start)
    group_by = mode == "group-by"
    sums = has_sum(dataset, mode)
    count = 0
    total = 0
    groups = {}
    for record in records:
        bucket, *values = record if group_by else (None, *record)
        count += values[0]
        value = (values[1] or 0) if sums else 0
        total += value
        if group_by:
            groups[str(bucket)] = {"rows": values[0], "sum": value}
    total = total if sums else None
    verify_answer(dataset, mode, expected, count, total, groups, query["id"])
    return elapsed, count, total, groups


def choose_method(path, dataset, queries):
    scores = defaultdict(float)
    for index, (query, expected) in enumerate(queries):
        if not query["terms"]:
            continue
        samples = defaultdict(list)
        for rep in range(3):
            for offset in range(len(METHODS)):
                method = METHODS[(index + rep + offset) % len(METHODS)]
                statement = query_sql(dataset, query, "count-only", method)
                with connect(path) as connection:
                    elapsed, *_ = timed_query(connection, statement, dataset, query, "count-only", expected)
                samples[method].append(elapsed)
        for method, timings in samples.items():
            scores[method] += statistics.median(timings)
    selected = min(scores, key=scores.get)
    print(f"{dataset} DuckDB token predicates (sum of median ms): {dict(scores)} -> {selected}", flush=True)
    return selected, dict(scores)


def query_samples(path, dataset, queries, method):
    result = []
    for query, expected in queries:
        for mode in modes(dataset, query):
            statement = query_sql(dataset, query, mode, method)
            for pair in range(1, PAIRS + 1):
                with connect(path) as connection:
                    for temperature in TEMPERATURES:
                        elapsed, count, total, groups = timed_query(
                            connection, statement, dataset, query, mode, expected,
                        )
                        result.append({
                            "dataset": dataset, "engine": DUCK, "api": "sql",
                            "query": query["id"], "mode": mode, "pair": pair,
                            "temperature": temperature, "elapsed_ms": elapsed,
                            "rows": count, "sum": total,
                            "groups_json": json.dumps(groups, separators=(",", ":"), sort_keys=True) if groups else "",
                        })
        print(f"{dataset} {DUCK} {query['id']} verified", flush=True)
    return result


def read_csv(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def validate_results(truth, ingest_rows, footprints, ablation, samples):
    answers = {}
    expected_keys = set()
    for dataset, spec in truth.items():
        for query, answer in spec["queries"]:
            answers[dataset, query["id"]] = answer
            for mode in modes(dataset, query):
                for engine, api in PATHS:
                    for pair in range(1, PAIRS + 1):
                        for temperature in TEMPERATURES:
                            expected_keys.add((dataset, engine, api, query["id"], mode, pair, temperature))
    for sample in samples:
        key = (
            sample["dataset"], sample["engine"], sample["api"], sample["query"],
            sample["mode"], int(sample["pair"]), sample["temperature"],
        )
        require(key in expected_keys, f"duplicate or unexpected sample {key}")
        expected_keys.remove(key)
        verify_answer(
            key[0], key[4], answers[key[0], key[3]], int(sample["rows"]),
            int(sample["sum"]) if sample["sum"] not in ("", None) else None,
            json.loads(sample["groups_json"]) if sample["groups_json"] else {}, key,
        )
        elapsed = float(sample["elapsed_ms"])
        require(math.isfinite(elapsed) and elapsed > 0, f"invalid timing {key}")
    require(not expected_keys, f"missing samples: {sorted(expected_keys)}")

    expected_ingest = {
        (dataset, engine, phase)
        for dataset in DATASETS
        for engine in ("asterix-lsm-BlockFst", "Tantivy-MultiSeg", DUCK)
        for phase in (("bulk", "streaming") if dataset == "bgl" else ("bulk",))
    }
    for row in ingest_rows:
        dataset, engine, phase = row["dataset"], row["engine"], row["phase"]
        expected_ingest.remove((dataset, engine, phase))
        corpus = truth[dataset]["corpus"]
        expected = (corpus["bulk_rows"], 1) if phase == "bulk" else (50_000, 50)
        require((int(row["rows"]), int(row["commits"])) == expected, f"ingest row count {row}")
        require(0 < float(row["online_ms"]) <= float(row["settled_ms"]), f"ingest timing {row}")
        if phase == "streaming":
            require(0 < float(row["p50_commit_ms"]) <= float(row["p99_commit_ms"]), f"commit timing {row}")
    require(not expected_ingest, f"missing ingestion records: {expected_ingest}")

    expected_footprint = {(dataset, engine) for dataset in DATASETS for engine, _ in PATHS}
    for row in footprints:
        dataset, engine = row["dataset"], row["engine"]
        expected_footprint.remove((dataset, engine))
        breakdown = sum(int(row[label]) for label in (
            "data_bytes", "index_bytes", "fast_field_bytes", "bitmap_bytes",
            "wal_bytes", "metadata_other_bytes",
        ))
        require(int(row["rows"]) == truth[dataset]["corpus"]["rows"], f"footprint count {row}")
        require(int(row["total_bytes"]) == breakdown > 0, f"footprint byte totals {row}")
    require(not expected_footprint, "missing footprint records")

    partitions = defaultdict(list)
    for row in ablation:
        partitions[row["layout"], row["policy"]].append(row)
    require(set(partitions) == {
        (layout, policy) for layout in ("BlockFst", "DirectFst")
        for policy in ("PureRoaring", "InlineRoaring", "Hybrid3Tier")
    }, "missing ablation variants")
    for variant, rows in partitions.items():
        require(sorted(row["tag"] for row in rows) == ["0b00", "0b01", "0b10", "0b11"], f"tiers {variant}")
        require(sum(int(row["tier_postings"]) for row in rows) == truth["bgl"]["corpus"]["postings"],
                f"ablation posting count {variant}")


def write_report(path, source, work, truth, tables, selection):
    ingest_rows, footprints, ablation, samples = tables
    lines = [
        "# Stage 5 full-scale log benchmark", "",
        f"All **{sum(spec['corpus']['rows'] for spec in truth.values()):,}** archive rows were used. "
        f"All **{len(samples):,}** timed query results matched the Rust source-scan oracle. "
        "Verification covered every count, every requested integer sum and every group bucket.",
        "",
        "## Corpus and host", "",
        "| Corpus | Rows | Timestamp bounds (Unix seconds) | Unique terms | Postings | Terms with global df ≤ 2 |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for dataset, spec in truth.items():
        c = spec["corpus"]
        lines.append(f"| {dataset} | {c['rows']:,} | {c['first_ts']}–{c['last_ts']} | {c['unique_terms']:,} "
                     f"| {c['postings']:,} | {c['rare_terms'] / c['unique_terms']:.2%} |")
    lines.extend(["", f"Host OS and architecture were {platform.platform()}.", ""])
    if platform.system() == "Darwin":
        model = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
        memory = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True))
        lines.extend([f"The host has an {model} CPU and {memory / 2**30:.0f} GiB RAM.", ""])
    host_log = work / "host-start.log"
    if host_log.exists():
        snapshot = host_log.read_text(encoding="utf-8").splitlines()
        cpu_lines = [line.partition("CPU usage: ")[2] for line in snapshot if line.startswith("CPU usage: ")]
        if cpu_lines:
            lines.extend([f"The pre-run host snapshot was recorded at {snapshot[0]}. The last CPU sample was "
                          f"{cpu_lines[-1].strip().rstrip('.')}.", ""])
    for name in ("BGL.zip", "documents-181998.json.bz2"):
        with (source / name).open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        lines.append(f"- {name} SHA-256 {digest}.")
    lines.extend(["", "## Ingestion", "",
                  "| Corpus | Engine | Phase | Rows | Commits | Online rows/s | Settled rows/s | Commit p50 / p99 (ms) |",
                  "|---|---|---|---:|---:|---:|---:|---:|"])
    for row in ingest_rows:
        latency = (f"{float(row['p50_commit_ms']):.3f} / {float(row['p99_commit_ms']):.3f}"
                   if row["p50_commit_ms"] else "—")
        lines.append(f"| {row['dataset']} | {row['engine']} | {row['phase']} | {int(row['rows']):,} | {row['commits']} "
                     f"| {float(row['online_rows_per_s']):,.0f} | {float(row['settled_rows_per_s']):,.0f} | {latency} |")
    lines.extend(["", "## Settled footprint", "",
                  "| Corpus | Engine | Components | Total MiB | Index MiB | Bytes/row | Force merge (ms) |",
                  "|---|---|---:|---:|---:|---:|---:|"])
    for row in footprints:
        merge = f"{float(row['force_merge_ms']):,.1f}" if row["force_merge_ms"] else "—"
        lines.append(f"| {row['dataset']} | {row['engine']} | {row['components']} | {int(row['total_bytes']) / 2**20:.2f} "
                     f"| {int(row['index_bytes']) / 2**20:.2f} | {float(row['bytes_per_row']):.2f} | {merge} |")
    lines.extend(["", "## BGL inverted codec ablation", "",
                  "| Dictionary | Posting policy | FST bytes | Dictionary block bytes | Posting bytes | Total .inv bytes | Bits/posting |",
                  "|---|---|---:|---:|---:|---:|---:|"])
    for row in ablation:
        if row["tag"] == "0b00":
            values = " | ".join(f"{int(row[column]):,}" for column in (
                "fst_bytes", "dct_bytes", "pst_bytes", "total_inv_bytes",
            ))
            lines.append(f"| {row['layout']} | {row['policy']} | {values} | {float(row['bits_per_posting']):.3f} |")
    lines.extend(["", "## Query oracle", "",
                  "| Query | Exact rows | Exact integer sum | Groups |",
                  "|---|---:|---:|---|"])
    differences = []
    for dataset, spec in truth.items():
        expected = (427_568, 29_414_997) if dataset == "bgl" else (2_929, 17_939_951)
        c = spec["corpus"]
        if (c["unique_terms"], c["postings"]) != expected:
            differences.append(f"The {dataset} dictionary and posting totals differ from the spec estimates "
                               f"of {expected[0]:,} and {expected[1]:,}.")
        for query, answer in spec["queries"]:
            metric = answer["total"]
            summed = f"{metric['sum']:,}" if not query["group"] or dataset == "http_logs" else "—"
            groups = ", ".join(
                f"{key} {value['rows']:,}" + (f" / {value['sum']:,}" if dataset == "http_logs" else "")
                for key, value in sorted(answer["groups"].items())
            ) or "—"
            lines.append(f"| {query['id']} | {metric['rows']:,} | {summed} | {groups} |")
            if metric["rows"] != query["spec_rows"]:
                differences.append(f"{query['id']} returned {metric['rows']:,} rows on the archives. "
                                   f"The spec lists {query['spec_rows']:,}.")
    lines.extend(["", "## Query latency medians", "",
                  "Each cell shows cold / warm median milliseconds over three serial pairs. "
                  "The query CSV contains the individual samples and group results.", "",
                  "| Query | Mode | " + " | ".join(PATHS.values()) + " |",
                  "|---|---|" + "---:|" * len(PATHS)])
    timing = defaultdict(list)
    for row in samples:
        key = tuple(row[column] for column in ("query", "mode", "engine", "api", "temperature"))
        timing[key].append(float(row["elapsed_ms"]))
    for dataset, spec in truth.items():
        for query, _ in spec["queries"]:
            for mode in modes(dataset, query):
                cells = []
                for engine, api in PATHS:
                    medians = [statistics.median(timing[query["id"], mode, engine, api, temp])
                               for temp in TEMPERATURES]
                    cells.append(" / ".join(f"{median:.4f}" if median < 0.01 else f"{median:.3f}"
                                            for median in medians))
                lines.append(f"| {query['id']} | {mode} | " + " | ".join(cells) + " |")

    lines.extend(["", "## Measurement notes", "",
                  "- The canonical CSVs came from one pass over both archives. BGL headers used ASCII "
                  "whitespace, and fields were decoded as Latin-1. BGL message lengths counted Unicode "
                  "scalar values. Both sources were nondecreasing in timestamp and kept their original "
                  "order, including ties.",
                  "- The asterix-lsm tree used monotonic big-endian row IDs and ASTRPX02 SSTables. "
                  "The unchanged core requires the bitmap structure for PAX and .inv. The run verified "
                  "zero bitmap mutations. The footprint includes bitmap files if present. BlockFst and "
                  "DirectFst were independently ingested with the same settings.",
                  "- Bulk asterix-lsm submitted writes with per-record WAL sync disabled and performed a final flush and "
                  "close. Streaming reopened with synced WAL writes and submitted 50 groups. Commit "
                  "latency covers each 1,000-row batch through durable acknowledgement. Online time ends "
                  "at final acknowledgement and settled time includes checkpoint or background maintenance. "
                  "Canonical input preparation and DuckDB staging are outside timing.",
                  "- Tantivy used one indexing thread, the natural merge policy, one search executor thread "
                  "and the 16 KiB LZ4 DocStore. It kept metadata in fast fields and used Basic text indexing "
                  "with norms disabled. The force merge ran on a copy of the settled MultiSeg index.",
                  "- Cold measurements cleared the 256 MiB asterix-lsm decoded cache, opened a fresh "
                  "Tantivy reader with 100 DocStore blocks per segment, or opened a fresh DuckDB connection. "
                  "Warm measurements reused that state. OS file cache stayed in place. DataFusion used one "
                  "partition and one Tokio worker with SQL planning included. Time, BGL severity and text were "
                  "pushed down. DataFusion evaluated HTTP status equality on the projected numeric column.",
                  "- The ablation used the same term-to-ordinal postings from each settled BlockFst SSTable "
                  "for all layouts. Encode time includes constructing the builder and writing the sidecar. "
                  "Tier shares use SSTable-local terms and postings. Warm lookup samples span up to 16 "
                  "fixed-hash terms per populated tier per SSTable and five repeated reads immediately "
                  "after the initial read. Empty tiers have blank lookup latency.",
                  "- Footprint is file length. DuckDB data bytes include internal metadata in its "
                  "checkpointed database. Asterix-lsm index bytes include the full .inv sidecar with "
                  "framing. Dictionary and postings columns are subsets of index bytes.",
                  "- All suites ran serially. DuckDB used one thread and loaded the original timestamp order. "
                  "DuckDB selected the predicate with the lowest sum of per-query median count latency. "
                  "Each candidate had to match the Rust oracle.", ""])
    for dataset, (method, scores) in selection.items():
        timings = ", ".join(f"{label} {score:.2f} ms" for label, score in scores.items())
        lines.append(f"- {dataset} selected {method} using {timings}.")
    if differences:
        lines.extend(["", "## Differences from the spec estimates", ""])
        lines.extend(f"- {difference}" for difference in differences)
    fence = chr(96) * 3
    lines.extend(["", "## Reproduction", "", fence + "sh",
                  "cargo test --workspace",
                  "cargo clippy --workspace --all-targets -- -D warnings",
                  "cargo build --release -p lsm-logbench",
                  "target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-logbench-run",
                  "# Wait briefly for host CPU activity to settle.",
                  "target/release/lsm-logbench run bench-data/stage5-logbench-run",
                  "uv run --with 'duckdb==2.0.1' scripts/run_duckdb_logbench.py",
                  fence, "",
                  "[Ingestion](stage5-logbench-ingest.csv) · [Footprint](stage5-logbench-footprint.csv) · "
                  "[Ablation](stage5-logbench-ablation.csv) · [Query samples](stage5-logbench-queries.csv)", ""])
    path.write_text("\n".join(lines), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage5-logbench-run"))
    parser.add_argument("--source", type=Path, default=Path("bench-data/logbench"))
    parser.add_argument("--output", type=Path, default=Path("docs"))
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"unexpected DuckDB version {duckdb.__version__}")
    check_tokenizers()

    rust = args.work / "rust"
    ingest_rows = read_csv(rust / "ingest.csv")
    footprints = read_csv(rust / "footprint.csv")
    ablation = read_csv(rust / "ablation.csv")
    samples = read_csv(rust / "queries.csv")
    truth = {}
    selection = {}
    for dataset in DATASETS:
        spec = json.loads((args.work / f"{dataset}-truth.json").read_text(encoding="utf-8"))
        truth[dataset] = spec
        path, timings, footprint = ingest(args.work, dataset, spec["corpus"])
        ingest_rows.extend(timings)
        footprints.append(footprint)
        selection[dataset] = choose_method(path, dataset, spec["queries"])
        samples.extend(query_samples(path, dataset, spec["queries"], selection[dataset][0]))

    validate_results(truth, ingest_rows, footprints, ablation, samples)
    args.output.mkdir(parents=True, exist_ok=True)
    engine_order = list(dict.fromkeys(engine for engine, _ in PATHS))
    ingest_rows.sort(key=lambda row: (row["dataset"], row["phase"], engine_order.index(row["engine"])))
    footprints.sort(key=lambda row: (row["dataset"], engine_order.index(row["engine"])))
    samples.sort(key=lambda row: (
        row["dataset"], row["query"], row["mode"], engine_order.index(row["engine"]),
        row["api"], int(row["pair"]), row["temperature"],
    ))
    tables = (ingest_rows, footprints, ablation, samples)
    for name, rows in zip(("ingest", "footprint", "ablation", "queries"), tables):
        write_csv(args.output / f"stage5-logbench-{name}.csv", rows)
    write_report(args.output / "stage5-logbench-raw-report.md", args.source, args.work, truth, tables, selection)
    print(f"Verified all {len(samples):,} samples across Rust and DuckDB", flush=True)


if __name__ == "__main__":
    main()
