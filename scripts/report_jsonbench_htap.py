#!/usr/bin/env python3
"""Verify per-repetition HTAP results and write the three HTAP report files."""

import argparse
import csv
import itertools
import json
from pathlib import Path
import statistics

from report_jsonbench import (
    ENGINES, MODES, QUERY_IDS, digest, median, native_total, ops_per_sec,
    read_json, require, verify_query,
)

SCAN_FIELDS = (
    "primary_block_reads", "stripes_read", "column_bytes_read",
    "primary_key_bytes_read", "sequence_bytes_read", "time_us_bytes_read",
    "did_bytes_read", "collection_bytes_read", "kind_bytes_read",
    "operation_bytes_read", "raw_json_bytes_read", "components_total",
    "components_pruned", "stripes_total", "stripes_pruned", "bitmap_entries_skipped",
)


def verify(root):
    manifest = read_json(root / "manifest.json")
    old = read_json(root / "lsm-results.json")
    runs = {mode: read_json(root / f"lsm-htap-{mode}.json") for mode in MODES}
    duck = {
        (engine, mode): read_json(root / f"{engine}-{mode}.json")
        for engine, mode in itertools.product(ENGINES, MODES)
    }
    require(manifest["live"] == 943_687, "unexpected live model")
    require(runs["single"]["native"] == runs["microbatch"]["native"], "native snapshots differ")
    baselines = [old, *duck.values()]
    for run in [*baselines, *runs.values()]:
        require(run["live"] == manifest["live"], f"{run['engine']} live count differs")
        require(run["native"]["operations"] == 1_000_000, "incomplete native replay")
        require(run["mutations"][0]["operations"] == 50_000, "incomplete mutation replay")
        require(tuple(q["id"] for q in run["queries"]) == QUERY_IDS, "unexpected query suite")
        for query in run["queries"]:
            verify_query(query)
    for (engine, mode), run in duck.items():
        require(run["engine"] == engine and run["sql_engine"] == "DuckDB v2.0.1",
                f"incorrect baseline {engine}")
        require(run["mutations"][0]["mode"] == mode, f"incorrect baseline mode {mode}")
    for mode, run in runs.items():
        require(run["sql_target_partitions"] == run["sql_worker_threads"] == 1,
                f"{mode}: SQL thread parity failed")
        expected_txn = 1 if mode == "single" else 1000
        mutation = run["mutations"][0]
        require(mutation["mode"] == mode and mutation["transaction_size"] == expected_txn,
                f"{mode}: unexpected transaction size")
        require(mutation["wal_group_commits"] == 50_000 // expected_txn,
                f"{mode}: unexpected WAL commit count")
        for index, query in enumerate(run["queries"]):
            qid = query["id"]
            for prior in baselines:
                for key in ("rows", "exact_rows"):
                    require(query[key] == prior["queries"][index][key],
                            f"{mode} {qid} {key} differs from {prior['engine']}")
            for cache in ("cold", "warm"):
                require(query[f"{cache}_exact_rows"] == [query["exact_rows"]] * 3,
                        f"{mode} {qid} {cache} exact repetitions differ")
                metrics = query[f"{cache}_scan_metrics"]
                require(len(metrics) == 3 and all(set(SCAN_FIELDS) <= m.keys() for m in metrics),
                        f"{mode} {qid} {cache} incomplete scan metrics")
                if qid in ("JQ1", "JQ2", "JQ4"):
                    require(all(m["raw_json_bytes_read"] == 0 for m in metrics), f"{qid}: read raw JSON")
                if qid == "JQ4":
                    require(all(m["primary_block_reads"] == 0 for m in metrics), "JQ4 read primary")
        # An already published checkpoint can still have retired files
        # awaiting unlink. Count the durable, closed directory for comparison.
        database = root / f"lsm-htap-{mode}"
        require((database / "DATASET").read_bytes() == b"bluesky-v2:pax:clean\n",
                f"{mode}: database was not closed cleanly")
        closed_size = sum(file.stat().st_size for file in database.rglob("*") if file.is_file())
        if mutation["size_bytes"] != closed_size:
            mutation["checkpoint_sample_bytes"] = mutation["size_bytes"]
            mutation["size_bytes"] = closed_size
    return manifest, old, runs, duck


def write_csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def engine_rows(runs):
    native = runs["single"]["native"]
    common = {"engine": "asterix-lsm-htap", "sql_engine": runs["single"]["sql_engine"]}
    for metric, elapsed in [
        ("native_ingest", native["ingest_ms"]), ("native_drain", native["drain_ms"]),
        ("native_total", native_total(native)),
    ]:
        yield dict(common, metric=metric, operations=native["operations"], elapsed_ms=elapsed,
                   ops_per_sec=ops_per_sec(native["operations"], elapsed) if metric != "native_drain" else "",
                   disk_bytes=native["size_bytes"] if metric == "native_total" else "")
    for mode, run in runs.items():
        m = run["mutations"][0]
        yield dict(common, mode=mode, metric="historical", operations=m["operations"],
                   elapsed_ms=m["elapsed_ms"], ops_per_sec=ops_per_sec(m["operations"], m["elapsed_ms"]),
                   disk_bytes=m["size_bytes"], transaction_size=m["transaction_size"],
                   p50_ms=m["p50_ms"], p99_ms=m["p99_ms"], wal_group_commits=m["wal_group_commits"])
        yield dict(common, mode=mode, metric="historical_checkpoint", elapsed_ms=m["checkpoint_ms"])
        for q in run["queries"]:
            for cache in ("cold", "warm"):
                yield dict(
                    common, mode=mode, metric="query", query=q["id"], cache=cache,
                    elapsed_ms=median(q, cache),
                    **{f"rep{i}_ms": ms for i, ms in enumerate(q[f"{cache}_ms"], 1)},
                    **{name: json.dumps([m[name] for m in q[f"{cache}_scan_metrics"]]) for name in SCAN_FIELDS},
                    results_json=json.dumps(q["rows"], ensure_ascii=False),
                    exact_results_json=json.dumps(q["exact_rows"], ensure_ascii=False),
                )


def comparison_rows(old, runs, duck):
    for mode, run in runs.items():
        result = [
            ("native_total", "", "", native_total(old["native"]), native_total(run["native"]),
             {engine: native_total(duck[engine, mode]["native"]) for engine in ENGINES}),
        ]
        for metric, field in [("historical", "elapsed_ms"), ("historical_checkpoint", "checkpoint_ms")]:
            result.append((metric, "", "", old["mutations"][0][field], run["mutations"][0][field],
                           {engine: duck[engine, mode]["mutations"][0][field] for engine in ENGINES}))
        for index, q in enumerate(run["queries"]):
            for cache in ("cold", "warm"):
                result.append(("query", q["id"], cache, median(old["queries"][index], cache),
                               median(q, cache), {engine: median(duck[engine, mode]["queries"][index], cache)
                                                  for engine in ENGINES}))
        for metric, qid, cache, v1_ms, v2_ms, duck_ms in result:
            scan, indexed = (duck_ms[engine] for engine in ENGINES)
            yield dict(
                metric=metric, query=qid, cache=cache, htap_mode=mode, row_lsm_mode="single",
                duckdb_mode=mode, row_lsm_ms=v1_ms, htap_lsm_ms=v2_ms,
                duckdb_scan_ms=scan, duckdb_indexed_ms=indexed,
                row_lsm_over_htap=v1_ms / v2_ms, duckdb_scan_over_htap=scan / v2_ms,
                duckdb_indexed_over_htap=indexed / v2_ms, exact_match="true" if qid else "",
            )


def render_report(root, manifest, old, runs, duck, comparison):
    lines = [
        "# Bluesky 1M JSONBench HTAP raw report",
        "",
        f"Both HTAP databases matched all seven fields of **{manifest['live']:,} ordered live rows** "
        "against `live-model.csv`. Each of 84 timed SQL samples matched the saved Row LSM "
        "and DuckDB 2.0.1 results. The same repetitions checked the exact integer length "
        "sum and row count for each average.",
        "",
        "## Reproduction and timing",
        "",
        "- The runs used the existing one-million-event native CSV and 50,000-event churn CSV. "
        "Each mode started from a separate copy of the same flushed native PAX database.",
        "- Native replay used buffered WAL writes. Historical single mode synced the primary WAL "
        "per operation. Microbatch mode placed 1,000 writes in one checksummed WAL frame and synced "
        "once per frame. The PKI and DID index WALs stayed buffered during foreground commits. "
        "Checkpointing and background maintenance have their own storage barriers.",
        "- Apache DataFusion 56.0.0 used one target partition and one Tokio worker. "
        "The existing DuckDB 2.0.1 baselines used one thread. The Rust scan produced batches "
        "on the SQL worker. Query times include planning, execution, and result consumption.",
        "- Each cold query cleared the shared row and PAX chunk cache. Warm queries followed "
        "immediately. Columnar scans bypassed the decoded cache on both passes. The PAX footer "
        "indexes, including dictionary membership metadata, remained open with the tables. "
        "Filesystem caches were available throughout.",
        "- Primary keys stay sorted inside each PAX stripe. Wide byte columns store filter-ordered "
        "pages inside their column chunk. The scan first selects row ordinals, then fetches only "
        "the runs of pages that contain selected rows.",
        "- Three cold/warm pairs ran per query and mode. Integer-sum validation, EXPLAIN ANALYZE, "
        "and the ordered model comparison ran outside the timed samples. The v1 and DuckDB "
        "measurements are reused from their earlier serial runs.",
    ]
    host = root / "host-htap.txt"
    if host.exists():
        lines.append(f"- HTAP host — {host.read_text().strip()}")
    retry = root / "host-htap-resume.txt"
    if retry.exists():
        lines.append(f"- HTAP microbatch retry — {retry.read_text().strip()}")
    if (root / "host.txt").exists():
        lines.append(f"- Baseline host — {(root / 'host.txt').read_text().strip()}")
    for name in ("native.csv", "churn.csv", "live-model.csv"):
        lines.append(f"- SHA-256 of `{name}` — `{digest(root / name)}`.")
    native = runs["single"]["native"]
    lines.extend([
        "", "## Replay and commits", "",
        f"HTAP native replay took {native['ingest_ms']:,.3f} ms plus {native['drain_ms']:,.3f} ms "
        f"for drain and close, for {ops_per_sec(native['operations'], native_total(native)):,.1f} "
        f"events/s including drain and {native['size_bytes']:,} logical file bytes.",
        "", "| Engine | Mode | Ops/txn | Commit ms | Ops/s | p50 txn ms | p99 txn ms | Checkpoint ms | Bytes |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for run in [old, *runs.values(), *duck.values()]:
        m = run["mutations"][0]
        lines.append(
            f"| {run['engine']} | {m['mode']} | {m['transaction_size']:,} | {m['elapsed_ms']:,.3f} | "
            f"{ops_per_sec(m['operations'], m['elapsed_ms']):,.1f} | "
            f"{m['p50_ms']:.3f} | {m['p99_ms']:.3f} | {m['checkpoint_ms']:.3f} | {m['size_bytes']:,} |"
        )
    lines.extend(["", "HTAP file sizes count the closed database directories after obsolete files have been unlinked."])
    for mode, run in runs.items():
        m = run["mutations"][0]
        if "checkpoint_sample_bytes" in m:
            lines.append(f"The initial {mode} directory sample included {m['checkpoint_sample_bytes'] - m['size_bytes']:,} bytes of files still awaiting unlink.")
    for mode, run in runs.items():
        m = run["mutations"][0]
        b = run["bitmap_churn"]
        lines.extend([
            "",
            f"- {mode} committed {m['wal_group_commits']:,} authoritative WAL groups. "
            f"Bitmap churn invalidated {b['disk_entries_invalidated']:,} disk entries, recorded "
            f"{b['side_mutations']:,} concurrent marks, and transferred {b['side_transfers']:,} "
            "marks to compaction outputs.",
        ])
    lines.extend([
        "", "## Three-way comparisons", "",
        "Times are milliseconds. Speedup is baseline time divided by HTAP time. "
        "The Row LSM baseline used single-operation transactions.",
        "",
        "| Metric | Mode | Cache | Row LSM | HTAP LSM | DuckDB scan | DuckDB indexed | Row/HTAP | Scan/HTAP | Indexed/HTAP |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for row in comparison:
        label = row["query"] or row["metric"]
        lines.append(f"| {label} | {row['htap_mode']} | {row['cache']} | "
                     f"{row['row_lsm_ms']:,.3f} | {row['htap_lsm_ms']:,.3f} | "
                     f"{row['duckdb_scan_ms']:,.3f} | {row['duckdb_indexed_ms']:,.3f} | "
                     f"{row['row_lsm_over_htap']:.2f}× | {row['duckdb_scan_over_htap']:.2f}× | "
                     f"{row['duckdb_indexed_over_htap']:.2f}× |")
    lines.extend([
        "", "## Latency targets", "",
        "Median cold and warm times are evaluated against the targets in "
        "[SPEC-HTAP-REVENGE.md](../SPEC-HTAP-REVENGE.md).",
        "",
        "| Query | Cold target (ms) | Warm target (ms) | Single cold / warm (ms) | Microbatch cold / warm (ms) |",
        "|---|---:|---:|---:|---:|",
    ])
    cold_targets = (15, 80, 1, 0.4, 25, 25, 45)
    warm_targets = (15, 80, 1, 0.25, 25, 25, 45)
    for qid, cold, warm, single, batch in zip(
        QUERY_IDS, cold_targets, warm_targets, runs["single"]["queries"], runs["microbatch"]["queries"],
    ):
        def sample(query):
            cold_ms, warm_ms = median(query, "cold"), median(query, "warm")
            return f"{cold_ms:.3f}{'*' if cold_ms >= cold else ''} / {warm_ms:.3f}{'*' if warm_ms >= warm else ''}"
        lines.append(f"| {qid} | {cold:g} | {warm:g} | {sample(single)} | {sample(batch)} |")
    lines.extend(["", "An asterisk marks a median at or above its target. The raw samples below retain the outliers."])
    lines.extend([
        "", "## HTAP samples and physical scan metrics", "",
        "Read counts are file chunk fetches. Column byte totals cover payload chunks and "
        "checksums. PK and sequence are listed separately. Pruning includes rejected SSTables "
        "and their stripes. Index-only primary counters are zero.",
        "",
        "| Mode | Query | Cache | Samples (ms) | Chunk reads | Stripes fetched | Payload bytes | Raw JSON bytes | Components pruned/total | Stripes pruned/total | Bitmap rows skipped |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for mode, run in runs.items():
        for query in run["queries"]:
            for cache in ("cold", "warm"):
                samples = ", ".join(f"{x:.3f}" for x in query[f"{cache}_ms"])
                stats = query[f"{cache}_scan_metrics"]
                # The CSV retains each repetition, even when physical counts differ.
                def value(field):
                    measured = [m[field] for m in stats]
                    return f"{int(statistics.median(measured)):,}"
                lines.append(
                    f"| {mode} | {query['id']} | {cache} | {samples} | {value('primary_block_reads')} | "
                    f"{value('stripes_read')} | {value('column_bytes_read')} | {value('raw_json_bytes_read')} | "
                    f"{value('components_pruned')}/{value('components_total')} | "
                    f"{value('stripes_pruned')}/{value('stripes_total')} | {value('bitmap_entries_skipped')} |"
                )
    lines.extend(["", "Physical counts in the table are medians. The HTAP CSV has every repetition and per-column read counts.",
                  "", "## Query results", ""])
    for q in runs["single"]["queries"]:
        lines.extend([
            f"### {q['id']}", "",
            "```json",
            json.dumps({"rows": q["rows"], "exact_rows": q["exact_rows"]}, ensure_ascii=False),
            "```", "",
        ])
    lines.extend(["## EXPLAIN ANALYZE", ""])
    for mode, run in runs.items():
        for q in run["queries"]:
            lines.extend([f"### {mode} {q['id']}", "", "```text", q["plan"].strip(), "```", ""])
    lines.extend([
        "## Commands", "", "```sh",
        "cargo test --workspace",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo build --release -p lsm-jsonbench",
        "target/release/lsm-jsonbench run-htap bench-data/jsonbench-run",
        "python3 -B scripts/report_jsonbench_htap.py bench-data/jsonbench-run",
        "```", "",
    ])
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    args = parser.parse_args()
    manifest, old, runs, duck = verify(args.run_dir)
    engine_fields = (
        "engine", "sql_engine", "mode", "metric", "query", "cache", "operations", "elapsed_ms",
        "ops_per_sec", "disk_bytes", "transaction_size", "wal_group_commits", "p50_ms", "p99_ms",
        "rep1_ms", "rep2_ms", "rep3_ms", *SCAN_FIELDS, "results_json", "exact_results_json",
    )
    write_csv(args.docs / "jsonbench-htap-lsm.csv", engine_fields, engine_rows(runs))
    comparison = list(comparison_rows(old, runs, duck))
    write_csv(args.docs / "jsonbench-htap-comparison.csv", tuple(comparison[0]), comparison)
    report = render_report(args.run_dir, manifest, old, runs, duck, comparison)
    (args.docs / "jsonbench-htap-raw-report.md").write_text(report, encoding="utf-8")


if __name__ == "__main__":
    main()
