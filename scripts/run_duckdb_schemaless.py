#!/usr/bin/env python3
"""Build and measure the Stage 6 DuckDB baselines (duckdb==2.0.1)."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
import shutil
import time

import duckdb

ENGINES = ("JSON", "VARCHAR", "Struct")
CSV_TYPES = {
    "pk": "VARCHAR", "did": "VARCHAR", "collection": "VARCHAR", "kind": "VARCHAR",
    "operation": "VARCHAR", "time_us": "BIGINT", "raw_json": "VARCHAR",
}
PREDICATE = 1732207132789926
EXPECTED_ROWS = 943_687


def connect(path, read_only=False):
    conn = duckdb.connect(str(path), read_only=read_only, config={"threads": 1})
    assert conn.execute("SELECT current_setting('threads')").fetchone() == (1,)
    return conn


def elapsed(start):
    return (time.perf_counter() - start) * 1000


def build(source, work):
    footprints = []
    replay = work / "replay.duckdb"
    with connect(replay) as conn:
        start = time.perf_counter()
        for name in ("native", "churn"):
            conn.execute(f"""
                CREATE TABLE {name} AS SELECT pk, operation, time_us, raw_json,
                    row_number() OVER () AS seq
                FROM read_csv(?, columns = {CSV_TYPES}, header = true, parallel = false)
            """, [str(source / f"{name}.csv")])
        assert conn.execute("SELECT count(*) FROM native").fetchone() == (1_000_000,)
        assert conn.execute("""
            SELECT count(*) FILTER (WHERE operation = 'update'),
                   count(*) FILTER (WHERE operation = 'delete') FROM churn
        """).fetchone() == (37_500, 12_500)
        conn.execute("""
            CREATE TABLE live AS
            WITH events AS (
                SELECT * FROM native UNION ALL
                SELECT pk, operation, time_us, raw_json, seq + 1000000 FROM churn
            ), latest AS (
                SELECT * FROM events QUALIFY row_number() OVER (PARTITION BY pk ORDER BY seq DESC) = 1
            )
            SELECT pk, raw_json FROM latest WHERE operation IS DISTINCT FROM 'delete' ORDER BY time_us, seq
        """)
        assert conn.execute("SELECT count(*) FROM live").fetchone() == (EXPECTED_ROWS,)
        mismatches = conn.execute(f"""
            SELECT count(*) FROM live FULL JOIN
                read_csv(?, columns = {CSV_TYPES}, header = true, parallel = false) AS model
                USING (pk)
            WHERE live.raw_json IS DISTINCT FROM model.raw_json
        """, [str(source / "live-model.csv")]).fetchone()[0]
        if mismatches:
            raise ValueError(f"replay has {mismatches} per-key differences against the live model")
        replay_ms = elapsed(start)
        for kind in ENGINES[:2]:
            db = work / f"{kind}.duckdb"
            escaped = str(db).replace("'", "''")
            conn.execute(f"ATTACH '{escaped}' AS result")
            start = time.perf_counter()
            conn.execute(f"CREATE TABLE result.events AS SELECT pk, raw_json::{kind} AS doc FROM live")
            conn.execute("CHECKPOINT result")
            conn.execute("DETACH result")
            footprints.append((f"DuckDB-2.0.1-{kind}", EXPECTED_ROWS, db.stat().st_size, "", elapsed(start)))
            print(f"DuckDB {kind} built", flush=True)
        ndjson = work / "live.ndjson"
        with ndjson.open("w", encoding="utf-8") as target:
            raw = conn.execute("SELECT raw_json FROM live")
            while batch := raw.fetchmany(8192):
                target.writelines(doc + "\n" for (doc,) in batch)
    db = work / "Struct.duckdb"
    with connect(db) as conn:
        start = time.perf_counter()
        # Keep actual inferred types, including DuckDB's automatic JSON
        # fallback for heterogeneous values. Full sampling catches rare types.
        conn.execute("""
            CREATE TABLE events AS
            SELECT * FROM read_json_auto(?, format = 'newline_delimited', sample_size = -1,
                map_inference_threshold = -1, field_appearance_threshold = 0.0)
        """, [str(ndjson)])
        assert conn.execute("SELECT count(*) FROM events").fetchone() == (EXPECTED_ROWS,)
        conn.execute("CHECKPOINT")
        footprints.append(("DuckDB-2.0.1-Struct", EXPECTED_ROWS, db.stat().st_size, "", elapsed(start)))
        (work / "duckdb-struct-schema.txt").write_text(
            "\n".join(f"{name}: {typ}" for name, typ, *_ in conn.execute("DESCRIBE events").fetchall()) + "\n"
        )
    print(f"DuckDB replay {replay_ms:.1f} ms, Struct built", flush=True)
    with (work / "duckdb-footprint.csv").open("w", newline="") as dst:
        writer = csv.writer(dst)
        writer.writerows(footprints)


def queries(kind):
    if kind == "Struct":
        collection = 'commit.collection'
        did = 'did'
        time_us = 'time_us'
        text = 'commit.record.text'
        langs = 'commit.record.langs'
        embed = 'commit.record.embed."$type"'
        facets = 'flatten(list_transform(commit.record.facets, lambda facet: list_transform(facet.features, lambda feature: feature."$type")))'
        subject = 'json_type(commit.record.subject::JSON)'
    else:
        def string(path):
            return f"json_extract_string(doc, '{path}')"
        collection = string("$.commit.collection")
        did = string("$.did")
        time_us = f"try_cast({string('$.time_us')} AS BIGINT)"
        text = string("$.commit.record.text")
        langs = string("$.commit.record.langs[*]")
        embed = string('$.commit.record.embed."$type"')
        facets = string('$.commit.record.facets[*].features[*]."$type"')
        subject = "json_type(doc, '$.commit.record.subject')"
    return (
        f"SELECT {collection} AS key, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST",
        f"SELECT count(DISTINCT {did}) FROM events",
        f"SELECT count(*) FROM events WHERE {time_us} >= {PREDICATE} AND {text} <> ''",
        f"SELECT count(*) FROM events WHERE list_contains({langs}, 'en')",
        f"SELECT {embed} AS key, count(*) FROM events WHERE key IS NOT NULL GROUP BY 1 ORDER BY 1",
        f"SELECT key, count(*) FROM (SELECT unnest({facets}) AS key FROM events) WHERE key IS NOT NULL GROUP BY 1 ORDER BY 1",
        f"SELECT CASE tag WHEN 'OBJECT' THEN 'object' ELSE 'str' END, count(*) FROM (SELECT {subject} AS tag FROM events) WHERE tag IN ('OBJECT', 'VARCHAR') GROUP BY 1 ORDER BY 1",
    )


def measure(work):
    outputs = {}
    with (work / "duckdb-queries.csv").open("w", newline="") as dst:
        writer = csv.writer(dst)
        for kind in ENGINES:
            name = f"DuckDB-2.0.1-{kind}"
            results = []
            for index, sql in enumerate(queries(kind), start=1):
                expected = None
                for pair in range(1, 4):
                    # Closing the last connection drops DuckDB's buffer cache.
                    # The operating system's file cache stays uncontrolled.
                    with connect(work / f"{kind}.duckdb", read_only=True) as conn:
                        for cache in ("cold", "warm"):
                            start = time.perf_counter()
                            actual = conn.execute(sql).fetchall()
                            millis = elapsed(start)
                            if expected is None:
                                expected = actual
                            if actual != expected:
                                raise ValueError((name, index, expected, actual))
                            writer.writerow((name, f"SQ{index}", pair, cache, f"{millis:.6f}", "", "", sum(row[-1] for row in actual)))
                results.append(expected)
                print(f"{name} SQ{index}: {expected}", flush=True)
            outputs[name] = results
    (work / "duckdb-results.json").write_text(json.dumps(outputs, ensure_ascii=False, indent=2) + "\n")


def read_rows(path):
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.reader(source))


def write_rows(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as target:
        writer = csv.writer(target, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def export(duck_work, rust_work, docs):
    rust = json.loads((rust_work / "rust-results.json").read_text())
    duck = json.loads((duck_work / "duckdb-results.json").read_text())
    results = rust | duck
    reference = results["asterix-lsm-Schemaless"]
    for engine, answer in results.items():
        if answer != reference:
            mismatches = [f"SQ{i}" for i, (a, b) in enumerate(zip(reference, answer), 1) if a != b]
            raise ValueError(f"{engine} parity failure: {', '.join(mismatches)}")
    samples = read_rows(rust_work / "rust-queries.csv") + read_rows(duck_work / "duckdb-queries.csv")
    expected = Counter(
        (engine, f"SQ{i}", str(pair), state)
        for engine in results for i in range(1, 8) for pair in range(1, 4) for state in ("cold", "warm")
    )
    if len(results) != 5 or any(len(result) != 7 for result in results.values()):
        raise ValueError("expected seven queries on each of five engines")
    if Counter(tuple(row[:4]) for row in samples) != expected:
        raise ValueError("incomplete or duplicate query samples")
    for sample in samples:
        answer = results[sample[0]][int(sample[1][2:]) - 1]
        if int(sample[-1]) != sum(row[-1] for row in answer):
            raise ValueError(f"wrong query total in {sample}")
        sample.append(json.dumps(answer, ensure_ascii=False, separators=(",", ":")))
    docs.mkdir(parents=True, exist_ok=True)
    write_rows(docs / "stage6-schemaless-queries.csv", (
        "engine", "query", "pair", "cache", "wall_ms", "engine_page_bytes_read",
        "units_pruned", "result_total", "exact_result_json",
    ), samples)

    footprints = read_rows(rust_work / "rust-footprint.csv") + read_rows(rust_work / "pax-footprint.csv")
    footprints += read_rows(duck_work / "duckdb-footprint.csv")
    live_bytes = (duck_work / "live.ndjson").stat().st_size
    footprints.insert(1, ("Raw-NDJSON-Live", EXPECTED_ROWS, live_bytes, "", ""))
    write_rows(docs / "stage6-schemaless-footprint.csv", (
        "engine", "rows", "file_bytes", "page_zero_bytes", "build_ms",
    ), footprints)

    compaction = read_rows(rust_work / "compaction.csv")
    stress = read_rows(rust_work / "stress.csv")
    ablation = [
        ("compaction", method, 512, EXPECTED_ROWS, "", "", "cold", ms, read, "", output, "", "",
         input_bytes, invalidations, runs, EXPECTED_ROWS, "")
        for method, ms, input_bytes, output, read, invalidations, runs in compaction
    ] + [
        ("schema_explosion", "project_variant", cap, rows, fields, key, cache, ms, read, meta,
         size, overflow, build, "", "", "", count, total)
        for cap, rows, fields, key, cache, ms, read, meta, size, overflow, build, count, total in stress
    ]
    write_rows(docs / "stage6-schemaless-ablation.csv", (
        "experiment", "method", "max_dynamic_paths", "rows", "fields_per_doc", "projected_key",
        "cache", "wall_ms", "engine_page_bytes_read", "page_zero_bytes", "file_bytes",
        "overflow_rows", "build_ms", "input_bytes", "bitmap_invalidations", "input_runs",
        "verified_rows", "result_sum",
    ), ablation)
    shutil.copyfile(rust_work / "schema.csv", docs / "stage6-schemaless-schema.csv")
    print(f"Exact parity for all {len(samples)} samples across {len(results)} engines", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("bench-data/jsonbench-run"))
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--phase", choices=("build", "measure", "export", "all"), default="all")
    parser.add_argument("--rust-work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    args = parser.parse_args()
    if duckdb.__version__ != "2.0.1":
        parser.error(f"DuckDB 2.0.1 required, found {duckdb.__version__}")
    args.work.mkdir(parents=True, exist_ok=True)
    if args.phase in ("build", "all"):
        build(args.source, args.work)
    if args.phase in ("measure", "all"):
        measure(args.work)
    if args.phase == "export":
        export(args.work, args.rust_work, args.docs)


if __name__ == "__main__":
    main()
