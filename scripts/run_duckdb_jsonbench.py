#!/usr/bin/env python3
"""Replay the shared Bluesky workload in persistent DuckDB 2.0 databases."""

import argparse
import csv
import itertools
import json
import math
from pathlib import Path
import shutil
import time

import duckdb

COLUMNS = ("pk", "did", "collection", "kind", "operation", "time_us", "raw_json")
TYPES = ("VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "BIGINT", "VARCHAR")
COLUMN_SQL = ", ".join(COLUMNS)
UPDATE_SQL = ", ".join(f"{column} = src.{column}" for column in COLUMNS[1:])
SCHEMA_SQL = ", ".join(f"{col} {typ} NOT NULL" for col, typ in zip(COLUMNS, TYPES))
REPEATS = 3
NATIVE_BATCH = 50_000
MICRO_BATCH = 1_000
ENGINES = ("duckdb-scan", "duckdb-indexed")
MODES = ("single", "microbatch")

MERGE = f"""
    MERGE INTO bluesky dst USING (
        SELECT {COLUMN_SQL} FROM native_events WHERE batch_id = ? AND wave = ? ORDER BY seq
    ) src ON dst.pk = src.pk
    WHEN MATCHED AND src.operation = 'delete' THEN DELETE
    WHEN MATCHED THEN UPDATE SET {UPDATE_SQL}
    WHEN NOT MATCHED AND src.operation <> 'delete' THEN INSERT BY NAME
"""
SCAN_UPDATE = f"UPDATE bluesky SET {', '.join(f'{col} = ?' for col in COLUMNS[1:])} WHERE pk = ?"
INDEXED_UPSERT = f"INSERT OR REPLACE INTO bluesky VALUES ({', '.join('?' for _ in COLUMNS)})"


def ms_since(start):
    return (time.perf_counter() - start) * 1_000


def percentile(sorted_samples, fraction):
    return sorted_samples[math.ceil(len(sorted_samples) * fraction) - 1]


def connect(path):
    return duckdb.connect(str(path), config={"threads": 1, "storage_compatibility_version": "v2.0.0"})


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    temporary.replace(path)


def prepare_native(root, engine, manifest):
    path = root / f"{engine}-native.duckdb"
    results_path = root / f"{engine}-native.json"
    if path.exists():
        if results_path.exists():
            return path, json.loads(results_path.read_text())
        raise FileExistsError(f"incomplete native replay at {path}")

    indexed = engine == "duckdb-indexed"
    with connect(path) as conn:
        started = time.perf_counter()
        pk = ", PRIMARY KEY (pk)" if indexed else ""
        conn.execute(f"CREATE TABLE bluesky ({SCHEMA_SQL}{pk})")
        if indexed:
            conn.execute("CREATE INDEX idx_did ON bluesky(did)")
        columns = dict(zip(COLUMNS, TYPES))
        force_strings = [col for col in COLUMNS if col != "time_us"]
        conn.execute(
            f"""
            CREATE TEMP TABLE native_events AS
            WITH input AS (
                SELECT *, row_number() OVER () AS seq
                FROM read_csv(?, header = true, columns = {columns},
                              force_not_null = {force_strings}, parallel = false)
            ), numbered AS (
                SELECT *, (seq - 1) // {NATIVE_BATCH} AS batch_id FROM input
            )
            SELECT *, row_number() OVER (PARTITION BY batch_id, pk ORDER BY seq) AS wave
            FROM numbered
            """,
            [str(root / "native.csv")],
        )
        batches = conn.execute("""
            SELECT batch_id, max(wave), count(*) FROM native_events GROUP BY batch_id ORDER BY batch_id
        """).fetchall()
        operations = sum(count for _, _, count in batches)
        if operations != manifest["events"]:
            raise ValueError(f"{engine}: expected {manifest['events']} native events, got {operations}")
        for batch, waves, _ in batches:
            # Multiple events for one key execute in separate waves inside
            # the same transaction. Distinct keys commute within that batch.
            conn.execute("BEGIN")
            for wave in range(1, waves + 1):
                conn.execute(MERGE, [batch, wave])
            conn.execute("COMMIT")
            print(f"{engine} native batch {batch + 1}/{len(batches)}", flush=True)
        ingest_ms = ms_since(started)
        started = time.perf_counter()
        conn.execute("CHECKPOINT")
        drain_ms = ms_since(started)
        count = conn.execute("SELECT count(*) FROM bluesky").fetchone()[0]
        if count != manifest["native_live"]:
            raise ValueError(f"{engine}: expected {manifest['native_live']} native live rows, got {count}")
    result = {
        "operations": operations,
        "ingest_ms": ingest_ms,
        "drain_ms": drain_ms,
        "size_bytes": path.stat().st_size,
    }
    write_json(results_path, result)
    return path, result


def read_churn(root, manifest):
    with (root / "churn.csv").open(newline="", encoding="utf-8") as source:
        reader = csv.reader(source)
        if tuple(next(reader)) != COLUMNS:
            raise ValueError("unexpected churn schema")
        rows = [(*row[:5], int(row[5]), row[6]) for row in reader]
    counts = {op: sum(row[4] == op for row in rows) for op in ("update", "delete")}
    if counts != {"update": manifest["historical_edits"], "delete": manifest["historical_deletes"]}:
        raise ValueError(f"churn counts did not match the manifest: {counts}")
    if len(rows) != sum(counts.values()) or len({row[0] for row in rows}) != len(rows):
        raise ValueError("churn must name each existing key exactly once")
    return rows


def apply_churn(path, engine, mode, rows):
    indexed = engine == "duckdb-indexed"
    size = 1 if mode == "single" else MICRO_BATCH
    elapsed = []
    with connect(path) as conn:
        if mode == "microbatch":
            conn.execute(f"CREATE TEMP TABLE changes ({SCHEMA_SQL})")
        started = time.perf_counter()
        for offset in range(0, len(rows), size):
            transaction = time.perf_counter()
            if mode == "single":
                row = rows[offset]
                if row[4] == "delete":
                    conn.execute("DELETE FROM bluesky WHERE pk = ?", [row[0]])
                elif indexed:
                    conn.execute(INDEXED_UPSERT, row)
                else:
                    # Churn edits are guaranteed to target an existing key.
                    # The scan table has no unique index for OR REPLACE.
                    conn.execute(SCAN_UPDATE, (*row[1:], row[0]))
            else:
                batch = rows[offset:offset + size]
                conn.execute("BEGIN")
                conn.execute("DELETE FROM changes")
                projection = ", ".join(f"unnest(?::{typ}[])" for typ in TYPES)
                conn.execute(f"INSERT INTO changes SELECT {projection}", list(zip(*batch)))
                conn.execute("DELETE FROM bluesky USING changes WHERE bluesky.pk = changes.pk AND changes.operation = 'delete'")
                if indexed:
                    conn.execute(f"INSERT OR REPLACE INTO bluesky SELECT {COLUMN_SQL} FROM changes WHERE operation = 'update'")
                else:
                    conn.execute(f"UPDATE bluesky dst SET {UPDATE_SQL} FROM changes src WHERE dst.pk = src.pk AND src.operation = 'update'")
                conn.execute("COMMIT")
            elapsed.append(ms_since(transaction))
            if (offset + size) % 5_000 == 0:
                print(f"{engine} {mode} historical {offset + size}/{len(rows)}", flush=True)
        elapsed_ms = ms_since(started)
        started = time.perf_counter()
        conn.execute("CHECKPOINT")
        checkpoint_ms = ms_since(started)
    elapsed.sort()
    return {
        "mode": mode,
        "operations": len(rows),
        "transaction_size": size,
        "elapsed_ms": elapsed_ms,
        "checkpoint_ms": checkpoint_ms,
        "p50_ms": percentile(elapsed, 0.50),
        "p99_ms": percentile(elapsed, 0.99),
        "size_bytes": path.stat().st_size,
    }


def query_rows(conn, sql):
    started = time.perf_counter()
    rows = conn.execute(sql).fetchall()
    return rows, ms_since(started)


def query_sql(sql):
    # JQ6-json extracts only the Bluesky text string; missing text is NULL.
    return sql.replace("json_get_str(", "json_extract_string(")


def run_queries(path, engine, mode, manifest):
    measurements = []
    for query in manifest["queries"]:
        sql = query_sql(query["sql"])
        cold_ms, warm_ms = [], []
        reference = None
        for _ in range(REPEATS):
            # Reopening a connection to the persistent file starts a fresh
            # DuckDB buffer manager. The OS filesystem cache is still warm.
            with connect(path) as conn:
                cold, elapsed = query_rows(conn, sql)
                cold_ms.append(elapsed)
                warm, elapsed = query_rows(conn, sql)
                warm_ms.append(elapsed)
            if reference is None:
                reference = cold
            if cold != reference or warm != reference:
                raise ValueError(f"{engine} {mode} inconsistent results for {query['id']}")
        with connect(path) as conn:
            exact_rows, _ = query_rows(conn, query_sql(query["exact_sql"]))
        with connect(path) as conn:
            plan = "\n".join(value for _, value in conn.execute(f"EXPLAIN ANALYZE {sql}").fetchall())
        print(f"{engine} {mode} {query['id']} cold {cold_ms} ms, warm {warm_ms} ms", flush=True)
        measurements.append({
            "id": query["id"], "cold_ms": cold_ms, "warm_ms": warm_ms,
            "rows": reference, "exact_rows": exact_rows, "plan": plan,
        })
    return measurements


def verify_live_rows(path, model_path):
    with connect(path) as conn, model_path.open(newline="", encoding="utf-8") as source:
        reader = csv.reader(source)
        if tuple(next(reader)) != COLUMNS:
            raise ValueError("unexpected reference model schema")
        result = conn.execute(f"SELECT {COLUMN_SQL} FROM bluesky ORDER BY pk")
        actual = itertools.chain.from_iterable(iter(lambda: result.fetchmany(8192), []))
        count = 0
        for count, (expected, row) in enumerate(itertools.zip_longest(reader, actual), start=1):
            if expected is None or row != (*expected[:5], int(expected[5]), expected[6]):
                raise ValueError(f"{path.name}: live row {count} differs from the reference model")
    return count


def run(root, engines, modes):
    manifest = json.loads((root / "manifest.json").read_text())
    rows = read_churn(root, manifest)
    for engine in engines:
        native_path, native = prepare_native(root, engine, manifest)
        for mode in modes:
            path = root / f"{engine}-{mode}.duckdb"
            output = root / f"{engine}-{mode}.json"
            if path.exists() or output.exists():
                raise FileExistsError(f"benchmark state already exists for {engine} {mode}")
            shutil.copyfile(native_path, path)
            mutation = apply_churn(path, engine, mode, rows)
            queries = run_queries(path, engine, mode, manifest)
            live = verify_live_rows(path, root / "live-model.csv")
            if live != manifest["live"]:
                raise ValueError(f"{engine} {mode}: verified {live} live rows, expected {manifest['live']}")
            with connect(path) as conn:
                version = conn.execute("SELECT version()").fetchone()[0]
            write_json(output, {
                "engine": engine, "sql_engine": f"DuckDB {version}",
                "native": native, "mutations": [mutation], "queries": queries, "live": live,
            })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, default=Path("bench-data/jsonbench-run"))
    parser.add_argument("--engine", choices=ENGINES, action="append")
    parser.add_argument("--mode", choices=MODES, action="append")
    args = parser.parse_args()
    run(args.run_dir, args.engine or ENGINES, args.mode or MODES)


if __name__ == "__main__":
    main()
