#!/usr/bin/env python3
"""Append verified DuckDB measurements to a completed Rust Stage 17 run."""

import argparse
import csv
import json
import math
from pathlib import Path
import re
import statistics
import tempfile
import time

import duckdb

from run_duckdb_stage11_grand import (
    ROOT, VERSION, build, connect, literal, parallel, percentile, raw_value, require,
)
from stage17_results import CORPORA, ENGINES, FILES, MANIFEST, QUERIES, read_results


def token_predicate(column, term):
    # Fold the constant term instead of translating every byte in every log
    # message. Unicode case-insensitive regexes would also match e.g. K for k.
    require(re.fullmatch(r"[a-z0-9]{2,64}", term), f"invalid token {term!r}")
    word = "".join(f"[{ch}{ch.upper()}]" if ch.isalpha() else ch for ch in term)
    return f"regexp_matches({column}, '(^|[^A-Za-z0-9]){word}([^A-Za-z0-9]|$)', 'c')"


def statements(spec, layout):
    fields = spec["fields"]

    def column(name):
        return f"c_{name}" if layout == "Struct" else f"({raw_value(name, fields)})"

    predicates = (
        f"{column('point')} = {literal(spec['point'])}",
        token_predicate(column("text"), spec["rare_token"]),
        f"{column(spec['prefix_field'])} LIKE {literal(spec['prefix'] + '%')}",
    )
    sql = [f"SELECT count(*) FROM events WHERE {predicate}" for predicate in predicates]
    # Keep the original Stage 15 arithmetic. DuckDB's / on integers gives a
    # float, so only bucket division becomes //. SLA division remains floating.
    for query in spec["queries"][3:]:
        text = query["sql"]
        for name, field in fields.items():
            if field["kind"] == "integer":
                udf = f"json_get_i64(_doc, '$.{field['path']}')"
                text = text.replace(udf, column(name))
        if query["metric"] in ("BS3-SecBucketAgg", "BGL3-HourRollup"):
            text = text.replace(" / ", " // ")
        require("_doc" not in text, f"untranslated expression {text}")
        sql.append(text)
    return sql


def equal(expected, actual):
    if type(expected) is not type(actual):
        return False
    if isinstance(expected, float):
        return math.isfinite(actual) and math.isclose(expected, actual, rel_tol=1e-9)
    return expected == actual


def verify(query, rows):
    expected = query["expected"]
    if query["archetype"] == "analytical-rollup":
        rows.sort(key=lambda row: (row[0] is not None, row[0]))
    label = query["id"]
    require(len(rows) == len(expected), f"{label}: wanted {len(expected)} rows, got {len(rows)}")
    for i, (a, b) in enumerate(zip(expected, rows, strict=True)):
        if len(a) != len(b) or not all(map(equal, a, b)):
            raise ValueError(f"{label} group {i}: expected {a}, got {b}")


def prepare(db, sql, queries):
    plans = []
    for i, (text, query) in enumerate(zip(sql, queries, strict=True)):
        db.execute(f"PREPARE q{i} AS {text}")
        plans.append(f"EXECUTE q{i}")
        verify(query, db.execute(plans[-1]).fetchall())
    return plans


def latency(path, sql, queries, samples, info):
    with connect(path, 8, read_only=True) as db:
        plans = prepare(db, sql, queries)
        for plan, query in zip(plans, queries, strict=True):
            times = []
            for _ in range(samples):
                start = time.perf_counter()
                rows = db.execute(plan).fetchall()
                times.append((time.perf_counter() - start) * 1000)
                verify(query, rows)
            yield dict(**info, query=query["id"], archetype=query["archetype"], threads=8,
                       cache_mode="warm", median_ms=statistics.median(times),
                       p95_ms=percentile(sorted(times), .95), verified="true")


def serving(path, sql, queries, seconds, info):
    def worker(index, gate, deadline, cancelled):
        with shared.cursor() as cursor:
            plans = prepare(cursor, sql, queries)
            times = []
            gate.wait()
            while not cancelled.is_set() and (start := time.perf_counter()) < deadline():
                slot = index % len(queries)
                rows = cursor.execute(plans[slot]).fetchall()
                end = time.perf_counter()
                verify(queries[slot], rows)
                if end <= deadline():
                    times.append((end - start) * 1000)
                index += 1
            return times

    # One thread per request, as in the Rust 8-client run. Each cursor owns
    # its prepared statements, and the database and buffer pool are shared.
    with connect(path, 1, read_only=True) as shared:
        times = sorted(t for group in parallel(8, seconds, worker) for t in group)
    require(times, "no requests completed within the shared deadline")
    return dict(**info, clients=8, duration_s=seconds, total_queries=len(times),
                qps=len(times) / seconds, p50_ms=percentile(times, .5),
                p95_ms=percentile(times, .95), p99_ms=percentile(times, .99), verified="true")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path(tempfile.gettempdir()) / "asterix-stage17-work")
    parser.add_argument("--out", "--docs", type=Path, help="Rust CSV directory")
    args = parser.parse_args()
    require(duckdb.__version__ == VERSION, f"expected DuckDB {VERSION}, got {duckdb.__version__}")
    manifest = json.loads((args.work / MANIFEST).read_text())
    require(manifest["version"] == 1 and manifest["exact_parity"] and
            manifest["threads"] == manifest["clients"] == 8, "invalid Stage 17 manifest")
    out = args.out or (args.work / "fixture/results" if manifest["fixture"] else ROOT / "docs/stage17")
    require(json.loads((out / MANIFEST).read_text()) == manifest, "work and CSV snapshots differ")
    rust = read_results(out, manifest, rust_only=True)
    footprints, latencies, rates = measured = ([], [], [])
    for corpus in CORPORA:
        spec = manifest["corpora"][corpus]
        source = args.work / spec["ndjson"]
        queries = spec["queries"]
        require(tuple(q["id"] for q in queries) == QUERIES, f"{corpus}: invalid query matrix")
        for engine in ENGINES[3:]:
            print(corpus, engine, flush=True)
            layout = engine.rsplit("-", 1)[1]
            info = dict(corpus=corpus, rows=spec["rows"], engine=engine)
            sql = statements(spec, layout)
            # Use Stage 11's exact PK + JSON schema and typed projections.
            # Keep the checkpointed database beside the input after verification.
            with tempfile.TemporaryDirectory(dir=source.parent) as tmp:
                path = Path(tmp) / f"{corpus}-{engine}.duckdb"
                result = build(path, source, spec, layout, 8, corpus, engine)
                result["rows"] = spec["rows"]
                result["build_8t_s"] = result.pop("build_8t_secs")
                footprints.append(result)
                latencies.extend(latency(path, sql, queries, manifest["samples"], info))
                if layout == "Struct":
                    rates.append(serving(path, sql, queries, manifest["qps_duration_s"], info))
                path.replace(source.parent / path.name)

    # A rerun replaces only DuckDB rows. Validate all files before publication.
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        draft = Path(tmp)
        for name, old, new in zip(FILES, rust, measured, strict=True):
            with (draft / name).open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=list(next(iter(old.values()))))
                writer.writeheader()
                writer.writerows(old.values())
                writer.writerows(new)
        read_results(draft, manifest)
        for name in FILES:
            (draft / name).replace(out / name)
    print(f"Verified both DuckDB layouts and 8-client Struct QPS in {out}")


if __name__ == "__main__":
    main()
