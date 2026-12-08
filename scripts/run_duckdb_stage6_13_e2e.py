#!/usr/bin/env python3
"""Benchmark DuckDB 2.0.1 on the Stage 6.13 corpus and publish the five-engine results."""

import argparse
from array import array
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import json
import math
import mmap
import os
from pathlib import Path
import platform
import statistics
import tempfile
import threading
import time

import duckdb

from run_duckdb_stage6_12_e2e import (
    SEED, THREADS, check_lookup, connect, encode, random_index, require, verify_answer,
)

RUST = ("ASTRSC05-15K", "Tantivy-0.27.0-JSON-MultiSeg", "Tantivy-0.27.0-JSON-1Seg")
DUCK = ("DuckDB-2.0.1-JSON", "DuckDB-2.0.1-Struct")
FILES = tuple(f"stage6.13-multicorpus-{name}.csv" for name in ("footprint", "intra", "qps"))
REPORT = "stage6.13-multicorpus-raw-report.md"
CORPORA = {
    "http_logs": (2_708_746, (893_964_617, 894_225_595), "@timestamp"),
    "bgl": (4_747_963, (1_117_838_570, 1_136_390_405), "timestamp"),
}
QUERY_IDS = {"http_logs": ("HQ1", "HQ2", "HQ3", "HQ4"), "bgl": ("BQ1", "BQ2", "BQ3", "BQ4")}
SERVING = {
    "http_logs": ("HQ1", "HQ3", "HQ4", "HTTP-PointLookup"),
    "bgl": ("BQ1", "BQ3", "BQ4", "BGL-PointLookup"),
}
HTTP_WINDOW = 894_221_995
BGL_WINDOW = 1_135_785_605
CLIENTS = (1, 4, 8)
SECONDS = 5.0


def load_rust(work):
    name = (work / "stage613-latest").read_text(encoding="utf-8").strip()
    require(name.startswith("stage613-") and name.removeprefix("stage613-").isdigit(),
            "invalid Stage 6.13 run pointer")
    run = work / name
    manifest = json.loads((run / "oracle.json").read_text(encoding="utf-8"))
    require(name == f"stage613-{manifest['run_id']}" and manifest["corpora"].keys() == CORPORA.keys(),
            "Stage 6.13 manifest does not match the Rust run")
    files = []
    for name in FILES:
        with (run / name).open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            files.append((reader.fieldnames, list(reader)))
    return run, manifest["corpora"], files


def prepare(corpus, source, structured, spec):
    # Recompute the oracle independently of the Rust parser and all query engines.
    rows, bounds, timestamp = CORPORA[corpus]
    counts, sums, recent, fatal = Counter(), Counter(), Counter(), Counter()
    distinct = set()
    recent_size = 0
    offsets = array("Q", [0])
    digest = hashlib.sha256()
    previous = bounds[0]
    with source.open("rb") as stream, structured.open("wb") as target:
        for row_id, line in enumerate(stream):
            digest.update(line)
            row = json.loads(line)
            doc = row["doc"]
            ts = doc[timestamp]
            require(row["pk"] == f"{ts:012}:{row_id:08}" and ts >= previous
                    and (row_id != 0 or ts == bounds[0]),
                    f"{corpus} invalid PK or timestamp at ordinal {row_id}")
            previous = ts
            if corpus == "http_logs":
                status, size = doc["status"], doc["size"]
                counts[status] += 1
                sums[status] += size
                distinct.add(doc["clientip"])
                if ts >= HTTP_WINDOW:
                    recent[None] += 1
                    recent_size += size
            else:
                level = doc["level"]
                counts[level] += 1
                distinct.add(doc["node"])
                if ts >= BGL_WINDOW:
                    recent[level] += 1
                if level == "FATAL":
                    fatal[doc["component"]] += 1
            # Carry the original document as JSON text alongside the nested
            # object read_json_auto uses to infer the structured columns.
            prefix, raw = split_row(line)
            payload = encode(raw.decode("utf-8")).encode("utf-8")
            target.write(prefix + b',"payload":' + payload + b',"doc":' + raw + b'}\n')
            offsets.append(offsets[-1] + len(line))
    require(spec["documents"] == rows == len(offsets) - 1
            and spec["timestamp_bounds"] == list(bounds) and previous == bounds[1],
            f"{corpus} count or timestamp bounds mismatch")
    if corpus == "http_logs":
        answers = [
            [[key, counts[key], sums[key]] for key in sorted(counts)],
            [[len(distinct)]],
            [[recent[None], recent_size]],
            [[counts[404], sums[404]]],
        ]
    else:
        answers = [sorted_groups(counts), [[len(distinct)]], sorted_groups(recent), sorted_groups(fatal)]
    require(dict(zip(QUERY_IDS[corpus], answers)) == spec["answers"],
            f"{corpus} independently recomputed oracle mismatch")
    return offsets, digest.hexdigest()


def sorted_groups(counts):
    return [[key, counts[key]] for key in sorted(counts)]


def split_row(line):
    prefix, raw = line.removesuffix(b"}\n").split(b',"doc":', 1)
    return prefix, raw


def probe(documents, offsets, index):
    prefix, raw = split_row(documents[offsets[index]:offsets[index + 1]])
    return prefix.removeprefix(b'{"pk":"').removesuffix(b'"').decode("ascii"), raw.decode("utf-8")


def queries(corpus, structured):
    def field(name, numeric=False):
        if structured:
            return '"' + name + '"'
        expr = f"json_extract_string(doc, '$.\"{name}\"')"
        return f"{expr}::BIGINT" if numeric else expr

    if corpus == "http_logs":
        status, size, ts = (field(name, numeric=True) for name in ("status", "size", "@timestamp"))
        client = field("clientip")
        statements = (
            f"SELECT {status}, count(*), sum({size}) FROM events GROUP BY 1 ORDER BY 1",
            f"SELECT count(DISTINCT {client}) FROM events",
            f"SELECT count(*), sum({size}) FROM events WHERE {ts} >= {HTTP_WINDOW}",
            f"SELECT count(*), sum({size}) FROM events WHERE {status} = 404",
        )
    else:
        level, node, component = (field(name) for name in ("level", "node", "component"))
        ts = field("timestamp", numeric=True)
        statements = (
            f"SELECT {level}, count(*) FROM events GROUP BY 1 ORDER BY 1",
            f"SELECT count(DISTINCT {node}) FROM events",
            f"SELECT {level}, count(*) FROM events WHERE {ts} >= {BGL_WINDOW} GROUP BY 1 ORDER BY 1",
            f"SELECT {component}, count(*) FROM events WHERE {level} = 'FATAL' GROUP BY 1 ORDER BY 1",
        )
    return dict(zip(QUERY_IDS[corpus], statements))


def build(path, corpus, engine, source, structured, point, documents, offsets):
    started = time.perf_counter()
    with connect(path, 8) as db:
        if engine == DUCK[0]:
            db.execute("""
                CREATE TABLE events AS SELECT pk, doc
                FROM read_json(?, format = 'newline_delimited', columns = {'pk':'VARCHAR','doc':'JSON'})
            """, [str(source)])
        else:
            db.execute("""
                CREATE TABLE events AS SELECT pk, payload::JSON AS payload, doc.*
                FROM read_json_auto(?, format = 'newline_delimited', sample_size = -1,
                    map_inference_threshold = -1, field_appearance_threshold = 0.0)
            """, [str(structured)])
        db.execute("CREATE UNIQUE INDEX events_pk ON events USING ART (pk)")
        db.execute("CHECKPOINT")
    ingest_ms = (time.perf_counter() - started) * 1000
    require(not path.with_suffix(".duckdb.wal").exists(), "settled DuckDB still has a WAL")
    size = path.stat().st_size
    started = time.perf_counter()
    db = connect(path, 1, read_only=True)
    open_ms = (time.perf_counter() - started) * 1000
    with db:
        count = db.execute("SELECT count(*) FROM events").fetchone()[0]
        require(count == CORPORA[corpus][0], f"{engine} {corpus} row count mismatch")
        for i in (*range(0, count, 8191), count - 1):
            pk, raw = probe(documents, offsets, i)
            check_lookup(db.execute(point, [pk]).fetchall(), pk, raw)
        first_pk, _ = probe(documents, offsets, 0)
        explain = db.execute("EXPLAIN ANALYZE " + point, [first_pk]).fetchall()
        require("Index Scan" in str(explain), f"{engine} {corpus} query did not use the ART index")
    print(f"{corpus} {engine} 8T ingest {ingest_ms:.1f} ms", flush=True)
    return dict(corpus=corpus, engine=engine, threads=8, live_docs=count, bytes=size,
                mb=size / 1e6, ingest_ms=ingest_ms, docs_per_s=count * 1000 / ingest_ms,
                open_ms=open_ms, components="")


def measure_intra(path, corpus, engine, sql, answers, method):
    output = []
    for threads in THREADS:
        for query, statement in sql.items():
            expected = answers[query]
            for pair in range(1, 4):
                with connect(path, threads, read_only=True) as db:
                    for cache in ("cold", "warm"):
                        started = time.perf_counter()
                        result = db.execute(statement).fetchall()
                        millis = (time.perf_counter() - started) * 1000
                        verify_answer(result, expected, engine, f"{query} {threads}T {cache} pair {pair}")
                        output.append(dict(
                            corpus=corpus, engine=engine, query=query, threads=threads, pair=pair,
                            cache=cache, elapsed_ms=millis, method=method,
                            exact_result_json=encode(expected),
                        ))
        print(f"{corpus} {engine} {threads}T intra-query verified", flush=True)
    return output


def measure_serving(path, corpus, engine, sql, point, answers, documents, offsets, method):
    output = []
    with connect(path, 1, read_only=True) as db:
        for query in SERVING[corpus]:
            is_point = query.endswith("PointLookup")
            statement = point if is_point else sql[query]
            for readers in CLIENTS:
                deadline = 0.0

                def start_window():
                    nonlocal deadline
                    deadline = time.perf_counter() + SECONDS

                gate = threading.Barrier(readers, action=start_window)

                def client(client_id):
                    samples = []
                    state = SEED ^ client_id
                    try:
                        with db.cursor() as cursor:
                            require(cursor.execute("SELECT current_setting('threads')").fetchone() == (1,),
                                    "serving cursor must use one query thread")

                            def execute():
                                nonlocal state
                                if is_point:
                                    state, index = random_index(state, len(offsets) - 1)
                                    pk, raw = probe(documents, offsets, index)
                                    started = time.perf_counter()
                                    result = cursor.execute(statement, [pk]).fetchall()
                                    millis = (time.perf_counter() - started) * 1000
                                    check_lookup(result, pk, raw)
                                else:
                                    started = time.perf_counter()
                                    result = cursor.execute(statement).fetchall()
                                    millis = (time.perf_counter() - started) * 1000
                                    verify_answer(result, answers[query], engine, query)
                                return millis

                            execute()
                            gate.wait()
                            while time.perf_counter() < deadline:
                                millis = execute()
                                if time.perf_counter() <= deadline:
                                    samples.append(millis)
                        return samples
                    except BaseException:
                        gate.abort()
                        raise

                with ThreadPoolExecutor(max_workers=readers) as executor:
                    samples = sorted(ms for series in executor.map(client, range(readers)) for ms in series)
                require(samples, f"no {engine} {query} completions with {readers} readers")
                qps = len(samples) / SECONDS
                if readers == 1:
                    baseline = qps
                output.append(dict(
                    corpus=corpus, engine=engine, query=query, readers=readers, duration_s=SECONDS,
                    requests=len(samples), qps=qps, speedup_vs_1t=qps / baseline,
                    p50_ms=samples[math.ceil(len(samples) * .50) - 1],
                    p95_ms=samples[math.ceil(len(samples) * .95) - 1],
                    p99_ms=samples[math.ceil(len(samples) * .99) - 1],
                    method="art-pk-full-json" if is_point else method,
                ))
            print(f"{corpus} {engine} {query} serving verified", flush=True)
    return output


def validate(files, manifest):
    footprint, intra, serving = (rows for _, rows in files)
    engines = RUST + DUCK
    require(Counter((r["corpus"], r["engine"], int(r["threads"])) for r in footprint)
            == Counter((c, e, 8) for c in CORPORA for e in engines), "incomplete footprint suite")
    require(all(int(r["live_docs"]) == CORPORA[r["corpus"]][0] and int(r["bytes"]) > 0
                and float(r["ingest_ms"]) > 0 and float(r["open_ms"]) > 0 for r in footprint),
            "invalid footprint measurement")
    require(Counter((r["corpus"], r["engine"], r["query"], int(r["threads"]), int(r["pair"]), r["cache"])
                    for r in intra)
            == Counter((c, e, q, t, p, k) for c in CORPORA for e in engines for q in QUERY_IDS[c]
                       for t in THREADS for p in (1, 2, 3) for k in ("cold", "warm")),
            "incomplete intra-query suite")
    require(all(json.loads(r["exact_result_json"]) == manifest[r["corpus"]]["answers"][r["query"]]
                and float(r["elapsed_ms"]) > 0 for r in intra), "intra-query answer or timing mismatch")
    require(Counter((r["corpus"], r["engine"], r["query"], int(r["readers"])) for r in serving)
            == Counter((c, e, q, t) for c in CORPORA for e in engines for q in SERVING[c] for t in CLIENTS),
            "incomplete serving suite")
    baseline = {(r["corpus"], r["engine"], r["query"]): float(r["qps"])
                for r in serving if int(r["readers"]) == 1}
    require(all(float(r["duration_s"]) == SECONDS and int(r["requests"]) > 0
                and float(r["qps"]) == int(r["requests"]) / SECONDS
                and math.isclose(float(r["speedup_vs_1t"]),
                                 float(r["qps"]) / baseline[r["corpus"], r["engine"], r["query"]])
                and 0 < float(r["p50_ms"]) <= float(r["p95_ms"]) <= float(r["p99_ms"])
                for r in serving), "invalid serving measurement")


def report(files, manifest, digests):
    footprint, intra, serving = (rows for _, rows in files)
    lines = [
        "# Stage 6.13 multi-corpus schemaless E2E benchmark", "",
        f"Host ran {platform.system()} {platform.release()} on {platform.machine()} with "
        f"{os.cpu_count()} logical CPUs. Both Rust and Python computed the same eight query answers "
        f"independently over all {sum(c[0] for c in CORPORA.values()):,} documents.", "",
        "| Corpus | Documents | Timestamp range (inclusive) | Materialized NDJSON SHA-256 |",
        "|---|---:|---|---|",
    ]
    for corpus, (count, (lo, hi), _) in CORPORA.items():
        lines.append(f"| {corpus} | {count:,} | {lo}–{hi} | `{digests[corpus]}` |")
    lines.extend([
        "", "## Suite 0 · 8-thread ingest and settled footprint", "",
        "| Corpus | Engine | Live docs | Bytes | Ingest ms | Docs/s | Open ms | Leaves or segments |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ])
    for row in footprint:
        lines.append(
            f"| {row['corpus']} | {row['engine']} | {int(row['live_docs']):,} | {int(row['bytes']):,} "
            f"| {float(row['ingest_ms']):,.1f} | {float(row['docs_per_s']):,.0f} "
            f"| {float(row['open_ms']):.3f} | {row['components'] or '—'} |"
        )

    lines.extend([
        "", "## Suite A · Intra-query scaling", "",
        f"All {len(intra):,} timed samples exactly matched the full-corpus oracle. Each cell shows "
        "median cold / warm latency in milliseconds across three pairs.", "",
        "| Corpus | Engine | Query | 1T | 2T | 4T | 8T | Warm 8T speedup |",
        "|---|---|---|---:|---:|---:|---:|---:|",
    ])
    timing = defaultdict(list)
    for row in intra:
        key = (row["corpus"], row["engine"], row["query"], int(row["threads"]), row["cache"])
        timing[key].append(float(row["elapsed_ms"]))
    for corpus in CORPORA:
        for engine in RUST + DUCK:
            for query in QUERY_IDS[corpus]:
                series = [
                    [statistics.median(timing[corpus, engine, query, t, cache]) for cache in ("cold", "warm")]
                    for t in THREADS
                ]
                cells = " | ".join(f"{cold:.3f} / {warm:.3f}" for cold, warm in series)
                lines.append(f"| {corpus} | {engine} | {query} | {cells} | {series[0][1] / series[-1][1]:.2f}× |")
    lines.extend(["", "| Query | Exact result |", "|---|---|"])
    for corpus in CORPORA:
        for query in QUERY_IDS[corpus]:
            lines.append(f"| {query} | `{encode(manifest[corpus]['answers'][query])}` |")

    lines.extend([
        "", "## Suite B · Concurrent warm serving", "",
        f"All {len(serving)} five-second series verified every response. The measured windows counted "
        f"{sum(int(row['requests']) for row in serving):,} completed requests. Point lookup verified "
        "full semantic JSON equality. Cells show requests per second and speedup versus one client. "
        "The QPS CSV includes counts and nearest-rank p50, p95, and p99 latency.", "",
        "| Corpus | Engine | Workload | 1 client | 4 clients | 8 clients |",
        "|---|---|---|---:|---:|---:|",
    ])
    measured = {(r["corpus"], r["engine"], r["query"], int(r["readers"])): r for r in serving}
    for corpus in CORPORA:
        for engine in RUST + DUCK:
            for query in SERVING[corpus]:
                series = [measured[corpus, engine, query, n] for n in CLIENTS]
                cells = " | ".join(f"{float(r['qps']):,.1f} ({float(r['speedup_vs_1t']):.2f}×)" for r in series)
                lines.append(f"| {corpus} | {engine} | {query} | {cells} |")

    lines.extend([
        "", "## Measurement protocol", "",
        "- Materialization used Stage 5's parsers and validated every timestamp in archive order. "
        "The original HTTP JSON records and Latin-1-decoded BGL documents used timestamp-plus-ordinal keys.",
        "- Ingest started from the materialized documents. Rust parsed held-in-memory NDJSON, and "
        "DuckDB used its file readers. Timings include settlement, the Tantivy single-segment force "
        "merge, and DuckDB ART index creation and checkpoint. Footprint measures settled file bytes.",
        "- ASTRSC05 used 16 KiB pages, packing tolerance 0.25, and up to 15,000 rows per leaf. Leaf "
        "shredding and encoding ran in parallel during ingest, followed by ordered writes.",
        "- Tantivy used raw JSON indexing, raw fast fields, stored JSON, and indexed and stored PKs. "
        "Automatic merges were disabled during ingest. Its query executor schedules one task per "
        "segment, so the force-merged index used one segment task at every thread setting.",
        "- Both DuckDB layouts had a unique ART index on PK, and an analyzed point query verified an "
        "index scan. The Struct layout includes a copy of the original JSON payload for point lookup. "
        "Its import file was prepared from the same verified NDJSON before ingest timing.",
        "- Cold samples started with a fresh AMAX decoded cache, Tantivy IndexReader, or DuckDB "
        "connection. Warm samples immediately repeated the query. The OS page cache stayed available.",
        "- Serving used one query thread per client. ASTRSC05 shared its 256 MiB decoded cache, "
        "Tantivy clients shared an IndexReader, and DuckDB clients used separate read-only cursors. "
        "QPS includes verification overhead. Per-request latency measures execution and result retrieval. "
        "All responses, including warmups and requests crossing the deadline, underwent parity checks.",
        "", "## Reproduction", "", "```sh",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo test --workspace",
        "cargo build --release -p lsm-schemaless-bench",
        "target/release/lsm-schemaless-bench stage613 bench-data/logbench bench-data/stage6-work",
        "uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_13_e2e.py",
        "```", "",
        " · ".join(f"[{label}]({name})" for label, name in zip(("Footprint", "Intra-query", "Concurrent QPS"), FILES)),
        "",
    ])
    return "\n".join(lines)


def publish(docs, files, markdown):
    docs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=docs, prefix=".stage613-") as folder:
        staging = Path(folder)
        for name, (fields, rows) in zip(FILES, files):
            with (staging / name).open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
        (staging / REPORT).write_text(markdown, encoding="utf-8")
        for name in (*FILES, REPORT):
            (staging / name).replace(docs / name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"DuckDB 2.0.1 required, found {duckdb.__version__}")
    run, manifest, files = load_rust(args.work)
    folder = Path(tempfile.mkdtemp(dir=run, prefix="duckdb-"))
    digests = {}
    for corpus in CORPORA:
        spec = manifest[corpus]
        require(spec["ndjson"] == f"{corpus}.ndjson", f"invalid {corpus} NDJSON filename")
        source = run / spec["ndjson"]
        structured = folder / f"{corpus}-structured.ndjson"
        offsets, digests[corpus] = prepare(corpus, source, structured, spec)
        print(f"{corpus}: independently verified the full-corpus oracle", flush=True)
        with source.open("rb") as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as documents:
            for engine, sql_struct in zip(DUCK, (False, True)):
                path = folder / f"{corpus}-{engine}.duckdb"
                point = f"SELECT {'payload' if sql_struct else 'doc'} FROM events WHERE pk = ?"
                sql = queries(corpus, sql_struct)
                method = "sql-struct" if sql_struct else "sql-json"
                files[0][1].append(build(path, corpus, engine, source, structured, point, documents, offsets))
                files[1][1].extend(measure_intra(path, corpus, engine, sql, spec["answers"], method))
                files[2][1].extend(measure_serving(path, corpus, engine, sql, point, spec["answers"],
                                                   documents, offsets, method))
    for _, rows in files:
        rows.sort(key=lambda r: (list(CORPORA).index(r["corpus"]), (RUST + DUCK).index(r["engine"])))
    validate(files, manifest)
    publish(args.docs, files, report(files, manifest, digests))
    print(f"Combined Stage 6.13 report verified all {len(files[1][1])} intra-query samples", flush=True)


if __name__ == "__main__":
    main()
