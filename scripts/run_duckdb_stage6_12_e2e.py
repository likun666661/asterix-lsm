#!/usr/bin/env python3
"""Run the DuckDB 2.0.1 half of Stage 6.12 and publish verified combined results."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from decimal import Decimal
import hashlib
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

from run_duckdb_schemaless import CSV_TYPES, EXPECTED_ROWS, PREDICATE, queries

THREADS = (1, 2, 4, 8)
QUERY_IDS = tuple(f"SQ{i}" for i in range(1, 8))
SERVING = ("SQ1", "SQ3", "SQ6", "SQ7", "PointLookup")
RUST = (
    "ASTRSC05-4K", "ASTRSC05-15K",
    "Tantivy-0.27.0-JSON-MultiSeg", "Tantivy-0.27.0-JSON-1Seg",
)
DUCK = ("DuckDB-2.0.1-JSON", "DuckDB-2.0.1-Struct")
FILES = tuple(f"stage6.12-{name}.csv" for name in (
    "footprint-ingest", "intra-query", "concurrent-qps", "mixed-htap",
))
SECONDS = 5.0
SEED = 0x9E3779B97F4A7C15
POINT = "SELECT {column} FROM events WHERE pk = ?"


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def connect(path, threads, read_only=False):
    db = duckdb.connect(str(path), read_only=read_only, config={"threads": threads})
    if db.execute("SELECT current_setting('threads')").fetchone() != (threads,):
        db.close()
        raise ValueError(f"requested {threads} DuckDB threads")
    return db


def oracle(source, ndjson):
    # Read the exact shared oracle input independently of SQL or the Rust
    # aggregate code. Construct the Struct input in the same streaming pass.
    csv.field_size_limit(64 * 1024**2)
    live = []
    groups = [Counter() for _ in QUERY_IDS]
    dids = set()
    with (source / "live-model.csv").open(newline="", encoding="utf-8") as stream, \
            ndjson.open("w", encoding="utf-8") as target:
        for row in csv.DictReader(stream):
            pk, raw = row["pk"], row["raw_json"]
            require(not live or live[-1][0] < pk, "live-model keys must be unique and sorted")
            live.append((pk, raw))
            doc = json.loads(raw)
            commit = doc.get("commit") or {}
            record = commit.get("record") or {}
            groups[0][commit.get("collection")] += 1
            if isinstance(doc.get("did"), str):
                dids.add(doc["did"])
            text = record.get("text")
            if doc["time_us"] >= PREDICATE and isinstance(text, str) and text:
                groups[2][None] += 1
            if "en" in (record.get("langs") or []):
                groups[3][None] += 1
            embed = record.get("embed") or {}
            if isinstance(embed.get("$type"), str):
                groups[4][embed["$type"]] += 1
            for facet in record.get("facets") or []:
                for feature in facet.get("features") or []:
                    if isinstance(feature.get("$type"), str):
                        groups[5][feature["$type"]] += 1
            subject = record.get("subject")
            if isinstance(subject, (dict, str)):
                groups[6]["object" if isinstance(subject, dict) else "str"] += 1
            target.write(f'{{"pk":{encode(pk)},"payload":{encode(raw)},"doc":{raw}}}\n')
    require(len(live) == EXPECTED_ROWS, f"unexpected live-model count {len(live)}")
    answers = [
        [[key, counts[key]] for key in sorted(counts, key=lambda key: (key is not None, key))]
        for counts in groups
    ]
    answers[1] = [[len(dids)]]
    for query in (2, 3):
        answers[query] = [[groups[query][None]]]
    return live, dict(zip(QUERY_IDS, answers))


def build(source, ndjson, folder, kind, engine, live):
    footprints = []
    for threads in (1, 8):
        path = folder / f"{kind}-{threads}t.duckdb"
        start = time.perf_counter()
        with connect(path, threads) as db:
            if kind == "JSON":
                db.execute(f"""
                    CREATE TABLE events AS SELECT pk, raw_json::JSON AS doc
                    FROM read_csv(?, columns = {CSV_TYPES}, header = true)
                """, [str(source / "live-model.csv")])
            else:
                db.execute("""
                    CREATE TABLE events AS SELECT pk, payload, doc.*
                    FROM read_json_auto(?, format = 'newline_delimited', sample_size = -1,
                        map_inference_threshold = -1, field_appearance_threshold = 0.0)
                """, [str(ndjson)])
            db.execute("CREATE UNIQUE INDEX events_pk ON events(pk)")
            db.execute("CHECKPOINT")
        ingest_ms = (time.perf_counter() - start) * 1000
        require(not path.with_suffix(".duckdb.wal").exists(), "settled DuckDB still has a WAL")
        size = path.stat().st_size
        start = time.perf_counter()
        db = connect(path, 1, read_only=True)
        open_ms = (time.perf_counter() - start) * 1000
        with db:
            count = db.execute("SELECT count(*) FROM events").fetchone()[0]
            require(count == EXPECTED_ROWS, f"{engine} loaded {count} docs")
            column = "doc" if kind == "JSON" else "payload"
            point = POINT.format(column=column)
            for pk, raw in live[::8191]:
                check_lookup(db.execute(point, [pk]).fetchall(), pk, raw)
            explain = db.execute("EXPLAIN ANALYZE " + point, [live[0][0]]).fetchall()
            require("Index Scan" in str(explain), f"{engine} did not use the ART index")
        footprints.append(dict(
            engine=engine, threads=threads, live_docs=count, bytes=size, mb=size / 1e6,
            ingest_ms=ingest_ms, docs_per_s=count * 1000 / ingest_ms, open_ms=open_ms, components="",
        ))
        print(f"{engine} {threads}T ingest {ingest_ms:.1f} ms", flush=True)
    return path, footprints


def check_lookup(rows, pk, raw):
    require(len(rows) == 1, f"point lookup cardinality mismatch for {pk}")
    actual = rows[0][0]
    if actual != raw:
        # Distinguish booleans from numeric scalars while comparing decimal
        # values without rounding. Both storage paths usually preserve bytes.
        def semantic(text):
            def walk(value):
                if type(value) is bool:
                    return ("bool", value)
                if isinstance(value, dict):
                    return {key: walk(item) for key, item in value.items()}
                if isinstance(value, list):
                    return [walk(item) for item in value]
                return value

            return walk(json.loads(text, parse_float=Decimal, parse_int=Decimal))

        require(semantic(actual) == semantic(raw), f"point lookup mismatch for {pk}")


def verify_answer(actual, expected, engine, query):
    # fetchall emits tuples, while the independent oracle carries JSON arrays.
    require([list(row) for row in actual] == expected, f"{engine} {query} answer mismatch")


def measure_intra(path, engine, sql, answers):
    rows = []
    for threads in THREADS:
        for query, statement in sql.items():
            expected = answers[query]
            for pair in range(1, 4):
                with connect(path, threads, read_only=True) as db:
                    for cache in ("cold", "warm"):
                        start = time.perf_counter()
                        result = db.execute(statement).fetchall()
                        elapsed_ms = (time.perf_counter() - start) * 1000
                        verify_answer(result, expected, engine, query)
                        rows.append(dict(
                            engine=engine, query=query, threads=threads, pair=pair, cache=cache,
                            elapsed_ms=elapsed_ms, method="sql-json" if engine == DUCK[0] else "sql-struct",
                            exact_result_json=encode(expected),
                        ))
        print(f"{engine} {threads}T intra-query verified", flush=True)
    return rows


def random_index(state, length):
    mask = (1 << 64) - 1
    state ^= (state << 13) & mask
    state ^= state >> 7
    state ^= (state << 17) & mask
    return state, state % length


def measure_serving(path, engine, sql, answers, live, kind):
    output = []
    point = POINT.format(column="doc" if kind == "JSON" else "payload")
    with connect(path, 1, read_only=True) as db:
        for query in SERVING:
            statement = point if query == "PointLookup" else sql[query]
            for readers in THREADS:
                def set_deadline():
                    deadline.append(time.perf_counter() + SECONDS)

                deadline = []
                gate = threading.Barrier(readers, action=set_deadline)

                def client(client_id):
                    samples = []
                    state = SEED ^ client_id
                    try:
                        with db.cursor() as cursor:
                            cursor.execute("SET threads = 1")
                            def execute():
                                nonlocal state
                                if query == "PointLookup":
                                    state, index = random_index(state, len(live))
                                    pk, raw = live[index]
                                    start = time.perf_counter()
                                    result = cursor.execute(statement, [pk]).fetchall()
                                    millis = (time.perf_counter() - start) * 1000
                                    check_lookup(result, pk, raw)
                                else:
                                    start = time.perf_counter()
                                    result = cursor.execute(statement).fetchall()
                                    millis = (time.perf_counter() - start) * 1000
                                    verify_answer(result, answers[query], engine, query)
                                return millis

                            execute()
                            gate.wait()
                            while time.perf_counter() < deadline[0]:
                                millis = execute()
                                if time.perf_counter() <= deadline[0]:
                                    samples.append(millis)
                        return samples
                    except BaseException:
                        gate.abort()
                        raise

                with ThreadPoolExecutor(max_workers=readers) as executor:
                    samples = sorted(ms for thread in executor.map(client, range(readers)) for ms in thread)
                require(samples, f"no measured {engine} {query} requests with {readers} readers")
                qps = len(samples) / SECONDS
                if readers == 1:
                    baseline = qps
                output.append(dict(
                    engine=engine, query=query, readers=readers, duration_s=SECONDS,
                    requests=len(samples), qps=qps, speedup_vs_1t=qps / baseline,
                    p50_ms=samples[math.ceil(len(samples) * .50) - 1],
                    p95_ms=samples[math.ceil(len(samples) * .95) - 1],
                    p99_ms=samples[math.ceil(len(samples) * .99) - 1],
                    method="art-pk-full-json" if query == "PointLookup" else
                           ("sql-json" if kind == "JSON" else "sql-struct"),
                ))
            print(f"{engine} {query} serving verified", flush=True)
    return output


def load_rust(work):
    name = (work / "stage612-latest").read_text(encoding="utf-8").strip()
    require(name.startswith("stage612-") and name.removeprefix("stage612-").isdigit(), "invalid Rust run pointer")
    run = work / name
    manifest = json.loads((run / "oracle.json").read_text(encoding="utf-8"))
    require(name == f"stage612-{manifest['run_id']}" and manifest["documents"] == EXPECTED_ROWS,
            "Rust manifest differs from the expected full-corpus run")
    files = []
    for file in FILES:
        with (run / file).open(newline="", encoding="utf-8") as stream:
            reader = csv.DictReader(stream)
            files.append((reader.fieldnames, list(reader)))
    return run, manifest, files


def validate(files, answers):
    footprint, intra, serving, htap = (rows for _, rows in files)
    engines = RUST + DUCK
    require(Counter((r["engine"], int(r["threads"])) for r in footprint)
            == Counter((e, t) for e in engines for t in (1, 8)), "incomplete footprint suite")
    require(all(int(r["live_docs"]) == EXPECTED_ROWS and int(r["bytes"]) > 0
                and float(r["ingest_ms"]) > 0 and float(r["open_ms"]) > 0
                for r in footprint), "invalid footprint record")
    require(Counter((r["engine"], r["query"], int(r["threads"]), int(r["pair"]), r["cache"]) for r in intra)
            == Counter((e, q, t, p, c) for e in engines for q in QUERY_IDS for t in THREADS
                       for p in (1, 2, 3) for c in ("cold", "warm")), "incomplete intra-query suite")
    require(all(json.loads(r["exact_result_json"]) == answers[r["query"]]
                and float(r["elapsed_ms"]) > 0 for r in intra), "intra-query answer or timing mismatch")
    require(Counter((r["engine"], r["query"], int(r["readers"])) for r in serving)
            == Counter((e, q, t) for e in engines for q in SERVING for t in THREADS),
            "incomplete serving suite")
    require(all(float(r["duration_s"]) == SECONDS and int(r["requests"]) > 0
                and float(r["qps"]) == int(r["requests"]) / SECONDS
                and 0 < float(r["p50_ms"]) <= float(r["p95_ms"]) <= float(r["p99_ms"])
                for r in serving), "invalid serving series")
    require(Counter(r["engine"] for r in htap) == Counter(RUST[:3]), "incomplete mixed HTAP suite")
    for r in htap:
        require(
            float(r["duration_s"]) == 10 and int(r["readers"]) == 4
            and 0 < int(r["commits"]) <= int(r["all_commits"])
            and float(r["write_docs_per_s"]) == 1000 * int(r["commits"]) / 10
            and int(r["final_docs"]) == EXPECTED_ROWS + 250 * int(r["all_commits"])
            and int(r["confiscated_after_bytes"]) == 0
            and (r["engine"] == RUST[2] or (int(r["flushes"]) > 0 and int(r["peak_confiscated_bytes"]) > 0))
            and int(r["verified_reads"]) >= int(r["read_requests"]) > 0
            and int(r["checked_documents"]) > 0,
            f"invalid mixed record {r}",
        )


def triple(row, prefix=""):
    return " / ".join(f"{float(row[f'{prefix}p{p}_ms']):.3f}" for p in (50, 95, 99))


def report(files, answers, manifest, source):
    footprint, intra, serving, htap = (rows for _, rows in files)
    with (source / "live-model.csv").open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    lines = [
        "# Stage 6.12 multi-core schemaless E2E benchmark", "",
        f"Host was {platform.system()} {platform.release()} on {platform.machine()} with "
        f"{os.cpu_count()} logical CPUs. The corpus contained {EXPECTED_ROWS:,} live documents after "
        "replaying 1,000,000 native events and 50,000 historical mutations. Rust verified the replay "
        "by primary key against the full live model. Rust and Python independently computed the "
        "same seven answers from those documents.",
        "",
        f"Live-model CSV SHA-256 `{digest}`.", "",
        "## Suite 0 · Settled lifecycle", "",
        "| Engine | Ingest threads | Live docs | Bytes | MB | Ingest ms | Docs/s | Open ms | Leaves or segments |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in footprint:
        lines.append(
            f"| {row['engine']} | {row['threads']} | {int(row['live_docs']):,} | {int(row['bytes']):,} "
            f"| {float(row['mb']):.2f} | {float(row['ingest_ms']):,.1f} | {float(row['docs_per_s']):,.0f} "
            f"| {float(row['open_ms']):.3f} | {row['components'] or '—'} |"
        )
    lines.extend(["", "## Suite A · Intra-query scaling", "",
                  f"All {len(intra):,} timed samples exactly matched the oracle. Each cell shows median "
                  "cold and warm latency in milliseconds across three pairs. Every query used the 8T "
                  "settled build of its engine.", "",
                  "| Engine | Query | 1T | 2T | 4T | 8T | Warm 8T speedup |",
                  "|---|---|---:|---:|---:|---:|---:|"])
    timing = defaultdict(list)
    for row in intra:
        timing[row["engine"], row["query"], int(row["threads"]), row["cache"]].append(float(row["elapsed_ms"]))
    for engine in RUST + DUCK:
        for query in QUERY_IDS:
            values = [[statistics.median(timing[engine, query, threads, cache])
                       for cache in ("cold", "warm")] for threads in THREADS]
            cells = " | ".join(f"{cold:.3f} / {warm:.3f}" for cold, warm in values)
            lines.append(f"| {engine} | {query} | {cells} | {values[0][1] / values[-1][1]:.2f}× |")
    lines.extend(["", "| Query | Exact result | Tantivy execution path |", "|---|---|---|"])
    methods = {row["query"]: row["method"] for row in intra if row["engine"] == RUST[2]}
    for query, answer in answers.items():
        lines.append(f"| {query} | `{encode(answer)}` | `{methods[query]}` |")
    if manifest["tantivy_subject_uri"]:
        lines.extend(["", "The oracle verified that every subject object in this corpus has a string "
                      "`uri` child. SQ7 counts the string path and the object URI path with fast fields."])
    else:
        lines.extend(["", "SQ7 used stored JSON because a flattened path could not identify all subject "
                      "objects in the corpus."])
    lines.extend(["", "## Suite B · Concurrent serving", "",
                  "Cells show QPS and speedup versus one client. All responses were checked, including "
                  "semantic equality of full JSON returned by deterministic live PK probes. The "
                  "concurrent QPS CSV includes p50, p95 and p99 latency for each series.", "",
                  "| Engine | Query | 1 client | 2 clients | 4 clients | 8 clients |",
                  "|---|---|---:|---:|---:|---:|"])
    series = {(r["engine"], r["query"], int(r["readers"])): r for r in serving}
    for engine in RUST + DUCK:
        for query in SERVING:
            rows = [series[engine, query, n] for n in THREADS]
            cells = " | ".join(f"{float(r['qps']):,.1f} ({float(r['speedup_vs_1t']):.2f}×)" for r in rows)
            lines.append(f"| {engine} | {query} | {cells} |")
    lines.extend(["", "## Suite C · Four readers and one durable writer", "",
                  "| Engine | Read QPS | SQ1 / SQ3 / SQ6 / SQ7 QPS | Read p50 / p95 / p99 ms | "
                  "Timed commits | Mutation docs/s | Commit p50 / p95 / p99 ms | "
                  "Final docs | Verified reads | PK checks | Flushes | Cache bytes held after flush |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
    for row in htap:
        per_query = " / ".join(row[f"{q}_qps"] for q in ("sq1", "sq3", "sq6", "sq7"))
        lines.append(
            f"| {row['engine']} | {float(row['read_qps']):,.1f} | {per_query} | {triple(row, 'read_')} "
            f"| {row['commits']} | {float(row['write_docs_per_s']):,.0f} | {triple(row, 'commit_')} "
            f"| {int(row['final_docs']):,} | {row['verified_reads']} | {row['checked_documents']} "
            f"| {row['flushes']} | {row['confiscated_after_bytes']} |"
        )
    lines.extend([
        "", "## Measurement protocol", "",
        "- Suite 0 began with the materialized live input. Rust parsed documents from memory. DuckDB "
        "read the live CSV or prepared NDJSON through its file readers. Timings include checkpointing, "
        "Tantivy's single-segment force merge where applicable, and DuckDB ART index creation. "
        "Corpus replay and input preparation were outside ingest timings.",
        "- Both AMAX layouts used ASTRSC05, 16 KiB pages, tolerance 0.25, and 4,096 or 15,000 rows "
        "per leaf. Multi-threaded AMAX ingest shredded and encoded leaves concurrently and wrote "
        "them in key order. Tantivy used 48 MiB of writer memory per indexing thread and disabled "
        "automatic merging during Suite 0 to retain the multi-segment baseline.",
        "- Cold runs used a new decoded AMAX cache, Tantivy IndexReader or DuckDB connection. "
        "Warm runs immediately repeated the query. The OS page cache stayed available. "
        "Tantivy's executor schedules work at segment granularity, so the 1Seg build offers "
        "one query task even with a larger executor.",
        "- Suite B used one query thread per client for five seconds after warmup. AMAX "
        "shared a 16-shard, 256 MiB BlockCache. Tantivy clients shared an IndexReader and took "
        "their own Searcher. DuckDB clients used read-only cursors with `threads = 1`.",
        "- Both DuckDB tables had a unique ART index on PK, and an analyzed point query used "
        "it in both layouts. The Struct build also stored original JSON alongside inferred "
        "columns so point lookup preserves missing fields, explicit nulls and original scalar "
        "representations. The Struct footprint includes the payload and index.",
        "- Suite C ran on both AMAX layouts and Tantivy MultiSeg. Each 1,000-operation batch "
        "contained 500 updates, 375 fresh keys and 125 deletes. Readers used immutable snapshots "
        "and their results were checked against the exact answer for each observed commit "
        "generation. The final check reopened each engine and verified the latest four answers, "
        "live row count and sampled updated, inserted and deleted PKs.",
        "- AMAX fsynced a framed JSONL WAL record before publishing each snapshot and flushed "
        "every 8,000 buffered operations with the readers' shared BlockCache. The WAL remained "
        "available for checking and replaying the unflushed tail. Tantivy used its native durable "
        "`commit()` followed by `reader.reload()` with automatic background merges enabled. "
        "AMAX commit timings include synchronous flushes when triggered.",
        "- QPS and latency include operations that finished inside each fixed window. Boundary "
        "operations still underwent parity checks and durable writes still contributed to the "
        "final document count. Latencies use nearest-rank percentiles.",
        "", "## Reproduction", "", "```sh",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo test --workspace",
        "cargo build --release -p lsm-schemaless-bench",
        "target/release/lsm-schemaless-bench stage612 bench-data/jsonbench-run bench-data/stage6-work",
        "uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_12_e2e.py --source bench-data/jsonbench-run --work bench-data/stage6-work",
        "```", "",
        "## Raw CSVs", "",
        " · ".join(f"[{label}]({file})" for label, file in zip(
            ("Footprint and ingest", "Intra-query", "Concurrent QPS", "Mixed HTAP"), FILES)),
        "",
    ])
    return "\n".join(lines)


def publish(docs, files, markdown):
    docs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=docs, prefix=".stage612-") as folder:
        folder = Path(folder)
        for file, (fields, rows) in zip(FILES, files):
            with (folder / file).open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
        name = "stage6.12-multicore-e2e-raw-report.md"
        (folder / name).write_text(markdown, encoding="utf-8")
        for file in (*FILES, name):
            (folder / file).replace(docs / file)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("bench-data/jsonbench-run"))
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"DuckDB 2.0.1 required, found {duckdb.__version__}")
    run, manifest, files = load_rust(args.work)
    folder = Path(tempfile.mkdtemp(dir=run, prefix="duckdb-"))
    ndjson = folder / "live.ndjson"
    live, answers = oracle(args.source, ndjson)
    require(list(answers.values()) == manifest["oracle"], "Rust and Python oracles disagree")
    for kind, engine in zip(("JSON", "Struct"), DUCK):
        path, footprints = build(args.source, ndjson, folder, kind, engine, live)
        sql = dict(zip(QUERY_IDS, queries(kind)))
        files[0][1].extend(footprints)
        files[1][1].extend(measure_intra(path, engine, sql, answers))
        files[2][1].extend(measure_serving(path, engine, sql, answers, live, kind))
    validate(files, answers)
    publish(args.docs, files, report(files, answers, manifest, args.source))
    print(f"Combined Stage 6.12 report verified all {len(files[1][1])} intra-query samples", flush=True)


if __name__ == "__main__":
    main()
