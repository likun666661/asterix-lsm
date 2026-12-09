#!/usr/bin/env python3
"""Replay Stage 6.17 with DuckDB 2.0.1 and publish verified results."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import platform
import shutil
import tempfile
import threading
import time

import duckdb

from run_duckdb_schemaless import queries as bluesky_queries
from run_duckdb_stage6_12_e2e import connect, require
from run_duckdb_stage6_13_e2e import queries as log_queries
from run_duckdb_stage6_15_sql import duck_path, exact, latest, publish, read_csv, read_json

LIVE = "stage6.17-live-htap-scaling.csv"
RELATIONAL = "stage6.17-relational-concurrent-qps.csv"
LOGS = "stage6.17-multicorpus-live-htap.csv"
REPORT = "stage6.17-grand-multiclient-e2e-raw-report.md"
LAYOUTS = ("Struct", "JSON")
CLIENTS = (1, 4, 8)
DUCK = tuple(f"DuckDB-2.0.1-{layout}" for layout in LAYOUTS)
MOW = ("ASTRSC05-15K-MOW", "ASTRSC05-15K-MOW-DataFusionPrepared")
TANTIVY = "Tantivy-0.27.0-JSON-MultiSeg"
QUERIES = ("RQ1", "RQ2", "RQ3", "RQ4")
COUNTS = {"bluesky": 943_687, "http_logs": 2_708_746, "bgl": 4_747_963}
CASES = {
    ("A1", "bluesky", 4): (10, ("SQ1", "SQ3", "SQ6", "SQ7", "SQ8")),
    ("A1", "bluesky", 8): (10, ("SQ1", "SQ3", "SQ6", "SQ7", "SQ8")),
    ("A2", "bluesky", 4): (10, ("SQ1", "SQ3", "SQ6", "SQ7", "SQ8", "RQ1")),
    ("C", "http_logs", 4): (5, ("HQ1", "HQ3", "HQ4")),
    ("C", "bgl", 4): (5, ("BQ1", "BQ3", "BQ4")),
}


def percentiles(times, prefix=""):
    times.sort()
    require(times, f"empty {prefix} timing sample")
    return {f"{prefix}p{p}_ms": times[math.ceil(len(times) * p / 100) - 1]
            for p in (50, 95, 99)}


def parallel(clients, seconds, worker):
    deadline = 0.0

    def arm():
        nonlocal deadline
        deadline = time.perf_counter() + seconds

    gate = threading.Barrier(clients, action=arm)

    def run(client):
        try:
            return worker(client, gate, lambda: deadline)
        except BaseException:
            gate.abort()
            raise

    with ThreadPoolExecutor(max_workers=clients) as pool:
        return list(pool.map(run, range(clients)))


def serve(path, query, spec, layout):
    engine = f"DuckDB-2.0.1-{layout}"
    baseline = None
    sql = spec[layout]
    expected = spec["answer"]
    for clients in CLIENTS:
        def worker(client, gate, deadline):
            timings = []
            with connect(path, 1, read_only=True) as db:
                exact(db.execute(sql).fetchall(), expected, f"{engine} {query} warmup")
                gate.wait()
                while (start := time.perf_counter()) < deadline():
                    actual = db.execute(sql).fetchall()
                    end = time.perf_counter()
                    exact(actual, expected, f"{engine} {query} client {client}")
                    if end <= deadline():
                        timings.append((end - start) * 1000)
            return timings

        timings = [ms for result in parallel(clients, 5, worker) for ms in result]
        qps = len(timings) / 5
        if clients == 1:
            baseline = qps
        latency = percentiles(timings)
        print(f"{engine} {query} {clients} clients: {len(timings)} timed exact requests", flush=True)
        yield dict(corpus=spec["corpus"], query=query, engine=engine, clients=clients,
                   duration_s=5, requests=len(timings), qps=qps, **latency,
                   scaling_vs_1c=qps / baseline)


def quoted(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def json_shape(kind):
    if kind.id == "struct":
        return {name: json_shape(child) for name, child in kind.children}
    if kind.id == "list":
        return [json_shape(kind.children[0][1])]
    return str(kind)


class Writer:
    def __init__(self, db, layout, corpus):
        self.db = db
        db.execute("CREATE TEMP TABLE stage617_ops (pk VARCHAR, raw VARCHAR, op VARCHAR)")
        db.execute("CREATE TABLE stage617_generation AS SELECT 0::BIGINT AS generation")
        if layout == "JSON":
            staged = updates = "SELECT pk, raw::JSON AS doc, op FROM stage617_ops"
            self.insert_params = []
            insert_fields = update_fields = ["doc"]
        else:
            types = {name: kind for name, kind, *_ in db.execute("DESCRIBE events").fetchall()}
            typed = {name: json_shape(db.sqltype(kind))
                     for name, kind in types.items() if name not in ("pk", "payload")}
            staged = f"""
                SELECT pk, op, raw::{types['payload']} AS payload, shredded.*
                FROM (SELECT *, json_transform(raw, ?) AS shredded FROM stage617_ops
                      WHERE op = 'insert')
            """
            self.insert_params = [json.dumps(typed)]
            insert_fields = ["payload", *typed]
            # The replay's enrichment updates leave every other struct field intact.
            changed = {"bluesky": ("time_us",), "http_logs": ("status", "size"),
                       "bgl": ("level", "message")}[corpus]
            values = ", ".join(
                f"""json_extract_string(raw, '$."{field}"')::{types[field]} AS {quoted(field)}"""
                for field in changed
            )
            updates = (f"SELECT pk, op, raw::{types['payload']} AS payload, {values} "
                       "FROM stage617_ops WHERE op = 'update'")
            update_fields = ["payload", *changed]
        assignments = ", ".join(f"{quoted(field)} = s.{quoted(field)}" for field in update_fields)
        columns = ", ".join(quoted(field) for field in ["pk", *insert_fields])
        self.update = f"""UPDATE events AS e SET {assignments}
            FROM ({updates}) AS s WHERE e.pk = s.pk AND s.op = 'update'"""
        self.insert = f"""INSERT INTO events ({columns})
            SELECT {columns} FROM ({staged}) AS s WHERE s.op = 'insert'"""

    def commit(self, batch, op_kinds, expected_counts):
        db = self.db
        db.execute("BEGIN")
        try:
            db.execute("DELETE FROM stage617_ops")
            db.execute("""INSERT INTO stage617_ops
                SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[]), unnest(?::VARCHAR[])""",
                       [[op["pk"] for op in batch["ops"]],
                        [op["raw"] for op in batch["ops"]], op_kinds])
            updates = db.execute(self.update).fetchone()[0]
            inserts = db.execute(self.insert, self.insert_params).fetchone()[0]
            deletes = db.execute("""DELETE FROM events USING stage617_ops AS s
                WHERE events.pk = s.pk AND s.op = 'delete'""").fetchone()[0]
            require((updates, inserts, deletes) == expected_counts,
                    f"generation {batch['generation']} affected {(updates, inserts, deletes)} rows")
            db.execute("UPDATE stage617_generation SET generation = ?", [batch["generation"]])
            db.execute("COMMIT")
        except BaseException:
            db.rollback()
            raise


def statements(corpus, layout, specs):
    if corpus != "bluesky":
        return log_queries(corpus, layout == "Struct")
    queries = dict(zip((f"SQ{i}" for i in range(1, 8)), bluesky_queries(layout)))
    queries.update({name: specs[name][layout] for name in ("RQ1", "SQ8")})
    return queries


def load_replay(run, corpus):
    spec = read_json(run / f"{corpus}-expected.json")
    with (run / f"{corpus}-commits.jsonl").open(encoding="utf-8") as stream:
        batches = [json.loads(line) for line in stream]
    counts = (500, 375, 125) if corpus == "bluesky" else (150, 800, 50)
    op_kinds = [op for op, count in zip(("update", "insert", "delete"), counts)
                for _ in range(count)]
    expected_batches = 64 if corpus == "bluesky" else 40
    require(len(batches) == expected_batches and len(batches) + 1 == len(spec["generations"])
            and spec["base_docs"] == COUNTS[corpus] and spec["growth"] == counts[1] - counts[2],
            f"{corpus}: bad replay manifest")
    for generation, batch in enumerate(batches, 1):
        ops = batch["ops"]
        require(batch["generation"] == generation and len(ops) == len(op_kinds)
                and len({op["pk"] for op in ops}) == len(ops)
                and all((op["raw"] is None) == (kind == "delete")
                        for op, kind in zip(ops, op_kinds)),
                f"{corpus}: invalid mutation batch {generation}")
    return batches, spec, op_kinds, counts


@contextmanager
def copied_db(run, settled):
    require(not settled.with_suffix(".duckdb.wal").exists(), "settled DuckDB input has a WAL")
    with tempfile.TemporaryDirectory(dir=run, prefix="duckdb-copy-") as folder:
        path = Path(folder) / "copy.duckdb"
        shutil.copyfile(settled, path)
        yield path


def live(run, settled, case, layout, specs, replay):
    corpus, readers, seconds = (case[k] for k in ("corpus", "readers", "duration_s"))
    workload = case["name"]
    ids = case["queries"]
    sql = statements(corpus, layout, specs)
    engine = f"DuckDB-2.0.1-{layout}"
    label = f"{corpus} {workload} {readers}R {engine}"
    batches, expected, op_kinds, counts = replay
    generations = expected["generations"]
    growth = expected["growth"]
    active = 0
    max_active = 0
    lock = threading.Lock()

    def check(db, generation):
        require(db.execute("SELECT count(*) FROM events").fetchone()[0]
                == COUNTS[corpus] + growth * generation, f"{label}: wrong live count")
        for query in ids:
            exact(db.execute(sql[query]).fetchall(), generations[generation][query],
                  f"{label} {query} generation {generation}")

    with copied_db(run, settled) as path:
        with connect(path, 1) as root:
            # Keep write-ahead durability enabled and defer most checkpoints
            # until the replay drains to avoid rewriting the copy repeatedly.
            root.execute("SET checkpoint_threshold = '256 MiB'")
            check(root, 0)
            if workload == "A2":
                physical = "\n".join(row[1] for row in root.execute("EXPLAIN " + sql["RQ1"]).fetchall())
                require("hash join" in physical.lower().replace("_", " "), f"{label} RQ1: missing HASH_JOIN")
                (run / f"A2-live-RQ1-{layout}.plan").write_text(physical, encoding="utf-8")

            def worker(client, gate, deadline):
                nonlocal active, max_active
                with root.cursor() as db:
                    if client == readers:
                        writer = Writer(db, layout, corpus)
                        gate.wait()
                        origin = deadline() - seconds
                        timings = []
                        for index, batch in enumerate(batches):
                            release = origin + index * seconds / len(batches)
                            time.sleep(max(0, release - time.perf_counter()))
                            start = time.perf_counter()
                            writer.commit(batch, op_kinds, counts)
                            end = time.perf_counter()
                            if end <= deadline():
                                timings.append((end - start) * 1000)
                        return timings, time.perf_counter() - origin

                    gate.wait()
                    timed = []
                    verified = 0
                    conflicts = Counter()
                    previous = 0
                    turn = client
                    while (start := time.perf_counter()) < deadline():
                        query = ids[turn % len(ids)]
                        with lock:
                            active += 1
                            max_active = max(max_active, active)
                        try:
                            db.execute("BEGIN")
                            generation = db.execute("SELECT generation FROM stage617_generation").fetchone()[0]
                            actual = db.execute(sql[query]).fetchall()
                            db.execute("COMMIT")
                        except (duckdb.TransactionException, duckdb.IOException) as error:
                            message = str(error)
                            if not any(term in message.lower() for term in ("conflict", "lock")):
                                raise
                            db.rollback()
                            conflicts[type(error).__name__] += 1
                            continue
                        finally:
                            with lock:
                                active -= 1
                        end = time.perf_counter()
                        require(previous <= generation < len(generations), f"{label}: invalid pinned generation")
                        previous = generation
                        exact(actual, generations[generation][query], f"{label} {query} generation {generation}")
                        verified += 1
                        if end <= deadline():
                            timed.append((query, (end - start) * 1000))
                        turn += 1
                    return timed, verified, conflicts

            *results, (writes, last_commit_s) = parallel(readers + 1, seconds, worker)
            root.execute("CHECKPOINT")
        with connect(path, 1, read_only=True) as db:
            require(db.execute("SELECT generation FROM stage617_generation").fetchone()[0]
                    == len(batches), f"{label}: missing committed batches")
            check(db, len(batches))

    reads = [ms for timed, _, _ in results for _, ms in timed]
    observed = Counter(query for timed, _, _ in results for query, _ in timed)
    conflicts = sum((errors for _, _, errors in results), Counter())
    verified = sum(n for _, n, _ in results)
    require(max_active >= 2, f"{label}: reader transactions never overlapped")
    key, value = ("corpus", corpus) if workload == "C" else ("workload", workload)
    row = {key: value}
    row.update(
        readers=readers, engine=engine, reader_mode="DuckDB cursor (1 thread)", duration_s=seconds,
        read_requests=len(reads), read_qps=len(reads) / seconds, **percentiles(reads, "read_"),
        commits=len(writes), write_docs_per_s=len(writes) * 1000 / seconds,
        **percentiles(writes, "commit_"), final_docs=COUNTS[corpus] + growth * len(batches),
        verified_reads=verified, confiscated_after_bytes=0,
    )
    detail = dict(case=case, engine=engine, total_commits=len(batches), last_commit_s=last_commit_s,
                  read_counts=dict(observed), max_active=max_active, conflicts=conflicts)
    print(f"{label}: {len(reads)} timed reads, {verified} exact live reads, "
          f"{len(writes)}/{len(batches)} timed commits ({last_commit_s:.1f} s writer), "
          f"{sum(conflicts.values())} conflicts", flush=True)
    return row, detail


def validate(live_rows, serving, logs, specs, details):
    expected_a = Counter()
    expected_c = Counter()
    for (workload, corpus, readers) in CASES:
        engines = (MOW[1], *DUCK) if workload == "A2" else (*MOW, TANTIVY, *DUCK)
        if workload == "C":
            expected_c.update((corpus, readers, engine) for engine in engines)
        else:
            expected_a.update((workload, readers, engine) for engine in engines)
    require(Counter((r["workload"], int(r["readers"]), r["engine"]) for r in live_rows) == expected_a,
            "incomplete Suite A matrix")
    require(Counter((r["corpus"], int(r["readers"]), r["engine"]) for r in logs) == expected_c,
            "incomplete Suite C matrix")
    require(Counter((r["corpus"], r["query"], r["engine"], int(r["clients"])) for r in serving)
            == Counter((specs[q]["corpus"], q, engine, clients)
                       for q in QUERIES for engine in ("DataFusion-56-Prepared", *DUCK)
                       for clients in CLIENTS), "incomplete Suite B matrix")
    for row in live_rows + logs:
        seconds = float(row["duration_s"])
        corpus = row.get("corpus", "bluesky")
        final_docs = COUNTS[corpus] + (64 * 250 if corpus == "bluesky" else 40 * 750)
        require(seconds == (10 if corpus == "bluesky" else 5)
                and int(row["final_docs"]) == final_docs and int(row["confiscated_after_bytes"]) == 0
                and 0 < int(row["read_requests"]) <= int(row["verified_reads"])
                and float(row["read_qps"]) == int(row["read_requests"]) / seconds
                and 0 < int(row["commits"]) <= (64 if corpus == "bluesky" else 40)
                and float(row["write_docs_per_s"]) == int(row["commits"]) * 1000 / seconds
                and all(0 < float(row[f"{p}p50_ms"]) <= float(row[f"{p}p95_ms"]) <= float(row[f"{p}p99_ms"])
                        for p in ("read_", "commit_")), f"invalid live metrics {row}")
    for row in serving:
        require(float(row["duration_s"]) == 5 and int(row["requests"]) > 0
                and float(row["qps"]) == int(row["requests"]) / 5
                and 0 < float(row["p50_ms"]) <= float(row["p95_ms"]) <= float(row["p99_ms"]),
                f"invalid relational metrics {row}")
    require(len(details) == len(live_rows) + len(logs), "incomplete live verification details")


def render(live_rows, serving, logs, details):
    lines = [
        "# Stage 6.17 grand multi-client E2E raw report", "",
        f"Measured on {platform.system()} {platform.release()} ({platform.machine()}, "
        f"{os.cpu_count()} logical CPUs) across {sum(COUNTS.values()):,} settled live documents. "
        "The Bluesky source has one million input events and 943,687 live documents after replay.", "",
        "## Measurement and parity", "",
        "- Suites A and C use one durable writer and rotating readers. A releases 64 ordered "
        "1,000-operation batches across ten seconds (500 updates, 375 inserts, 125 deletes per batch). "
        "C releases 40 across five seconds (150 updates, 800 chronological appends, 50 deletes). "
        "Each writer starts a due batch as soon as its previous commit completes. Writers drain the "
        "same full stream before verification. Throughput and percentiles count completions inside "
        "the window. The offered load caps the timed write rate at 6,400 and 8,000 ops/s respectively.",
        "- ASTRSC05 reads pin one MOW generation. Tantivy pins a searcher after writer commit and "
        "reader reload, and derives the generation from the live count. DuckDB pins the generation "
        "and completes the query in a reader transaction on its own one-thread cursor. Its reported "
        "latency includes transaction and generation lookup overhead. Every observed live answer "
        "matches the independent replay ledger, including reads that finish past the deadline. "
        "Every reopened store matches the final live count and ordered query answers.",
        "- ASTRSC05 flushes at 8,000 operations with a compaction trigger of four L0 runs. "
        "The DataFusion plans reuse physical plans with execution state reset per request and use "
        "JSONPath pushdown. SQ1 and BQ1 use dictionary columns. The live RQ1 plan uses HashJoinExec "
        "in DataFusion and Hash Join in both DuckDB layouts. Tantivy A2 is N/A (no SQL HASH JOIN).",
        "- DuckDB uses a 256 MiB automatic checkpoint threshold and an explicit checkpoint at the "
        "end of each replay. Each batch retains its own durable transactional commit.",
        "- Suite B uses warm five-second windows with one execution thread per client. "
        "All DataFusion and DuckDB samples return the same ordered rows. RQ1 and RQ4 are hash joins, "
        "RQ2 ranks the three most recent events per collection, and RQ3 ranks high-volume client IPs. "
        "The CSV gives scaling relative to the same engine's one-client QPS.",
        "- The log queries use the settled one-hour HTTP and seven-day BGL lower bounds so "
        "chronologically appended records enter the recent aggregates. Each live writer uses "
        "fresh storage in its Stage 6.17 results directory. The runner removes its disposable "
        "database copies after verification. Latencies are nearest-rank "
        "percentiles in milliseconds.", "",
    ]
    for title, rows, group in [
        ("Suite A · Bluesky live HTAP", live_rows, "workload"),
        ("Suite C · Observability live HTAP", logs, "corpus"),
    ]:
        lines.extend([f"## {title}", "",
                      "| Mix | Readers | Engine | Read QPS | Read p95 ms | Write ops/s | Timed commits | Verified reads | Final docs |",
                      "|---|---:|---|---:|---:|---:|---:|---:|---:|"])
        for row in rows:
            lines.append(f"| {row[group]} | {row['readers']} | {row['engine']} | "
                         f"{float(row['read_qps']):,.1f} | {float(row['read_p95_ms']):,.2f} | "
                         f"{float(row['write_docs_per_s']):,.0f} | {row['commits']} | "
                         f"{int(row['verified_reads']):,} | {int(row['final_docs']):,} |")
        lines.append("")
    lines.extend(["## Suite B · Concurrent relational serving", "",
                  "| Corpus | Query | Engine | 1-client QPS | 4-client QPS | 8-client QPS |",
                  "|---|---|---|---:|---:|---:|"])
    lookups = {(r["query"], r["engine"], int(r["clients"])): r for r in serving}
    for query in QUERIES:
        for engine in ("DataFusion-56-Prepared", *DUCK):
            samples = [lookups[query, engine, clients] for clients in CLIENTS]
            rates = " | ".join(f"{float(row['qps']):,.1f}" for row in samples)
            lines.append(f"| {samples[0]['corpus']} | {query} | {engine} | {rates} |")
    lines.extend(["", "## Live execution details", "",
                  "Writer finish is measured from the common start through the final commit. "
                  "Peak DuckDB overlap counts simultaneous in-flight reader transactions. "
                  "Client-visible conflicts are excluded from completed reads and counted here.", "",
                  "| Mix | Readers | Engine | Total commits | Writer finish s | Flushes / compactions | Peak DuckDB reader overlap | Reader conflicts | Timed reads by query |",
                  "|---|---:|---|---:|---:|---|---:|---:|---|"])
    for detail in details:
        case = detail["case"]
        mix = case["corpus"] if case["name"] == "C" else case["name"]
        counts = ", ".join(f"{q} {detail['read_counts'].get(q, 0)}" for q in case["queries"])
        storage = (f"{detail['flushes']} / {detail['compactions']}"
                   if detail["engine"] in MOW else "—")
        conflicts = detail.get("conflicts")
        lines.append(f"| {mix} | {case['readers']} | {detail['engine']} | {detail['total_commits']} | "
                     f"{detail['last_commit_s']:.2f} | {storage} | {detail.get('max_active', '—')} | "
                     f"{sum(conflicts.values()) if conflicts is not None else '—'} | {counts} |")
    for detail in details:
        for error_type, count in detail.get("conflicts", {}).items():
            case = detail["case"]
            lines.append(f"\n{detail['engine']} recorded {count} {error_type} conflicts "
                         f"in {case['name']} on {case['corpus']} with {case['readers']} readers.")
    lines.extend(["", "## Reproduction", "", "```sh",
                  "cargo build --release -p lsm-schemaless-bench",
                  "target/release/lsm-schemaless-bench stage617 bench-data/jsonbench-run bench-data/stage6-work",
                  "uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_17_e2e.py",
                  "```", "", f"[Suite A CSV]({LIVE}) · [Suite B CSV]({RELATIONAL}) · [Suite C CSV]({LOGS})", ""])
    return "\n".join(lines)


def verified_sample(path, resume, measure):
    """Persist only measurements that completed exact verification."""
    if resume and path.is_file():
        print(f"Using verified {path.stem}", flush=True)
        return read_json(path)
    result = measure()
    staged = path.with_suffix(".tmp")
    staged.write_text(json.dumps(result) + "\n", encoding="utf-8")
    staged.replace(path)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path("bench-data/stage6-work"))
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    parser.add_argument("--resume", action="store_true", help="re-use verified DuckDB cases from this Rust run")
    args = parser.parse_args()
    require(duckdb.__version__ == "2.0.1", f"DuckDB 2.0.1 required, found {duckdb.__version__}")
    run = latest(args.work, "stage617")
    cases = read_json(run / "cases.json")
    require({(c["name"], c["corpus"], c["readers"]): (c["duration_s"], tuple(c["queries"]))
             for c in cases} == CASES and len(cases) == len(CASES), "unexpected suite matrix")
    specs = read_json(run / "duckdb-queries.json")
    live_rows, qps, logs = (read_csv(run / name) for name in (LIVE, RELATIONAL, LOGS))
    details = read_json(run / "rust-live-details.json")
    samples = run / "duckdb-verified"
    samples.mkdir(exist_ok=True)
    if not args.resume:
        for path in samples.glob("*.json"):
            path.unlink()
    for layout in LAYOUTS:
        paths = {corpus: duck_path(args.work, corpus, layout) for corpus in COUNTS}
        for corpus in COUNTS:
            replay = load_replay(run, corpus)
            for case in (case for case in cases if case["corpus"] == corpus):
                sample = samples / f"{case['name']}-{corpus}-{case['readers']}R-{layout}.json"
                row, detail = verified_sample(
                    sample, args.resume, lambda: live(run, paths[corpus], case, layout, specs, replay))
                (logs if case["name"] == "C" else live_rows).append(row)
                details.append(detail)
        for corpus, settled in paths.items():
            with copied_db(run, settled) as path:
                with connect(path, 1, read_only=True) as db:
                    require(db.execute("SELECT count(*) FROM events").fetchone()[0] == COUNTS[corpus],
                            f"unexpected {corpus} {layout} settled document count")
                for query in (query for query in QUERIES if specs[query]["corpus"] == corpus):
                    qps.extend(verified_sample(
                        samples / f"B-{query}-{layout}.json", args.resume,
                        lambda: list(serve(path, query, specs[query], layout))))
    validate(live_rows, qps, logs, specs, details)
    live_rows.sort(key=lambda r: (r["workload"], int(r["readers"]), r["engine"]))
    logs.sort(key=lambda r: (r["corpus"], r["engine"]))
    qps.sort(key=lambda r: (r["query"], r["engine"], int(r["clients"])))
    args.docs.mkdir(parents=True, exist_ok=True)
    # Publish the three CSVs and report together only after parity validation.
    publish(args.docs, {LIVE: live_rows, RELATIONAL: qps, LOGS: logs},
            render(live_rows, qps, logs, details), report_name=REPORT)
    print(f"Stage 6.17 published {len(live_rows)} Suite A, {len(qps)} Suite B, and {len(logs)} Suite C rows", flush=True)


if __name__ == "__main__":
    main()
