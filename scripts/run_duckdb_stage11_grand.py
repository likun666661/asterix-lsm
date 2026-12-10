#!/usr/bin/env python3
"""Run the two DuckDB 2.0.1 layouts against one completed Stage 11 snapshot."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import math
import os
from pathlib import Path
import re
import shutil
import statistics
import string
import tempfile
import threading
import time

import duckdb


ROOT = Path(__file__).resolve().parents[1]
FILES = tuple(f"stage11-grand-{suite}.csv" for suite in (
    "footprint", "8t-latency", "8c-qps", "live-htap",
))
REPORT = "stage11-grand-showdown-raw-report.md"
VERSION = "2.0.1"
LAYOUTS = ("Struct", "JSON")
RUST = (
    "ASTRSC05-Unified-SQL", "ASTRSC05-Unified-Native",
    "Tantivy-0.27.0-Tokenized-MultiSeg", "Tantivy-0.27.0-Tokenized-1Seg",
)
RUST_LIVE = ("ASTRSC05-Unified-MOW-SQL", "ASTRSC05-Unified-MOW-Native", RUST[2])
ASCII_CASE = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def connect(path, threads, read_only=False):
    return duckdb.connect(str(path), read_only=read_only, config={"threads": threads})


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def token_sql(column, term):
    require(re.fullmatch(r"[a-z0-9]{2,64}", term) is not None, f"invalid oracle token {term!r}")
    folded = f"translate({column}, '{string.ascii_uppercase}', '{string.ascii_lowercase}')"
    return f"regexp_matches({folded}, '(^|[^a-z0-9]){term}([^a-z0-9]|$)', 'c')"


def test_tokenizer():
    long_word = "A" * 65
    valid_word = "B" * 64
    cases = [
        "TERM", "before_TERM-after", "other·TermK", "éTERM中", "term\nterm", "1term", "terma",
        long_word + "term", "term" + long_word, long_word + "-TERM", "TERM_" + long_word,
        valid_word, valid_word + "B", valid_word + " 9", "Q", "KK K", "KK", "İP", "AİBC",
    ]
    with duckdb.connect() as db:
        for text in cases:
            words = {word.translate(ASCII_CASE) for word in re.findall(r"[A-Za-z0-9]+", text)
                     if 2 <= len(word) <= 64}
            for term in ("term", "b" * 64, "aa", "kk", "ip", "bc", "aibc"):
                regex = f"(^|[^a-z0-9]){term}([^a-z0-9]|$)"
                actual, unicode_lower = db.execute(
                    f"SELECT {token_sql('text', term)}, regexp_matches(lower(text), ?, 'c') FROM (SELECT ? AS text)",
                    [regex, text],
                ).fetchone()
                expected = term in words
                require(actual == expected, f"ASCII token mismatch for {term!r} in {text!r}")
                if text.isascii():
                    require(unicode_lower == expected, f"lower() mismatch on ASCII boundary for {text!r}")
                if (text, term) == ("KK", "kk"):
                    require(unicode_lower and not actual, "expected lower() to demonstrate Unicode folding")


def raw_value(name, fields, doc="doc"):
    spec = fields[name]
    path = literal("$." + spec["path"])
    kind = f"json_type({doc}, {path})"
    text = f"json_extract_string({doc}, {path})"
    if spec["kind"] == "integer":
        return f"CASE WHEN {kind} IN ('BIGINT', 'UBIGINT') THEN TRY_CAST({text} AS BIGINT) END"
    require(spec["kind"] in ("string", "length"), f"unknown field kind {spec['kind']}")
    projection = f"length({text})" if spec["kind"] == "length" else text
    return f"CASE WHEN {kind} = 'VARCHAR' THEN {projection} END"


def typed_columns(fields):
    return {f"c_{name}": raw_value(name, fields) for name in fields if name != "length"}


def statement_sql(spec, fields, layout):
    def expr(name):
        if layout == "JSON":
            return raw_value(name, fields)
        return "length(c_text)" if name == "length" else f"c_{name}"

    group = spec["group"]
    projection = [expr(group)] if group else []
    projection.append("count(*)")
    if spec["sum"]:
        projection.append(f"sum({expr(spec['sum'])})")
    predicates = [token_sql(expr("text"), token) for token in spec["terms"]]
    if filt := spec["filter"]:
        field = expr(filt["field"])
        if filt["op"] == "eq":
            predicates.append(f"{field} = {literal(filt['value'])}")
        elif filt["op"] == "range":
            predicates.append(f"{field} >= {filt['lo']}")
            if filt["hi"] is not None:
                predicates.append(f"{field} <= {filt['hi']}")
        else:
            raise RuntimeError(f"unknown filter {filt['op']}")
    sql = f"SELECT {', '.join(projection)} FROM events"
    if predicates:
        sql += " WHERE " + " AND ".join(f"({pred})" for pred in predicates)
    if group:
        sql += " GROUP BY 1 ORDER BY "
        if limit := spec["limit"]:
            sql += f"2 DESC, 1 ASC NULLS FIRST LIMIT {limit}"
        else:
            sql += "1 ASC NULLS FIRST"
    return sql


def prepared(db, sql):
    statements = []
    for query, group in enumerate(sql):
        names = []
        for statement, text in enumerate(group):
            name = f"q{query}_{statement}"
            db.execute(f"PREPARE {name} AS {text}")
            names.append(f"EXECUTE {name}")
        statements.append(names)
    return statements


def execute(db, prepared_group):
    return [[list(row) for row in db.execute(stmt).fetchall()] for stmt in prepared_group]


def exact(actual, expected, label):
    require(actual == expected, f"{label}: parity mismatch\nexpected {expected!r}\nactual {actual!r}")


def build(path, input_file, spec, layout, threads, corpus, engine):
    columns = typed_columns(spec["fields"]) if layout == "Struct" else {}
    projected = "".join(f", {expr} AS {name}" for name, expr in columns.items())
    start = time.perf_counter()
    with connect(path, threads) as db:
        db.execute(f"""CREATE TABLE events AS SELECT pk, doc{projected}
                       FROM read_json(?, format='newline_delimited', columns={{'pk':'VARCHAR','doc':'JSON'}})""",
                   [str(input_file)])
        db.execute("CREATE UNIQUE INDEX stage11_pk ON events(pk)")
        db.execute("CHECKPOINT")
        seconds = time.perf_counter() - start
        require(db.execute("SELECT count(*) FROM events").fetchone()[0] == spec["rows"], f"{corpus}: wrong settled row count")
    return dict(corpus=corpus, engine=engine, amax_mb=0, inv_mb=0, flt_mb=0,
                total_mb=path.stat().st_size / 1_000_000, build_8t_secs=seconds,
                build_8t_docs_per_s=spec["rows"] / seconds)


def latency(path, corpus, engine, queries, sql, oracle, threads, samples):
    for index, query in enumerate(queries):
        timings = {mode: [] for mode in ("cold", "warm")}
        for _ in range(samples):
            with connect(path, threads, read_only=True) as db:
                group = prepared(db, [sql[index]])[0]
                for mode in timings:
                    start = time.perf_counter()
                    answer = execute(db, group)
                    timings[mode].append((time.perf_counter() - start) * 1000 / len(group))
                    exact(answer, oracle[index], f"{engine} {query['id']} {mode}")
        for mode, values in timings.items():
            yield dict(corpus=corpus, query=query["id"], archetype=query["archetype"], threads=threads,
                       mode=mode, engine=engine, median_ms=statistics.median(values), exact_parity="true")


def parallel(count, duration, work):
    deadline = 0.0
    cancelled = threading.Event()
    errors = []

    def arm():
        nonlocal deadline
        deadline = time.perf_counter() + duration

    gate = threading.Barrier(count, action=arm)

    def run(index):
        try:
            return work(index, gate, lambda: deadline, cancelled)
        except BaseException as error:
            cancelled.set()
            errors.append(error)
            gate.abort()
            return None

    with ThreadPoolExecutor(max_workers=count) as pool:
        results = list(pool.map(run, range(count)))
    if errors:
        raise errors[0]
    return results


def percentile(sorted_values, fraction):
    return sorted_values[math.ceil(len(sorted_values) * fraction) - 1] if sorted_values else 0.0


def serving(path, corpus, engine, queries, sql, oracle, clients, seconds):
    def worker(index, gate, deadline, cancelled):
        with connect(path, 1, read_only=True) as db:
            plans = prepared(db, sql)
            for plan, query, answer in zip(plans, queries, oracle, strict=True):
                exact(execute(db, plan), answer, f"{engine} {query['id']} warmup")
            gate.wait()
            timings = []
            while not cancelled.is_set() and (start := time.perf_counter()) < deadline():
                slot = index % len(queries)
                actual = execute(db, plans[slot])
                end = time.perf_counter()
                exact(actual, oracle[slot], f"{engine} {queries[slot]['id']} client {index}")
                if end <= deadline():
                    timings.append((end - start) * 1000)
                index += 1
            return timings

    times = sorted(value for result in parallel(clients, seconds, worker) for value in result)
    require(times, f"{corpus} {engine}: no timed mixed-serving requests")
    return dict(corpus=corpus, engine=engine, clients=clients, duration_s=seconds,
                requests=len(times), qps=len(times) / seconds, p50_ms=percentile(times, .5),
                p95_ms=percentile(times, .95), exact_parity="true")


def load_batches(run, spec):
    kinds = ("update", "insert", "delete")
    mix = dict(zip(kinds, spec["mix"], strict=True))
    batches = []
    with (run / spec["ops"]).open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            batch = json.loads(line)
            ops = batch["ops"]
            require(batch["generation"] == line_number and len(ops) == spec["batch_size"], "invalid replay generation or size")
            require(Counter(op["op"] for op in ops) == Counter(mix), "incorrect mutation mix")
            require(all((op["op"] == "delete") == (op["doc"] is None) for op in ops), "malformed replay operation")
            keys = [op["pk"] for op in ops]
            require(len(set(keys)) == len(keys), "duplicate keys in replay batch")
            docs = [json.dumps(op["doc"], ensure_ascii=False, separators=(",", ":")) if op["doc"] is not None else None for op in ops]
            batches.append((batch["generation"], keys, docs, [op["op"] for op in ops]))
    require(len(batches) == spec["batch_count"], "incorrect batch count")
    return batches


class Writer:
    def __init__(self, db, fields, layout, mix):
        self.db = db
        self.mix = mix
        self.db.execute("CREATE TEMP TABLE stage11_ops (pk VARCHAR, doc JSON, op VARCHAR)")
        typed = typed_columns(fields) if layout == "Struct" else {}
        projected = "".join(f", {expr} AS {name}" for name, expr in typed.items())
        payload = ["doc", *typed]
        assignments = ", ".join(f"{name} = s.{name}" for name in payload)
        insert_cols = ", ".join(["pk", *payload])
        self.update = f"""UPDATE events AS e SET {assignments}
            FROM (SELECT pk, doc{projected} FROM stage11_ops WHERE op = 'update') AS s WHERE e.pk = s.pk"""
        self.insert = f"""INSERT INTO events ({insert_cols})
            SELECT pk, doc{projected} FROM stage11_ops WHERE op = 'insert'"""

    def commit(self, batch):
        generation, keys, docs, kinds = batch
        db = self.db
        db.execute("BEGIN")
        try:
            db.execute("DELETE FROM stage11_ops")
            db.execute("""INSERT INTO stage11_ops
                SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[])::JSON, unnest(?::VARCHAR[])""",
                       [keys, docs, kinds])
            updates = db.execute(self.update).fetchone()[0]
            inserts = db.execute(self.insert).fetchone()[0]
            deletes = db.execute("""DELETE FROM events USING stage11_ops AS s
                                    WHERE events.pk = s.pk AND s.op = 'delete'""").fetchone()[0]
            require([updates, inserts, deletes] == self.mix, f"generation {generation}: wrong DML row counts")
            db.execute("UPDATE stage11_generation SET generation = ?", [generation])
            db.execute("COMMIT")
        except BaseException:
            db.rollback()
            raise


def live(settled, case, spec, queries, sql, oracle, batches, layout, engine, fixture):
    readers = case["readers"]
    seconds = case["duration_s"]
    label = f"{engine} {case['name']}"
    activity = threading.Lock()
    active = max_active = 0

    def check_all(db, plans, generation):
        for plan, query, answer in zip(plans, queries, oracle[generation], strict=True):
            exact(execute(db, plan), answer, f"{label} {query['id']} generation {generation}")

    with tempfile.TemporaryDirectory(prefix="live-", dir=settled.parent) as directory:
        path = Path(directory) / "live.duckdb"
        shutil.copyfile(settled, path)
        with connect(path, 1) as root:
            root.execute("CREATE TABLE stage11_generation AS SELECT 0::BIGINT AS generation")
            root.execute("SET checkpoint_threshold = '256 MiB'")
            final_plans = prepared(root, sql)
            check_all(root, final_plans, 0)

            def worker(client, gate, deadline, cancelled):
                nonlocal active, max_active
                with root.cursor() as db:
                    if client == readers:
                        writer = Writer(db, spec["fields"], layout, spec["mix"])
                        fixture_plans = prepared(db, sql) if fixture else None
                        gate.wait()
                        origin = deadline() - seconds
                        timings = []
                        for index, batch in enumerate(batches):
                            release = origin + index * spec["batch_size"] / case["offered_ops_per_s"]
                            if cancelled.wait(max(0, release - time.perf_counter())):
                                break
                            start = time.perf_counter()
                            writer.commit(batch)
                            end = time.perf_counter()
                            if end <= deadline():
                                timings.append((end - start) * 1000)
                            if fixture:
                                check_all(db, fixture_plans, batch[0])
                        return timings

                    plans = prepared(db, sql)
                    gate.wait()
                    timings = []
                    verified = previous = 0
                    while not cancelled.is_set() and (start := time.perf_counter()) < deadline():
                        slot = client % len(queries)
                        db.execute("BEGIN")
                        with activity:
                            active += 1
                            max_active = max(max_active, active)
                        try:
                            generation = db.execute("SELECT generation FROM stage11_generation").fetchone()[0]
                            actual = execute(db, plans[slot])
                            db.execute("COMMIT")
                        except BaseException:
                            db.rollback()
                            raise
                        finally:
                            with activity:
                                active -= 1
                        end = time.perf_counter()
                        require(previous <= generation < len(oracle), f"{label} invalid pinned generation {generation}")
                        previous = generation
                        exact(actual, oracle[generation][slot], f"{label} {queries[slot]['id']} generation {generation}")
                        verified += 1
                        if end <= deadline():
                            timings.append((end - start) * 1000)
                        client += 1
                    return timings, verified

            *reads, commits = parallel(readers + 1, seconds, worker)
            require(root.execute("SELECT generation FROM stage11_generation").fetchone()[0] == len(batches), f"{label}: missing committed batches")
            require(root.execute("SELECT count(*) FROM events").fetchone()[0] == spec["final_rows"], f"{label}: incorrect final row count")
            check_all(root, final_plans, len(batches))
            root.execute("CHECKPOINT")

    times = sorted(value for result, _ in reads for value in result)
    require(times, f"{label}: no timed HTAP reads")
    require(max_active >= 2, f"{label}: reader transactions did not overlap")
    verified = sum(count for _, count in reads)
    print(f"{label}: {verified} verified reads, {len(commits)}/{len(batches)} commits in-window, "
          f"{max_active} overlapping readers, 0 conflicts", flush=True)
    return dict(corpus=case["corpus"], case=case["name"], readers=readers, writers=1,
                offered_ops_per_s=case["offered_ops_per_s"], duration_s=seconds, engine=engine,
                read_qps=len(times) / seconds, read_p50_ms=percentile(times, .5),
                read_p95_ms=percentile(times, .95), write_ops_per_s=len(commits) * spec["batch_size"] / seconds,
                commit_p50_ms=percentile(sorted(commits), .5), verified_reads=verified, exact_parity="true")


def snapshot(work):
    if (work / "manifest.json").is_file():
        return work
    pointer = work if work.is_file() else work / "stage11-latest"
    name = pointer.read_text(encoding="utf-8").strip()
    require(re.fullmatch(r"stage11-[0-9]+", name), "invalid Stage 11 pointer")
    return pointer.parent / name


def publish(run, docs, measured, manifest):
    corpora = manifest["corpora"]
    keys = [("corpus", "engine"), ("corpus", "query", "mode", "engine"),
            ("corpus", "engine"), ("case", "engine")]
    static_keys = {(corpus, engine) for corpus in corpora for engine in RUST}
    coverage = [static_keys, {(corpus, query["id"], mode, engine)
                              for corpus, spec in corpora.items() for query in spec["queries"]
                              for mode in ("cold", "warm") for engine in RUST}, static_keys,
                {(case["name"], engine) for case in manifest["cases"] for engine in RUST_LIVE}]
    docs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="stage11-report-", dir=docs) as directory:
        draft = Path(directory)
        for filename, new_rows, fields, expected in zip(FILES, measured, keys, coverage, strict=True):
            with (run / filename).open(newline="", encoding="utf-8") as stream:
                old = csv.DictReader(stream)
                headers = old.fieldnames
                rust_rows = [row for row in old if not row["engine"].startswith("DuckDB-")]
            key = lambda row: tuple(row[field] for field in fields)
            require(len(rust_rows) == len(expected) and {key(row) for row in rust_rows} == expected,
                    f"{filename}: incomplete or duplicated Rust snapshot")
            duck_expected = {(*identity[:-1], f"DuckDB-{VERSION}-{layout}") for identity in expected for layout in LAYOUTS}
            require(len(new_rows) == len(duck_expected) and {key(row) for row in new_rows} == duck_expected,
                    f"{filename}: incomplete or duplicated DuckDB results")
            with (draft / filename).open("w", newline="", encoding="utf-8") as stream:
                out = csv.DictWriter(stream, fieldnames=headers)
                out.writeheader()
                out.writerows([*rust_rows, *new_rows])
        report = (run / REPORT).read_text(encoding="utf-8").replace(
            "Run the DuckDB companion on this snapshot to add its rows.\n\n", "")
        report += ("\n## DuckDB 2.0.1\n\nBoth layouts read the Rust snapshot's exact `pk` and `doc` rows. "
                   "Both store JSON and an ART primary-key index; Struct also stores typed query columns. "
                   "Text filters use ASCII-only case folding and exact ASCII-alphanumeric token boundaries. "
                   "All static and live answers passed exact parity. Each live reader ran in a transaction "
                   "that pinned both the generation and the data; a single writer replayed all batches, "
                   "with zero conflicts.\n\n| Case | Engine | Verified reads | Read QPS | Durable ops/s |\n"
                   "|---|---|---:|---:|---:|\n")
        for row in measured[3]:
            report += (f"| {row['case']} | {row['engine']} | {row['verified_reads']} | "
                       f"{row['read_qps']:.1f} | {row['write_ops_per_s']:.1f} |\n")
        (draft / REPORT).write_text(report, encoding="utf-8")
        for filename in (*FILES, REPORT):
            os.replace(draft / filename, docs / filename)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=ROOT / "bench-data/stage6-work",
                        help="work directory, stage11-latest pointer, or Stage 11 snapshot directory")
    parser.add_argument("--docs", type=Path, default=ROOT / "docs")
    parser.add_argument("--test-tokenizer", action="store_true", help="run only the DuckDB tokenizer parity test")
    args = parser.parse_args()
    require(duckdb.__version__ == VERSION, f"DuckDB {VERSION} required, found {duckdb.__version__}")
    test_tokenizer()
    if args.test_tokenizer:
        print("DuckDB ASCII tokenizer parity passed")
        return
    run = snapshot(args.work.resolve())
    manifest = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
    oracle = json.loads((run / "oracle.json").read_text(encoding="utf-8"))
    require(manifest["version"] == 1, "unsupported Stage 11 manifest version")
    footprints, latencies, rates, live_rows = [], [], [], []
    with tempfile.TemporaryDirectory(prefix="duckdb-stage11-", dir=run) as directory:
        for corpus, spec in manifest["corpora"].items():
            queries = spec["queries"]
            generations = oracle[corpus]
            batches = load_batches(run, spec)
            require(len(generations) == len(batches) + 1, f"{corpus}: missing generation oracle")
            for layout in LAYOUTS:
                engine = f"DuckDB-{VERSION}-{layout}"
                print(f"{corpus} {engine}: build, 8T latency, mixed 8C serving", flush=True)
                path = Path(directory) / f"{corpus}-{layout}.duckdb"
                sql = [[statement_sql(stmt, spec["fields"], layout) for stmt in query["statements"]] for query in queries]
                footprints.append(build(path, run / spec["ndjson"], spec, layout, manifest["threads"], corpus, engine))
                latencies.extend(latency(path, corpus, engine, queries, sql, generations[0], manifest["threads"], manifest["samples"]))
                rates.append(serving(path, corpus, engine, queries, sql, generations[0], manifest["clients"], manifest["qps_duration_s"]))
                for case in manifest["cases"]:
                    if case["corpus"] == corpus:
                        live_rows.append(live(path, case, spec, queries, sql, generations, batches, layout, engine, manifest["fixture"]))
                path.unlink()
    publish(run, args.docs, (footprints, latencies, rates, live_rows), manifest)


if __name__ == "__main__":
    main()
