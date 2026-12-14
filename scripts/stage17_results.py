"""Shared completeness checks for the Stage 17 CSVs."""

import csv
import math

CORPORA = ("bluesky", "http_logs", "bgl")
ENGINES = ("ASTRSC05-Legacy-SQL", "ASTRSC06-TPDE-JIT-SQL", "Tantivy-0.27.0-MultiSeg",
           "DuckDB-2.0.1-Struct", "DuckDB-2.0.1-JSON")
QUERIES = ("Q1-PointEq", "Q2-RareText", "Q3-PrefixScan", "Q4-AnalyticalRollup", "Q5-HeavyCompute")
FILES = ("stage17-footprint.csv", "stage17-8t-latency.csv", "stage17-8c-qps.csv")
MANIFEST = "stage17-manifest.json"


def read_results(directory, manifest, rust_only=False):
    """Reject duplicate, stale, incomplete and unverified measurement sets."""
    engines = ENGINES[:3] if rust_only else ENGINES
    expected = [
        {(c, e.removesuffix("-SQL")) for c in CORPORA for e in engines},
        {(c, e, q, mode) for c in CORPORA for e in engines for q in QUERIES
         for mode in (("warm", "cold_decode") if e in ENGINES[:2] else ("warm",))},
        {(c, e) for c in CORPORA for e in engines if e != ENGINES[-1]},
    ]
    metrics = [("total_mb", "build_8t_docs_per_s", "build_8t_s"), ("median_ms", "p95_ms"),
               ("qps", "p50_ms", "p95_ms", "p99_ms", "total_queries")]
    results = []
    for i, name in enumerate(FILES):
        rows = {}
        with (directory / name).open(newline="", encoding="utf-8") as stream:
            for row in csv.DictReader(stream):
                corpus, engine = row["corpus"], row["engine"]
                if rust_only and engine in ENGINES[3:]:
                    continue
                key = (corpus, engine)
                if i == 1:
                    key += (row["query"], row["cache_mode"])
                if (key in rows or key not in expected[i]
                        or int(row["rows"]) != manifest["corpora"][corpus]["rows"]
                        or (i and row["verified"] != "true")
                        or (i == 1 and row["threads"] != "8")
                        or (i == 2 and (row["clients"] != "8"
                                        or float(row["duration_s"]) != manifest["qps_duration_s"]))
                        or any(not 0 < float(row[k]) < math.inf for k in metrics[i])):
                    raise ValueError(f"{name}: invalid or duplicate result {key}")
                rows[key] = row
        if rows.keys() != expected[i]:
            raise ValueError(f"{name}: missing {len(expected[i] - rows.keys())} results")
        results.append(rows)
    return results
