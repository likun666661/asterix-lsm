use crate::stage11::workload::Corpus;

pub(crate) struct Query {
    pub name: &'static str,
    pub sql: &'static str,
    pub group_keys: usize,
    pub expects_jit: bool,
}

pub(crate) fn queries(corpus: Corpus) -> &'static [Query; 4] {
    match corpus {
        Corpus::Bluesky => &BLUESKY,
        Corpus::HttpLogs => &HTTP_LOGS,
        Corpus::Bgl => &BGL,
    }
}

const BLUESKY: [Query; 4] = [
    Query {
        name: "BS1-PolyScore",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM((((CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.015 + 1.25)
          * ((CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.002 - 0.5)
          + (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.75) * 0.5) AS score,
       COUNT(json_get_i64(_doc, '$.time_us')) AS cnt
FROM events",
    },
    Query {
        name: "BS2-CaseWindow",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM(CASE WHEN CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 > 7130.0
                     AND CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 < 7135.0
                     THEN (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 1.75 + 12.5
                WHEN CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 >= 7135.0
                     THEN (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 2.5 - 30.0
                ELSE (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.5 + 1.0 END) AS weighted,
       MIN(json_get_i64(_doc, '$.time_us')) AS min_ts,
       MAX(json_get_i64(_doc, '$.time_us')) AS max_ts,
       COUNT(json_get_i64(_doc, '$.time_us')) AS cnt
FROM events
WHERE (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) > 7100.0",
    },
    Query {
        name: "BS3-SecBucketAgg",
        group_keys: 1,
        expects_jit: true,
        sql: r"SELECT (json_get_i64(_doc, '$.time_us') / 1000000) AS sec_bucket,
       COUNT(json_get_i64(_doc, '$.time_us')) AS cnt,
       MIN(json_get_i64(_doc, '$.time_us')) AS first_ts,
       MAX(json_get_i64(_doc, '$.time_us')) AS last_ts,
       SUM(CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) AS sum_dt
FROM events
GROUP BY 1",
    },
    Query {
        name: "BS4-StorageBoundAgg",
        group_keys: 0,
        expects_jit: false,
        sql: r"SELECT COUNT(json_get_i64(_doc, '$.time_us')), SUM(json_get_i64(_doc, '$.time_us')) FROM events",
    },
];

const HTTP_LOGS: [Query; 4] = [
    Query {
        name: "HL1-SlaBilling",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM(CASE WHEN json_get_i64(_doc, '$.status') >= 500
                     THEN CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 2.5 + 100.0
                WHEN json_get_i64(_doc, '$.status') >= 400
                     THEN CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 1.25 + 10.0
                ELSE CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.1 + 0.5 END) AS sla_cost,
       SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) / NULLIF(CAST(json_get_i64(_doc, '$.status') AS DOUBLE), 0.0)) AS bytes_per_code,
       COUNT(json_get_i64(_doc, '$.size')) AS cnt
FROM events",
    },
    Query {
        name: "HL2-StatusRollup",
        group_keys: 1,
        expects_jit: true,
        sql: r"SELECT json_get_i64(_doc, '$.status') AS status,
       SUM(json_get_i64(_doc, '$.size')) AS sum_bytes,
       SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.0009765625) AS sum_kib,
       SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * (1.0 + CAST(json_get_i64(_doc, '$.status') - 200 AS DOUBLE) * 0.001)) AS weighted_bytes,
       MIN(json_get_i64(_doc, '$.size')) AS min_bytes,
       MAX(json_get_i64(_doc, '$.size')) AS max_bytes,
       COUNT(json_get_i64(_doc, '$.size')) AS reqs
FROM events
WHERE (json_get_i64(_doc, '$.size') > 256 AND json_get_i64(_doc, '$.status') <> 304)
   OR json_get_i64(_doc, '$.status') >= 500
GROUP BY 1",
    },
    Query {
        name: "HL3-HourStatusCube",
        group_keys: 2,
        expects_jit: true,
        sql: r"SELECT (json_get_i64(_doc, '$.timestamp') / 3600) AS hour_bucket,
       json_get_i64(_doc, '$.status') AS status,
       SUM(json_get_i64(_doc, '$.size')) AS sum_bytes,
       SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.001) AS sum_kb,
       COUNT(json_get_i64(_doc, '$.size')) AS reqs
FROM events
WHERE json_get_i64(_doc, '$.size') >= 0
GROUP BY 1, 2",
    },
    Query {
        name: "HL4-TrafficAnomaly",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM(((CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.001 + 2.0)
          * (CAST(json_get_i64(_doc, '$.status') - 200 AS DOUBLE) * 0.01 - 1.0)
          + CAST(json_get_i64(_doc, '$.timestamp') - 894221900 AS DOUBLE) * 0.00001)
          * (CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.0001 + 0.5)
          - CAST(-json_get_i64(_doc, '$.status') AS DOUBLE) * 0.125) AS anomaly,
       COUNT(*) AS reqs
FROM events",
    },
];

const BGL: [Query; 4] = [
    Query {
        name: "BGL1-DecayScore",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM((((CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.25 + 1.5)
          * ((CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.05 - 0.75)
          + (CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.33) * 0.5) AS score,
       COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt
FROM events",
    },
    Query {
        name: "BGL2-CaseWindow",
        group_keys: 0,
        expects_jit: true,
        sql: r"SELECT SUM(CASE WHEN (json_get_i64(_doc, '$.timestamp') - 1117838570) > 10000000
                     THEN CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 1.5 + 50.0
                WHEN (json_get_i64(_doc, '$.timestamp') - 1117838570) > 5000000
                     THEN CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.75 + 10.0
                ELSE CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.25 + 1.0 END) AS weighted,
       MIN(json_get_i64(_doc, '$.timestamp')) AS min_ts,
       MAX(json_get_i64(_doc, '$.timestamp')) AS max_ts,
       COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt
FROM events
WHERE (CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.001) >= 0.0",
    },
    Query {
        name: "BGL3-HourRollup",
        group_keys: 1,
        expects_jit: true,
        sql: r"SELECT (json_get_i64(_doc, '$.timestamp') / 3600) AS hour_bucket,
       COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt,
       MIN(json_get_i64(_doc, '$.timestamp')) AS min_ts,
       MAX(json_get_i64(_doc, '$.timestamp')) AS max_ts,
       SUM(CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.001) AS sum_ksec
FROM events
GROUP BY 1",
    },
    Query {
        name: "BGL4-StorageBoundAgg",
        group_keys: 0,
        expects_jit: false,
        sql: r"SELECT COUNT(json_get_i64(_doc, '$.timestamp')), SUM(json_get_i64(_doc, '$.timestamp')) FROM events",
    },
];
