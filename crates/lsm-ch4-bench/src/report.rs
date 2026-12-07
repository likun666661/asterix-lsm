use std::fmt::Write;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use crate::{Args, BenchResult};

#[derive(Debug, PartialEq)]
pub(crate) struct Cell(String);

impl Cell {
    pub(crate) fn float(value: f64) -> Self {
        Self(format!("{value:.6}"))
    }
    pub(crate) fn ms(duration: Duration) -> Self {
        Self::float(duration.as_secs_f64() * 1000.0)
    }
    fn number(&self) -> f64 {
        self.0.parse().expect("numeric report column")
    }
}

impl From<&str> for Cell {
    fn from(value: &str) -> Self {
        Self(value.into())
    }
}

macro_rules! integer_cell {
    ($($ty:ty),+) => { $(impl From<$ty> for Cell { fn from(value: $ty) -> Self { Self(value.to_string()) } })+ };
}
integer_cell!(i32, i64, u64, usize);

pub(crate) struct Table {
    file: &'static str,
    columns: &'static [&'static str],
    rows: Vec<Vec<Cell>>,
}

impl Table {
    fn new(file: &'static str, columns: &'static [&'static str]) -> Self {
        Self {
            file,
            columns,
            rows: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, row: Vec<Cell>) {
        assert_eq!(row.len(), self.columns.len(), "{}", self.file);
        self.rows.push(row);
    }

    fn dump(&self, output: &std::path::Path, report: &mut String) -> BenchResult {
        let path = output.join(self.file);
        let mut csv = csv::Writer::from_path(&path)?;
        csv.write_record(self.columns)?;
        for row in &self.rows {
            csv.write_record(row.iter().map(|cell| &cell.0))?;
        }
        csv.flush()?;
        let mut csv = csv::Reader::from_path(&path)?;
        assert!(csv.headers()?.iter().eq(self.columns.iter().copied()));
        let actual = csv.records().collect::<Result<Vec<_>, _>>()?;
        assert_eq!(actual.len(), self.rows.len());
        for (actual, expected) in actual.iter().zip(&self.rows) {
            assert!(
                actual
                    .iter()
                    .eq(expected.iter().map(|cell| cell.0.as_str()))
            );
        }
        writeln!(report, "CSV: [`{}`]({}).\n", self.file, self.file)?;
        writeln!(report, "| {} |", self.columns.join(" | "))?;
        writeln!(
            report,
            "|{}|",
            self.columns
                .iter()
                .map(|_| "---")
                .collect::<Vec<_>>()
                .join("|")
        )?;
        for row in &self.rows {
            writeln!(
                report,
                "| {} |",
                row.iter()
                    .map(|cell| cell.0.as_str())
                    .collect::<Vec<_>>()
                    .join(" | ")
            )?;
        }
        writeln!(report)?;
        Ok(())
    }
}

pub(crate) struct Report {
    records: u32,
    payload_bytes: u32,
    repetitions: u32,
    seed: u64,
    output: PathBuf,
    pub(crate) navigation_layout: String,
    pub(crate) navigation: Table,
    pub(crate) ingestion: Table,
    pub(crate) pruning: Table,
    pub(crate) concurrency: Table,
    pub(crate) sql: Table,
    pub(crate) explains: Vec<(String, String, String)>,
}

impl Report {
    pub(crate) fn new(args: &Args) -> Self {
        Self {
            records: args.records,
            payload_bytes: args.payload_bytes,
            repetitions: args.repetitions,
            seed: args.seed,
            output: args.output.clone(),
            navigation_layout: String::new(),
            navigation: Table::new(
                "stage2-ch4-navigation.csv",
                &[
                    "selectivity_pct",
                    "path",
                    "rows",
                    "ms",
                    "primary_blocks",
                    "secondary_blocks",
                    "bloom_checks",
                    "bloom_positives",
                    "cache_hits",
                    "cache_misses",
                ],
            ),
            ingestion: Table::new(
                "stage2-ch4-ingestion.csv",
                &[
                    "strategy",
                    "updates_pct",
                    "distribution",
                    "writes",
                    "ms",
                    "records_per_second",
                    "primary_blocks",
                    "pki_blocks",
                    "repair_ms",
                    "merge_rejected",
                ],
            ),
            pruning: Table::new(
                "stage2-ch4-pruning.csv",
                &[
                    "strategy",
                    "window",
                    "days",
                    "rows",
                    "ms",
                    "components_total",
                    "components_pruned",
                    "components_scanned",
                    "entries_scanned",
                    "entries_bitmap_skipped",
                    "blocks_read",
                ],
            ),
            concurrency: Table::new(
                "stage2-ch4-concurrency.csv",
                &[
                    "mode",
                    "updates_pct",
                    "writes",
                    "writer_ms",
                    "records_per_second",
                    "compactions",
                    "compaction_ms",
                    "bitmap_mutations",
                    "side_mutations",
                    "side_transfers",
                    "lock_waits",
                ],
            ),
            sql: Table::new(
                "stage2-ch4-sql.csv",
                &[
                    "query",
                    "operator",
                    "ms",
                    "speedup",
                    "primary_blocks",
                    "pki_blocks",
                    "secondary_blocks",
                ],
            ),
            explains: Vec::new(),
        }
    }

    pub(crate) fn finish(self, elapsed: Duration) -> BenchResult {
        self.verify();
        fs::create_dir_all(&self.output)?;
        let mut report = String::new();
        writeln!(report, "# Stage 2 — Chapter 4 benchmark results\n")?;
        writeln!(
            report,
            "Observed release-mode run on `{}/{}` with {} available CPUs. Suite elapsed {:.2} s (excludes compilation).\n",
            std::env::consts::OS,
            std::env::consts::ARCH,
            std::thread::available_parallelism()?,
            elapsed.as_secs_f64()
        )?;
        writeln!(
            report,
            "```sh\nPATH=\"$HOME/.cargo/bin:$PATH\" cargo run --release -p lsm-ch4-bench -- --records {} --payload-bytes {} --seed {} --repetitions {} --output docs\n```\n",
            self.records, self.payload_bytes, self.seed, self.repetitions
        )?;
        writeln!(
            report,
            "{} initial rows × {} payload bytes. Each tree has a 4 MiB decoded block cache; query trials start with empty decoded caches. The OS page cache is not cleared: block reads are file fetches/decodes, not necessarily physical device I/O. Query rows report the median-latency sample (upper median for even repetition counts). WAL sync is deferred to rotation/checkpoint. Ingestion includes flush and compaction drain; SQL timings include planning and collection.\n",
            self.records, self.payload_bytes
        )?;
        writeln!(
            report,
            "## 2.1 Navigation and selectivity\n\nPrimary SSTables per level: `{}`. Initial users are a seeded permutation of PKs, so user selectivity does not imply PK locality.\n",
            self.navigation_layout
        )?;
        for slot in 0..3 {
            let mut previous = None;
            let mut transitions = Vec::new();
            for group in self.navigation.rows.as_chunks::<4>().0 {
                let pct = group[slot][0].0.as_str();
                let faster = group[slot][3].number() < group[3][3].number();
                if let Some((other_pct, other_faster)) = previous
                    && other_faster != faster
                {
                    transitions.push(format!("{other_pct}%–{pct}%"));
                }
                previous = Some((pct, faster));
            }
            let won = self
                .navigation
                .rows
                .as_chunks::<4>()
                .0
                .iter()
                .filter(|group| group[slot][3].number() < group[3][3].number())
                .map(|group| format!("{}%", group[slot][0].0))
                .collect::<Vec<_>>();
            writeln!(
                report,
                "- `{}` beats full scan at {}. Observed crossover bracket(s): {}.",
                self.navigation.rows[slot][1].0,
                if won.is_empty() {
                    "no sampled point".into()
                } else {
                    won.join(", ")
                },
                if transitions.is_empty() {
                    "none in sweep".into()
                } else {
                    transitions.join(", ")
                }
            )?;
        }
        writeln!(
            report,
            "\nCrossover brackets describe the measured grid; they do not interpolate an unmeasured percentage.\n"
        )?;
        self.navigation.dump(&self.output, &mut report)?;
        writeln!(
            report,
            "## 2.2 Upsert ingestion\n\nHistorical updates draw from the initial ID population with replacement. Zipf has exponent 0.99; append IDs are new. Repair time is cumulative worker callback time for merge or explicit pass time for standalone (it can overlap ingestion). Block columns count foreground/cache-backed fetches, not streaming compaction reads.\n"
        )?;
        self.ingestion.dump(&self.output, &mut report)?;
        writeln!(
            report,
            "## 2.3 Range pruning\n\nInitial timestamps occupy days 0–182.5. An equally long stream follows in timestamp order, with 50% historical updates and 50% appends. Old windows start at day zero; recent windows end at day 365.\n"
        )?;
        for strategy in ["eager", "validation", "mutable-bitmap"] {
            let ratios: Vec<_> = self
                .pruning
                .rows
                .iter()
                .filter(|row| row[0].0 == strategy && row[1].0 == "old")
                .map(|row| format!("{}/{}", row[6].0, row[5].0))
                .collect();
            writeln!(
                report,
                "- `{strategy}` pruned/total components for the five old windows: {}.",
                ratios.join(", ")
            )?;
        }
        writeln!(
            report,
            "\nPartitions with both old and recent live rows remain candidates even with bitmaps; pruning is not a per-row index.\n"
        )?;
        self.pruning.dump(&self.output, &mut report)?;
        writeln!(
            report,
            "## 2.4a Compaction concurrency\n\nFour writer threads shard by primary key to preserve each key's update order. The validation baseline has no bitmap concurrency control. Primary background output is capped at 75 MB/s in all modes. Writer time excludes the final drain; compaction time includes the drain and sums per-job time.\n"
        )?;
        self.concurrency.dump(&self.output, &mut report)?;
        writeln!(
            report,
            "## 2.4b DataFusion SQL\n\nFull scan disables provider pushdown but keeps DataFusion's residual filters. The optimized runs use the same dataset and produce identical Arrow results.\n"
        )?;
        self.sql.dump(&self.output, &mut report)?;
        for (name, sql, plan) in self.explains {
            writeln!(
                report,
                "### {name}\n\n```sql\n{sql}\n```\n\n```text\n{}\n```\n",
                plan.trim_end()
            )?;
        }
        writeln!(
            report,
            "## Verification\n\nEach navigation path was checked against a full-scan result; ingestion, pruning, and concurrent final rows were checked against ordered in-memory models. SQL batches, selected physical operators, index-only primary reads, component accounting, throughput/speedup formulas, and CSV round-trips were checked during the run."
        )?;
        fs::write(self.output.join("stage2-benchmark-report.md"), report)?;
        Ok(())
    }

    fn verify(&self) {
        assert_eq!(self.navigation.rows.len(), 40);
        assert_eq!(self.ingestion.rows.len(), 15);
        assert_eq!(self.pruning.rows.len(), 30);
        assert_eq!(self.concurrency.rows.len(), 9);
        assert_eq!(self.sql.rows.len(), 6);
        assert_eq!(self.explains.len(), 6);
        for row in self.ingestion.rows.iter().chain(&self.concurrency.rows) {
            let (writes, elapsed, rate) = if row.len() == 10 {
                (3, 4, 5)
            } else {
                (2, 3, 4)
            };
            let derived = row[writes].number() * 1000.0 / row[elapsed].number();
            assert!((row[rate].number() / derived - 1.0).abs() < 0.00001);
        }
        for row in &self.pruning.rows {
            assert_eq!(row[5].number(), row[6].number() + row[7].number());
            assert!(row[9].number() <= row[8].number());
            if self.records == 100_000 && row[0].0 == "validation" && row[1].0 == "old" {
                assert_eq!(row[6].number(), 0.0);
            }
        }
        for pair in self.sql.rows.as_chunks::<2>().0 {
            assert!(
                (pair[0][2].number() / pair[1][2].number() - pair[1][3].number()).abs() < 0.00001
            );
        }
    }
}
