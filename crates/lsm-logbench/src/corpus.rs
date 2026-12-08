use std::borrow::Cow;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, ensure};
use lsm_engine::ColumnType::{self, Bytes, DictBytes, Int64};
use serde::{Deserialize, Serialize};

pub const STREAM_ROWS: usize = 50_000;
pub const BATCH_ROWS: usize = 1_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Dataset {
    Bgl,
    HttpLogs,
}

impl Dataset {
    pub const ALL: [Self; 2] = [Self::Bgl, Self::HttpLogs];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Bgl => "bgl",
            Self::HttpLogs => "http_logs",
        }
    }

    pub const fn columns(self) -> [&'static str; 5] {
        match self {
            Self::Bgl => ["ts", "level", "component", "node", "message"],
            Self::HttpLogs => ["ts", "status", "size", "clientip", "request"],
        }
    }

    pub const fn types(self) -> [ColumnType; 5] {
        match self {
            Self::Bgl => [Int64, DictBytes, DictBytes, Bytes, Bytes],
            Self::HttpLogs => [Int64, Int64, Int64, Bytes, Bytes],
        }
    }

    pub const fn rows(self) -> usize {
        match self {
            Self::Bgl => 4_747_963,
            Self::HttpLogs => 2_708_746,
        }
    }

    pub const fn bounds(self) -> (i64, i64) {
        match self {
            Self::Bgl => (1_117_838_570, 1_136_390_405),
            Self::HttpLogs => (893_964_617, 894_225_595),
        }
    }

    pub const fn bulk_rows(self) -> usize {
        match self {
            Self::Bgl => self.rows() - STREAM_ROWS,
            Self::HttpLogs => self.rows(),
        }
    }

    pub fn read(self, input: &Path, mut visit: impl FnMut(usize, Row) -> Result<()>) -> Result<()> {
        self.read_with_source(input, |id, row, _| visit(id, row))
    }

    /// Read the parsed row and its original line, excluding the line ending.
    pub fn read_with_source(
        self,
        input: &Path,
        mut visit: impl FnMut(usize, Row, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut command = match self {
            Self::Bgl => {
                let mut command = Command::new("unzip");
                command.arg("-p").arg(input.join("BGL.zip")).arg("BGL.log");
                command
            }
            Self::HttpLogs => {
                let mut command = Command::new("bzcat");
                command.arg(input.join("documents-181998.json.bz2"));
                command
            }
        };
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut input =
            BufReader::with_capacity(1 << 20, child.stdout.take().context("archive pipe")?);
        let mut line = Vec::new();
        let result = (|| {
            let mut count = 0;
            let (first, last) = self.bounds();
            let mut previous = first;
            while input.read_until(b'\n', &mut line)? != 0 {
                if line.last() == Some(&b'\n') {
                    line.pop();
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                }
                let row = self
                    .parse(&line)
                    .with_context(|| format!("{} line {}", self.name(), count + 1))?;
                ensure!(
                    row.ts >= previous,
                    "{} timestamp regressed at line {}",
                    self.name(),
                    count + 1
                );
                ensure!(
                    count != 0 || row.ts == first,
                    "{} first timestamp",
                    self.name()
                );
                previous = row.ts;
                visit(count, row, &line)?;
                count += 1;
                line.clear();
            }
            ensure!(
                (count, previous) == (self.rows(), last),
                "{} archive count or last timestamp",
                self.name()
            );
            Ok(())
        })();
        drop(input);
        let status = child.wait()?;
        result?;
        ensure!(status.success(), "archive extraction failed: {status}");
        Ok(())
    }

    pub fn parse(self, line: &[u8]) -> Result<Row> {
        match self {
            Self::Bgl => parse_bgl(line),
            Self::HttpLogs => {
                let row: HttpRow = serde_json::from_slice(line)?;
                Ok(Row {
                    ts: row.ts,
                    fields: Fields::Http {
                        status: row.status,
                        size: row.size,
                    },
                    address: row.clientip,
                    text: row.request,
                })
            }
        }
    }

    pub fn read_csv(
        self,
        path: &Path,
        mut visit: impl FnMut(usize, Row) -> Result<()>,
    ) -> Result<()> {
        let mut reader = csv::Reader::from_path(path)?;
        ensure!(
            reader.headers()?.iter().eq(self.columns()),
            "unexpected {} CSV header",
            self.name()
        );
        for (id, record) in reader.records().enumerate() {
            let record = record?;
            let fields = match self {
                Self::Bgl => Fields::Bgl {
                    level: record[1].to_owned(),
                    component: record[2].to_owned(),
                },
                Self::HttpLogs => Fields::Http {
                    status: record[1].parse()?,
                    size: record[2].parse()?,
                },
            };
            visit(
                id,
                Row {
                    ts: record[0].parse()?,
                    fields,
                    address: record[3].to_owned(),
                    text: record[4].to_owned(),
                },
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fields {
    Bgl { level: String, component: String },
    Http { status: i64, size: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub ts: i64,
    pub fields: Fields,
    pub address: String,
    pub text: String,
}

impl Row {
    pub fn write_csv(&self, writer: &mut csv::Writer<impl std::io::Write>) -> Result<()> {
        match &self.fields {
            Fields::Bgl { level, component } => {
                writer.serialize((self.ts, level, component, &self.address, &self.text))?;
            }
            Fields::Http { status, size } => {
                writer.serialize((self.ts, status, size, &self.address, &self.text))?;
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct HttpRow {
    #[serde(rename = "@timestamp")]
    ts: i64,
    status: i64,
    size: i64,
    clientip: String,
    request: String,
}

fn parse_bgl(mut line: &[u8]) -> Result<Row> {
    let mut header = [b"".as_slice(); 9];
    for field in &mut header {
        line = trim_start(line);
        ensure!(!line.is_empty(), "incomplete BGL header");
        let end = line.iter().position(ascii_whitespace).unwrap_or(line.len());
        (*field, line) = line.split_at(end);
    }
    Ok(Row {
        ts: std::str::from_utf8(header[1])?.parse()?,
        fields: Fields::Bgl {
            component: latin1(header[7]).into_owned(),
            level: latin1(header[8]).into_owned(),
        },
        address: latin1(header[3]).into_owned(),
        text: latin1(trim_start(line)).into_owned(),
    })
}

fn trim_start(line: &[u8]) -> &[u8] {
    &line[line
        .iter()
        .take_while(|byte| ascii_whitespace(byte))
        .count()..]
}

fn latin1(bytes: &[u8]) -> Cow<'_, str> {
    if bytes.is_ascii() {
        Cow::Borrowed(std::str::from_utf8(bytes).expect("ASCII text"))
    } else {
        Cow::Owned(bytes.iter().copied().map(char::from).collect())
    }
}

fn ascii_whitespace(byte: &u8) -> bool {
    matches!(byte, b' ' | b'\t'..=b'\r')
}
