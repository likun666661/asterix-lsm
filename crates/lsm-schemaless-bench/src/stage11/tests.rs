use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{Corpus, Profile, experiment, workload};
use crate::Result;

struct Scratch(PathBuf, bool);

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.1 {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

#[test]
fn all_queries_and_mow_generations_match_on_exported_fixture() -> Result<()> {
    let output = std::env::var_os("STAGE11_FIXTURE_DIR");
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let scratch = Scratch(
        output.as_ref().map_or_else(
            || std::env::temp_dir().join(format!("stage11-fixture-{stamp}")),
            PathBuf::from,
        ),
        output.is_some(),
    );
    let name = format!("stage11-{stamp}");
    let run = scratch.0.join(&name);
    let docs = scratch.0.join("docs");
    fs::create_dir_all(&run)?;
    let rows = 96;
    let profile = Profile {
        leaf_rows: 8,
        samples: 1,
        qps_seconds: 0.3,
        fixture: true,
    };
    experiment(&run, &docs, profile, [rows; 3], |corpus| {
        let mut output = BufWriter::new(File::create(run.join(corpus.ndjson()))?);
        for number in 0..rows {
            let doc = match corpus {
                Corpus::Bluesky => {
                    let text = match number {
                        0 => json!("AA Thank yOU é"),
                        1 => json!("aa!"),
                        2 => json!(format!("{}AA thankonly youtoo", "q".repeat(65))),
                        3 => Value::Null,
                        _ => json!("thank-you K A"),
                    };
                    json!({"did": format!("did:fixture:{}", number / 3), "time_us": 1_000_000 + number * 911 % 3_000,
                        "commit": {"collection": if number.is_multiple_of(17) { Value::Null } else { json!(format!("collection{}", number % 13)) }, "record":{"text":text}}})
                }
                Corpus::HttpLogs => json!({
                    "clientip": format!("10.0.0.{}", number / 3), "timestamp": 894_221_900 + number * 3,
                    "status": if number == 11 { Value::Null } else { json!(200 + number % 3) },
                    "size": if number.is_multiple_of(3) { Value::Null } else { json!(number) },
                    "request": match number { 0 => "GET /SAPHOTO3.gif", 1 => "get /saphoto3.html", 2 => "concacaf_html", _ => "GET /index.html" }
                }),
                Corpus::Bgl => json!({
                    "node": format!("node{}", number / 3), "timestamp": 1_135_785_500 + number + if number > 90 { 100 } else { 0 },
                    "level": if number.is_multiple_of(3) { "FATAL" } else { "INFO" }, "component": if number.is_multiple_of(7) { Value::Null } else { json!("APP") },
                    "message": if number < 2 { "MACHINE error: 0x0639e2e0" } else { "machine error café" }
                }),
            };
            workload::line(
                &mut output,
                &workload::InputRow {
                    pk: format!("fixture/{number:04}"),
                    doc,
                },
            )?;
        }
        output.flush()?;
        Ok(())
    })?;
    let answer: Value = serde_json::from_reader(File::open(run.join("oracle.json"))?)?;
    for corpus in Corpus::ALL {
        assert_eq!(answer[corpus.name()].as_array().unwrap().len(), 4);
        assert_eq!(answer[corpus.name()][0][0][1], json!([[0, null]]));
    }
    assert_eq!(answer["bluesky"][0][2][0], json!([[2]]));
    assert_eq!(answer["bluesky"][0][4][0].as_array().unwrap().len(), 10);
    assert_eq!(answer["http_logs"][0][1][0], json!([[2]]));
    assert_eq!(answer["http_logs"][0][2][0], json!([[1, 2]]));
    assert_eq!(answer["bgl"][0][1][0], json!([[2]]));
    assert_eq!(answer["bgl"][0][3][0], json!([[5]]));
    fs::write(scratch.0.join("stage11-latest"), format!("{name}\n"))?;
    Ok(())
}
