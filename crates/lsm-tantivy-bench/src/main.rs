mod footprint;
mod ingest;
mod timing;

use std::fs;
use std::path::PathBuf;

use anyhow::{Result, bail, ensure};
use serde::Deserialize;

const BLOCK: &str = "asterix-lsm-BlockFst";
const DIRECT: &str = "asterix-lsm-DirectFst";
const MULTI: &str = "Tantivy-MultiSeg";
const SINGLE: &str = "Tantivy-1Seg";

#[derive(Deserialize)]
struct Manifest {
    events: usize,
    native_live: usize,
    live: usize,
    historical_edits: usize,
    historical_deletes: usize,
    native_max_us: i64,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [stage, input, work, output] = &args[..] else {
        bail!(
            "usage: lsm-tantivy-bench <ingest|footprint|queries> <input-dir> <work-dir> <output-dir>"
        );
    };
    let (input, work, output) = (
        PathBuf::from(input),
        PathBuf::from(work),
        PathBuf::from(output),
    );
    let manifest: Manifest = serde_json::from_reader(fs::File::open(input.join("manifest.json"))?)?;
    ensure!(
        (
            manifest.events,
            manifest.native_live,
            manifest.live,
            manifest.historical_edits,
            manifest.historical_deletes,
            manifest.native_max_us
        ) == (
            1_000_000,
            956_187,
            943_687,
            37_500,
            12_500,
            1_732_207_162_789_926
        ),
        "the manifest must identify the cached Bluesky 1M workload"
    );
    fs::create_dir_all(&output)?;
    match stage.to_str() {
        Some("ingest") => ingest::run(&input, &work, &output, &manifest),
        Some("footprint") => footprint::run(&input, &work, &output, &manifest),
        Some("queries") => timing::run(&input, &work, &output, &manifest).await,
        _ => bail!("expected one of ingest, footprint or queries"),
    }
}
