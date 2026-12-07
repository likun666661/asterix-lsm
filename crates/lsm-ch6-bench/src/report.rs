use std::fmt::Write as _;
use std::io;
use std::process::Command;
use std::time::Duration;

use crate::{CYCLE_OPS, FLUSH_OPS, KIB, MIB, SCORE_OPS, WARM_OPS};

pub struct Host {
    machine: String,
    system: String,
    storage: String,
    baseline: String,
    started: String,
    rustc: String,
}

impl Host {
    pub fn capture() -> io::Result<Self> {
        let (machine, system, storage, activity) = if cfg!(target_os = "macos") {
            let machine = command(
                "sysctl",
                &[
                    "machdep.cpu.brand_string",
                    "hw.physicalcpu",
                    "hw.logicalcpu",
                    "hw.memsize",
                ],
            )?;
            let system = command("sw_vers", &[])?;
            let storage = command(
                "diskutil",
                &["info", std::env::temp_dir().to_str().unwrap_or("/")],
            )
            .or_else(|_| command("diskutil", &["info", "/System/Volumes/Data"]))?
            .lines()
            .filter(|line| {
                [
                    "File System Personality:",
                    "Protocol:",
                    "Disk Size:",
                    "Solid State:",
                ]
                .iter()
                .any(|key| line.contains(key))
            })
            .map(str::trim)
            .collect::<Vec<_>>()
            .join("\n");
            let activity = command("top", &["-l", "2", "-s", "1", "-n", "0"])?;
            (machine, system, storage, activity)
        } else {
            (
                command("lscpu", &[])?,
                command("uname", &["-a"])?,
                command("df", &["-T", std::env::temp_dir().to_str().unwrap_or("/")])?,
                command("top", &["-b", "-n", "2", "-d", "1"])?,
            )
        };
        let baseline = activity
            .lines()
            .filter(|line| {
                [
                    "CPU usage:",
                    "Load Avg:",
                    "Disk:",
                    "Disks:",
                    "PhysMem:",
                    "%Cpu",
                    "load average:",
                ]
                .iter()
                .any(|prefix| line.starts_with(prefix) || line.trim_start().starts_with(prefix))
            })
            .map(str::trim_end)
            .collect::<Vec<_>>()
            .join("\n");
        Ok(Self {
            machine: machine.trim().into(),
            system: system.trim().into(),
            storage,
            baseline,
            started: command("date", &["-u", "+%Y-%m-%dT%H:%M:%SZ"])?
                .trim()
                .into(),
            rustc: command("rustc", &["--version"])?.trim().into(),
        })
    }
}

fn command(program: &str, args: &[&str]) -> io::Result<String> {
    let output = Command::new(program).args(args).output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{program}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub struct Report {
    host: Host,
    pub flush_base: u64,
    pub mixed_base: u64,
    pub flush_table: String,
    pub curve_table: String,
    pub accuracy_table: String,
    pub mechanics_table: String,
    pub shift_table: String,
}

impl Report {
    pub fn new(host: Host) -> Self {
        Self {
            host,
            flush_base: 0,
            mixed_base: 0,
            flush_table: String::new(),
            curve_table: String::new(),
            accuracy_table: String::new(),
            mechanics_table: String::new(),
            shift_table: String::new(),
        }
    }

    pub fn render(&self, elapsed: Duration) -> Result<String, std::fmt::Error> {
        let mut md = String::new();
        write!(md, "# Stage 3 · Chapter 6 benchmark results

These experiments use the online controller, flush policies, and simulated cache described in [Chen Luo, Chapter 6](https://asterix.ics.uci.edu/thesis/chen_thesis.pdf#page=151).

## Reproduction and host baseline

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run --release -p lsm-ch6-bench
```

The measured suite started at **{}** and took **{:.1} s**, including fixture creation, case setup, and training. Cases ran serially. Each DB used its normal background flush and compaction workers. The two host samples were taken one second apart before fixture creation. The second CPU sample is the immediate pre-run idle baseline.

```text
{}
{}
{}
{}
{}
```

Workloads use deterministic operation streams and 1,024-byte values with 8-byte keys, on fresh copies of settled SSTables. Row blocks target 4,096 bytes. Each tree has three physical levels including L0. SSTable traffic counts engine file bytes read or written for data blocks, flushes and merges. It excludes WAL and metadata reads, counts SSTable output metadata as part of each written file, and can be served by the operating system page cache. WAL appends use buffered writes with normal sync on rotation and close. The shared-log flush threshold for MinLsn and Optimal is 24 MiB. MiB and KiB are binary throughout. CSV column names retain the specification's `mb` and `kb` spelling.

## Experiment 1 · Multi-LSM flush policies

Eight trees started with **{:.2} MiB** in live SSTables and ran {FLUSH_OPS} point updates per case. The timed interval includes the final drain. Memory shares are pooled byte occupancy sampled every 211 operations, with active and immutable memtables included. The uniform 50–50 case uses two equal groups of four trees. The skewed cases use two hot and six cold trees. Write amplification divides SSTable bytes written by submitted key and value bytes. Memory and log flush counts exclude the explicit final drain.

### 8 MiB write memory, 80–20 skew

| Policy | Ops/s | Write amplification | Memory flushes | Log flushes | Hot memory share |
| --- | ---: | ---: | ---: | ---: | ---: |
{}
The [full flush-policy sweep](stage3-ch6-flush-policies.csv) includes all 32 cases, including independent runs of the shared 8 MiB, 80–20 setting.

## Experiment 2 · Measured cost curves and tuner accuracy

Four trees started with **{:.2} MiB** in live SSTables. Each fixed split warmed on {WARM_OPS} operations and was scored on another {SCORE_OPS} with 50% writes. Both intervals end with a drain. Writes apply 80% of updates to keys 0–1,023 and 20% to keys 1,024–2,047. Reads target keys 2,048–4,351 80% of the time and the full keyspace otherwise. The workloads in Experiments 3 and 4 use the same key distributions. Weighted cost is 2 × write KiB/op + merge read KiB/op + query read KiB/op.

The tuner trained for 12 live windows of {CYCLE_OPS} operations from 1 MiB of write memory. Its final allocation was scored on the same fresh fixture, warmup and scoring trace as the grid. `opt` is the minimum over that budget's sampled grid. It is a discrete reference, so a tuned allocation between grid points can score lower.

### 16 MiB static grid

| Write MiB | Cache MiB | Write KiB/op | Merge read KiB/op | Query read KiB/op | Weighted KiB/op |
| ---: | ---: | ---: | ---: | ---: | ---: |
{}
### Tuned versus fixed splits

| Total MiB | Grid-optimal write MiB | Grid best KiB/op | Tuned write MiB | Tuned KiB/op | 1 MiB KiB/op | 50/50 KiB/op | Tuned vs grid |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
{}
[All grid points and comparison rows](stage3-ch6-cost-curve.csv).

## Experiment 3 · Write ratio and tuner mechanics

Each case ran 14 windows of {CYCLE_OPS} operations with equal read and write weights. The final allocation is the decision after window 14. The last-three cost averages use the allocations in force during windows 12–14.

| Total MiB | Writes | Final write MiB | First window KiB/op | Last three mean KiB/op |
| ---: | ---: | ---: | ---: | ---: |
{}
[Per-window costs, allocations and derivatives](stage3-ch6-tuner-mechanics.csv).

## Experiment 4 · Phase shift and shrinking-region caps

The 16 MiB budget started with 1 MiB of write memory. The mix changes from 50% to 5% writes after window 10 and runs through window 22. The write, merge and query read counters use 4,096-byte page equivalents in the derivatives. The step cap applies to the memory region that shrinks. The CSV records the budgets used during each window, throughput includes eligible compaction catch-up, and the table records the decisions made after those windows. The halfway threshold gives back half of the allocation above the 1 MiB starting point. Reversals count changes in the direction of nonzero tuning steps after the shift.

| Cap | At shift write MiB | Lowest after shift MiB | Final write MiB | Windows to halfway | Reversals | Last three weighted KiB/op |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
{}
[Per-window response and throughput](stage3-ch6-tuner-responsiveness.csv).
",
            self.host.started,
            elapsed.as_secs_f64(),
            self.host.machine,
            self.host.system,
            self.host.storage,
            self.host.baseline,
            self.host.rustc,
            self.flush_base as f64 / (MIB as f64),
            self.flush_table,
            self.mixed_base as f64 / (KIB * KIB),
            self.curve_table,
            self.accuracy_table,
            self.mechanics_table,
            self.shift_table,
        )?;
        Ok(md)
    }
}
