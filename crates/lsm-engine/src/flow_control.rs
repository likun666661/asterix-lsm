use std::time::{Duration, Instant};

use crate::compaction::Version;
use crate::{EngineConfig, FlowControlPolicy};

pub(crate) fn hard_stop(config: &EngineConfig, l0: usize, immutable: usize) -> bool {
    l0 >= config.compaction.l0_stop_writes_trigger || immutable >= config.max_imm_memtables
}

#[derive(Default)]
pub(crate) struct Pacer {
    next: Option<Instant>,
    output_rate: Option<f64>,
    write_amp: Option<f64>,
}

impl Pacer {
    pub(crate) fn observe_output(&mut self, bytes: u64, elapsed: Duration, write_amp: Option<f64>) {
        let bytes_per_sec = bytes as f64 / elapsed.as_secs_f64().max(0.000_001);
        self.output_rate = Some(smooth(self.output_rate, bytes_per_sec));
        if let Some(amp) = write_amp {
            self.write_amp = Some(smooth(self.write_amp, amp));
        }
    }

    pub(crate) fn delay(
        &mut self,
        config: &EngineConfig,
        version: &Version,
        bytes: usize,
        now: Instant,
    ) -> Duration {
        let c = &config.compaction;
        let l0 = version.levels[0].len();
        let debt =
            version.higher_debt(c) as f64 / version.level_limit(version.first_level(), c) as f64;
        if config.flow_control == FlowControlPolicy::NoLimitHardStall
            || (l0 < c.l0_slowdown_trigger && debt < 1.0)
        {
            self.next = None;
            return Duration::ZERO;
        }

        if let Some(next) = self.next
            && next > now
        {
            return next - now;
        }

        let band = (c.l0_stop_writes_trigger - c.l0_slowdown_trigger) as f64;
        let headroom = ((c.l0_stop_writes_trigger - l0) as f64 / band).min(1.0);
        let budget = config
            .bg_io_bandwidth_mb_per_sec
            .map(|rate| rate * 1_000_000.0);
        let observed = self.output_rate.or(budget).unwrap_or(64_000_000.0);
        // The measured per-job rate can understate aggregate throughput when
        // jobs share the bucket. Blend it with the configured output ceiling.
        let output = budget.map_or(observed, |cap| observed.min(cap).midpoint(cap));
        let sustainable = output / self.write_amp.unwrap_or(2.0).clamp(1.0, 64.0);
        let factor = (0.25 + 0.95 * headroom) / (1.0 + 0.20 * debt.min(5.0));
        let rate = (sustainable * factor).max(1_000.0);
        self.next = Some(now + Duration::from_secs_f64(bytes as f64 / rate));
        Duration::ZERO
    }
}

fn smooth(previous: Option<f64>, sample: f64) -> f64 {
    previous.map_or(sample, |old| 0.75 * old + 0.25 * sample)
}
