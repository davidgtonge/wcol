//! Timing a step: the bucket of [`ReduceStats`] each part of it is charged to.

use crate::ReduceStats;

/// What a reducer counts and times, which decides nothing it does.
pub(crate) struct Meter {
    pub stats: ReduceStats,
    clock: Tick,
    step_at: Tick,
    bucket: Charge,
}

/// Which exclusive bucket a [`Meter`] is charging. Host time between `step` calls is not a
/// bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Charge {
    Apply,
    Inspect,
    Open,
    Decode,
    Upsert,
    Grow,
    Release,
    Output,
    Finalize,
    Other,
}

#[cfg(not(target_arch = "wasm32"))]
type Tick = std::time::Instant;
#[cfg(target_arch = "wasm32")]
type Tick = ();

fn tick() -> Tick {
    #[cfg(not(target_arch = "wasm32"))]
    return std::time::Instant::now();
    #[cfg(target_arch = "wasm32")]
    ()
}

impl Meter {
    pub(crate) fn new() -> Self {
        Self {
            stats: ReduceStats::default(),
            clock: tick(),
            step_at: tick(),
            bucket: Charge::Apply,
        }
    }

    pub(crate) fn begin_step(&mut self) {
        self.step_at = tick();
        self.clock = self.step_at;
        self.bucket = Charge::Apply;
    }

    pub(crate) fn charge(&mut self, next: Charge) {
        if self.bucket == next {
            return;
        }
        self.flush_charge();
        self.bucket = next;
    }

    fn flush_charge(&mut self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let now = std::time::Instant::now();
            let ns = u64::try_from(now.saturating_duration_since(self.clock).as_nanos())
                .unwrap_or(u64::MAX);
            *self.stats.bucket_mut(self.bucket) += ns;
            self.stats.clocks += 1;
            self.clock = now;
        }
        #[cfg(target_arch = "wasm32")]
        {}
    }

    pub(crate) fn end_step(&mut self) {
        self.flush_charge();
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.stats.step_ns += u64::try_from(
                self.clock
                    .saturating_duration_since(self.step_at)
                    .as_nanos(),
            )
            .unwrap_or(u64::MAX);
        }
    }
}

impl ReduceStats {
    // Only the timed charge writes a bucket, and Wasm has no clock.
    #[cfg(not(target_arch = "wasm32"))]
    fn bucket_mut(&mut self, charge: Charge) -> &mut u64 {
        match charge {
            Charge::Apply => &mut self.apply_ns,
            Charge::Inspect => &mut self.inspect_ns,
            Charge::Open => &mut self.open_ns,
            Charge::Decode => &mut self.decode_ns,
            Charge::Upsert => &mut self.upsert_ns,
            Charge::Grow => &mut self.grow_ns,
            Charge::Release => &mut self.release_ns,
            Charge::Output => &mut self.output_ns,
            Charge::Finalize => &mut self.finalize_ns,
            Charge::Other => &mut self.other_ns,
        }
    }
}
