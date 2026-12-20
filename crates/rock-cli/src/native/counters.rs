//! Optional per-process diagnostic counters. These are not durable state.
use serde_json::{Value, json};

#[derive(Default)]
struct Access {
    probes: usize,
    visits: usize,
    matches: usize,
    copied_bytes: usize,
}

impl Access {
    #[cfg(rockstream_w1_ladder)]
    fn add(&mut self, sample: rock_engine::w1_observe::Counts) -> Result<(), &'static str> {
        self.probes = self
            .probes
            .checked_add(sample.probes)
            .ok_or("counter overflow")?;
        self.visits = self
            .visits
            .checked_add(sample.visits)
            .ok_or("counter overflow")?;
        self.matches = self
            .matches
            .checked_add(sample.matches)
            .ok_or("counter overflow")?;
        self.copied_bytes = self
            .copied_bytes
            .checked_add(sample.copied_bytes)
            .ok_or("counter overflow")?;
        Ok(())
    }

    fn json(&self) -> Value {
        json!({"probes": self.probes, "visits": self.visits,
               "matches": self.matches, "copied_bytes": self.copied_bytes})
    }
}

#[derive(Default)]
pub(super) struct Counters {
    unfiltered: Access,
    filtered: Access,
    source_map_accesses: usize,
    result_map_accesses: [usize; 7],
}

impl Counters {
    // Call start and finish on the same thread around a single synchronous engine apply.
    pub fn start() {
        #[cfg(rockstream_w1_ladder)]
        rock_engine::w1_observe::reset();
    }

    pub fn finish(&mut self, filtered: bool) -> Result<(), &'static str> {
        #[cfg(rockstream_w1_ladder)]
        {
            let target = if filtered {
                &mut self.filtered
            } else {
                &mut self.unfiltered
            };
            target.add(rock_engine::w1_observe::snapshot())?;
        }
        #[cfg(not(rockstream_w1_ladder))]
        let _ = filtered;
        Ok(())
    }

    pub fn source(&mut self, amount: usize) -> Result<(), &'static str> {
        self.source_map_accesses = self
            .source_map_accesses
            .checked_add(amount)
            .ok_or("counter overflow")?;
        Ok(())
    }

    pub fn result(&mut self, group: usize, amount: usize) -> Result<(), &'static str> {
        let count = self
            .result_map_accesses
            .get_mut(group)
            .ok_or("counter group")?;
        *count = count.checked_add(amount).ok_or("counter overflow")?;
        Ok(())
    }

    pub fn json(&self) -> Value {
        json!({
            "instrumented": cfg!(rockstream_w1_ladder),
            "unfiltered": if cfg!(rockstream_w1_ladder) { self.unfiltered.json() } else { Value::Null },
            "filtered": if cfg!(rockstream_w1_ladder) { self.filtered.json() } else { Value::Null },
            "source_map_accesses": self.source_map_accesses,
            "result_map_accesses": {
                "sales": self.result_map_accesses[0], "r2": self.result_map_accesses[1],
                "r3": self.result_map_accesses[2], "r4": self.result_map_accesses[3],
                "r5": self.result_map_accesses[4], "orders": self.result_map_accesses[5],
                "head_serialization_visits": self.result_map_accesses[6]
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_counts_are_checked_and_uninstrumented_counts_are_explicit() {
        let mut counts = Counters::default();
        counts.source(3).unwrap();
        counts.result(0, 5).unwrap();
        assert_eq!(counts.json()["source_map_accesses"], 3);
        assert_eq!(counts.json()["result_map_accesses"]["sales"], 5);
        assert!(counts.source(usize::MAX).is_err());
        if !cfg!(rockstream_w1_ladder) {
            assert!(counts.json()["unfiltered"].is_null());
        }
    }
}
