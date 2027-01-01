//! Optional per-process diagnostic counters. These are not durable state.
use rock_engine::JoinCountEngine;
use serde_json::{Value, json};

/// Typed MS-147 pre-mutation recovery continuation routes (MS-153A.1 v8 §6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ms147Route {
    Stock,
    Drain,
    ReconcileSelected,
}

impl Ms147Route {
    pub(super) const RESTORE: usize = 27_864_636 + 2 * 198_861_728;
    pub(super) const SELECTED_Q: usize = 248_265_744;
    pub(super) const C4B_CAPTURE: usize = 21_436_140;
    pub(super) const C4B_LOOKUP_EQ: usize = 33_324_032;
    pub(super) const C4B_SNAPSHOT_META: usize = 45_010_808;
    pub(super) const C4B_COMPARISON: usize =
        Self::C4B_CAPTURE + Self::C4B_LOOKUP_EQ + Self::C4B_SNAPSHOT_META;

    pub(super) const fn required_remaining(self) -> usize {
        match self {
            Self::Stock => Self::RESTORE,
            Self::Drain => Self::RESTORE + Self::SELECTED_Q,
            Self::ReconcileSelected => Self::RESTORE + Self::SELECTED_Q + Self::C4B_COMPARISON,
        }
    }
}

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

#[derive(Default, serde::Serialize)]
struct Kernels {
    applies: usize,
    work: usize,
    state_rows: usize,
    state_bytes: usize,
    output_rows: usize,
}

impl Kernels {
    fn record(&mut self, kernel: &JoinCountEngine<'_>, filtered: bool) -> Result<(), &'static str> {
        let add = |a: usize, b| a.checked_add(b).ok_or("counter overflow");
        self.applies = add(self.applies, 1)?;
        self.work = add(self.work, kernel.last_work())?;
        self.output_rows = add(self.output_rows, kernel.output().len())?;
        // Each hydration step and the seed run sales first, then its filtered
        // peer. Keep only the latest pair's resident charge across steps.
        let (rows, bytes) = kernel.accounted_state().ok_or("kernel accounting")?;
        if filtered {
            self.state_rows = add(self.state_rows, rows)?;
            self.state_bytes = add(self.state_bytes, bytes)?;
        } else {
            self.state_rows = rows;
            self.state_bytes = bytes;
        }
        Ok(())
    }
}

#[derive(serde::Serialize)]
pub(super) struct MapCharge {
    pub state_rows: usize,
    pub output_rows: usize,
    pub bytes: usize,
    pub work: usize,
}

#[derive(Default, serde::Serialize)]
struct Replacement {
    hydration: Kernels,
    seed: Kernels,
    maps: Option<MapCharge>,
    #[serde(skip)]
    complete: bool,
}

pub(super) struct Counters {
    work_budget: usize,
    replacement: Option<Replacement>,
    replacement_work_remaining: Option<usize>,
    replacement_work_budget: Option<usize>,
    unfiltered: Access,
    filtered: Access,
    source_map_accesses: usize,
    result_map_accesses: [usize; 7],
    read_state_rows: usize,
    read_copied_rows: usize,
    recovery_source_rows: usize,
    recovery_result_rows: usize,
    head_serialized_bytes: usize,
    data_put_bytes: usize,
    data_commits: usize,
    control_serialized_bytes: usize,
    control_put_bytes: usize,
    control_commits: usize,
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            work_budget: super::LIMITS.work,
            replacement: None,
            replacement_work_remaining: None,
            replacement_work_budget: None,
            unfiltered: Access::default(),
            filtered: Access::default(),
            source_map_accesses: 0,
            result_map_accesses: [0; 7],
            read_state_rows: 0,
            read_copied_rows: 0,
            recovery_source_rows: 0,
            recovery_result_rows: 0,
            head_serialized_bytes: 0,
            data_put_bytes: 0,
            data_commits: 0,
            control_serialized_bytes: 0,
            control_put_bytes: 0,
            control_commits: 0,
        }
    }
}

const MS147_CONSTRUCTION: usize = super::MS147_RECOVERY_WORK - 210_773_846;

impl Counters {
    pub(super) fn with_work_budget(work_budget: usize) -> Self {
        Self {
            work_budget,
            ..Self::default()
        }
    }

    pub(super) fn set_work_budget(&mut self, work_budget: usize) {
        self.work_budget = work_budget;
    }

    pub fn begin_work(&mut self) {
        self.begin_work_with_limit(self.work_budget);
    }

    #[cfg(test)]
    pub(super) fn begin_profile_work(&mut self, limit: usize) {
        self.begin_work_with_limit(limit);
    }

    fn begin_work_with_limit(&mut self, limit: usize) {
        if self.replacement_work_remaining.is_none() {
            self.replacement_work_remaining = Some(limit);
            self.replacement_work_budget = Some(limit);
        }
    }

    // INV-07. Require the complete command and exactly the startup debits. Hold
    // the retry floor outside spendable work without reporting it as execution.
    pub(super) fn protect_ms147_recovery(&mut self) -> Result<(), &'static str> {
        // Activation (including cleanup), delivery turn and both engine initializations.
        const FIXED: usize = 336_268_646 + super::subscription::TURN_WORK + 364;
        if self.replacement_work_budget != Some(super::MS147_RECOVERY_WORK)
            || self.replacement_work_remaining != Some(super::MS147_RECOVERY_WORK - FIXED)
        {
            return Err("MS-147 recovery allocation");
        }
        self.replacement_work_budget = Some(MS147_CONSTRUCTION);
        self.replacement_work_remaining = Some(MS147_CONSTRUCTION - FIXED);
        Ok(())
    }

    // Canonical metered continuation from evidence/ms148/funding.md and MS-153A.1 v8.
    // The verifier and hydration still debit actual work against this same balance.
    pub(super) fn check_ms147_continuation(&self, drain: bool) -> Result<(), &'static str> {
        let route = if drain {
            Ms147Route::Drain
        } else {
            Ms147Route::Stock
        };
        self.check_ms147_route(route)
    }

    pub(super) fn check_ms147_route(&self, route: Ms147Route) -> Result<(), &'static str> {
        let required = route.required_remaining();
        if self.replacement_work_budget != Some(MS147_CONSTRUCTION)
            || self
                .replacement_work_remaining
                .is_none_or(|left| left < required)
        {
            return Err("MS-147 recovery continuation");
        }
        Ok(())
    }

    pub fn begin_hydration(&mut self) {
        if self.replacement_work_remaining.is_none() {
            self.begin_work();
        }
        self.replacement = Some(Replacement::default());
    }

    pub fn hydration_work(&mut self, work: usize) -> Result<(), &'static str> {
        if let Some(r) = &mut self.replacement {
            r.hydration.work = r
                .hydration
                .work
                .checked_add(work)
                .ok_or("counter overflow")?;
        }
        Ok(())
    }

    pub fn work_limit(&self) -> usize {
        self.replacement_work_remaining.unwrap_or(usize::MAX)
    }

    pub fn work_spent(&self) -> usize {
        self.replacement_work_remaining.map_or(0, |remaining| {
            let budget = self.replacement_work_budget.unwrap_or(super::LIMITS.work);
            budget - remaining
        })
    }

    pub fn charge_work(&mut self, work: usize) -> Result<(), &'static str> {
        if let Some(remaining) = &mut self.replacement_work_remaining {
            *remaining = remaining
                .checked_sub(work)
                .ok_or("replacement work limit")?;
        }
        Ok(())
    }

    pub fn charge_read_work(&mut self, work: usize) -> Result<(), &'static str> {
        self.charge_work(work)?;
        if let Some(r) = &mut self.replacement
            && r.maps.is_none()
        {
            r.hydration.work = r
                .hydration
                .work
                .checked_add(work)
                .ok_or("counter overflow")?;
        }
        Ok(())
    }

    pub fn seed_work(&mut self, work: usize) -> Result<(), &'static str> {
        self.charge_work(work)?;
        if let Some(r) = &mut self.replacement
            && !r.complete
        {
            r.seed.work = r.seed.work.checked_add(work).ok_or("counter overflow")?;
        }
        Ok(())
    }

    pub fn kernel(
        &mut self,
        kernel: &JoinCountEngine<'_>,
        filtered: bool,
    ) -> Result<(), &'static str> {
        match &mut self.replacement {
            Some(r) if r.maps.is_none() => r.hydration.record(kernel, filtered),
            Some(r) if !r.complete => r.seed.record(kernel, filtered),
            _ => Ok(()),
        }
    }

    pub fn reserve_maps(&mut self, charge: MapCharge) -> Result<(), &'static str> {
        if let Some(remaining) = &mut self.replacement_work_remaining {
            *remaining = remaining
                .checked_sub(charge.work)
                .ok_or("replacement work limit")?;
        }
        if let Some(r) = &mut self.replacement {
            r.maps = Some(charge);
        }
        Ok(())
    }

    pub fn finish_activation(&mut self) {
        self.replacement_work_remaining = None;
        self.replacement_work_budget = None;
        if let Some(r) = &mut self.replacement {
            if r.maps.is_some() {
                r.complete = true;
            } else {
                // An exact retry reused the selected operation without a new seed.
                self.replacement = None;
            }
        }
    }

    pub fn read(&mut self, state_rows: usize, copied_rows: usize) -> Result<(), &'static str> {
        self.read_state_rows = self
            .read_state_rows
            .checked_add(state_rows)
            .ok_or("counter overflow")?;
        self.read_copied_rows = self
            .read_copied_rows
            .checked_add(copied_rows)
            .ok_or("counter overflow")?;
        Ok(())
    }

    pub fn recovery(&mut self, source_rows: usize, result_rows: usize) -> Result<(), &'static str> {
        self.recovery_source_rows = self
            .recovery_source_rows
            .checked_add(source_rows)
            .ok_or("counter overflow")?;
        self.recovery_result_rows = self
            .recovery_result_rows
            .checked_add(result_rows)
            .ok_or("counter overflow")?;
        Ok(())
    }

    pub fn head_bytes(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.head_serialized_bytes = self
            .head_serialized_bytes
            .checked_add(bytes)
            .ok_or("counter overflow")?;
        Ok(())
    }

    pub fn data_commit(&mut self, put_bytes: usize) -> Result<(), &'static str> {
        self.data_put_bytes = self
            .data_put_bytes
            .checked_add(put_bytes)
            .ok_or("counter overflow")?;
        self.data_commits = self.data_commits.checked_add(1).ok_or("counter overflow")?;
        Ok(())
    }

    #[cfg(test)]
    pub fn control_commit(
        &mut self,
        head_bytes: usize,
        put_bytes: usize,
    ) -> Result<(), &'static str> {
        self.control_serialized_bytes = self
            .control_serialized_bytes
            .checked_add(head_bytes)
            .ok_or("counter overflow")?;
        self.control_put_bytes = self
            .control_put_bytes
            .checked_add(put_bytes)
            .ok_or("counter overflow")?;
        self.control_commits = self
            .control_commits
            .checked_add(1)
            .ok_or("counter overflow")?;
        Ok(())
    }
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
        let mut result = json!({
            "instrumented": cfg!(rockstream_w1_ladder),
            "unfiltered": if cfg!(rockstream_w1_ladder) { self.unfiltered.json() } else { Value::Null },
            "filtered": if cfg!(rockstream_w1_ladder) { self.filtered.json() } else { Value::Null },
            "source_map_accesses": self.source_map_accesses,
            "read_state_rows": self.read_state_rows,
            "read_copied_rows": self.read_copied_rows,
            "recovery_source_rows": self.recovery_source_rows,
            "recovery_result_rows": self.recovery_result_rows,
            "head_serialized_bytes": self.head_serialized_bytes,
            "data_put_bytes": self.data_put_bytes,
            "data_commits": self.data_commits,
            "control_serialized_bytes": self.control_serialized_bytes,
            "control_put_bytes": self.control_put_bytes,
            "control_commits": self.control_commits,
            "result_map_accesses": {
                "sales": self.result_map_accesses[0], "r2": self.result_map_accesses[1],
                "r3": self.result_map_accesses[2], "r4": self.result_map_accesses[3],
                "r5": self.result_map_accesses[4], "orders": self.result_map_accesses[5],
                "head_serialization_visits": self.result_map_accesses[6]
            }
        });
        if let Some(replacement) = &self.replacement
            && replacement.complete
        {
            result["replacement"] = json!(replacement);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ms147_recovery_requires_one_active_command_and_preserves_the_retry_floor() {
        let mut counts = Counters::with_work_budget(2_000_000_000);
        assert!(counts.protect_ms147_recovery().is_err());
        assert!(counts.check_ms147_continuation(false).is_err());
        for (budget, spent) in [
            (2_000_000_000, 339_269_009),
            (2_000_000_000, 339_269_011),
            (4_000_000_000, 339_269_010),
            (1_999_999_999, 339_269_010),
        ] {
            let mut counts = Counters::with_work_budget(budget);
            counts.begin_work();
            counts.charge_work(spent).unwrap();
            assert!(counts.protect_ms147_recovery().is_err());
            assert_eq!(counts.work_spent(), spent);
        }
        for (drain, needed) in [(false, 425_588_092), (true, 673_853_836)] {
            let mut counts = Counters::with_work_budget(2_000_000_000);
            counts.begin_work();
            counts.charge_work(339_269_010).unwrap();
            assert!(counts.check_ms147_continuation(drain).is_err());
            counts.protect_ms147_recovery().unwrap();
            assert_eq!(counts.work_spent(), 339_269_010);
            counts.begin_work();
            assert!(counts.protect_ms147_recovery().is_err());
            assert_eq!(counts.work_limit(), 1_449_957_144);
            counts.charge_work(1_449_957_144 - needed).unwrap();
            counts.check_ms147_continuation(drain).unwrap();
            counts.charge_work(1).unwrap();
            assert!(counts.check_ms147_continuation(drain).is_err());
            counts.charge_work(needed - 1).unwrap();
            assert_eq!(counts.work_spent(), 1_789_226_154);
            assert!(counts.charge_work(1).is_err());
        }
    }

    #[test]
    fn map_counts_are_checked_and_uninstrumented_counts_are_explicit() {
        let mut counts = Counters::default();
        counts.begin_hydration();
        counts.finish_activation();
        assert!(counts.replacement.is_none());
        counts.source(3).unwrap();
        counts.result(0, 5).unwrap();
        counts.read(7, 9).unwrap();
        counts.recovery(11, 13).unwrap();
        counts.head_bytes(17).unwrap();
        counts.data_commit(41).unwrap();
        counts.control_commit(19, 23).unwrap();
        assert_eq!(counts.json()["source_map_accesses"], 3);
        assert_eq!(counts.json()["result_map_accesses"]["sales"], 5);
        assert_eq!(counts.json()["read_state_rows"], 7);
        assert_eq!(counts.json()["read_copied_rows"], 9);
        assert_eq!(counts.json()["recovery_source_rows"], 11);
        assert_eq!(counts.json()["recovery_result_rows"], 13);
        assert_eq!(counts.json()["head_serialized_bytes"], 17);
        assert_eq!(counts.json()["data_put_bytes"], 41);
        assert_eq!(counts.json()["data_commits"], 1);
        assert_eq!(counts.json()["control_serialized_bytes"], 19);
        assert_eq!(counts.json()["control_put_bytes"], 23);
        assert_eq!(counts.json()["control_commits"], 1);
        assert!(counts.source(usize::MAX).is_err());
        assert!(counts.read(usize::MAX, 0).is_err());
        if !cfg!(rockstream_w1_ladder) {
            assert!(counts.json()["unfiltered"].is_null());
        }
    }
}
