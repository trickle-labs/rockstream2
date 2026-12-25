//! MS-110 only. The catalog retains the bootstrap binding. The head records
//! every selected handoff and the source of each frozen outcome.
use super::*;
use crate::native::{
    cdc::binding,
    counters::{Counters, MapCharge},
};

// Reserve space in the smaller head for future receipts, including escaped
// region names. Exhaustion refuses the next replacement before selection.
const MAX_HISTORY: usize = MAX_HEAD / 2;
// Every valid gap serializes to more than 64 bytes because operation IDs are fixed-width.
const MAX_GAPS: usize = MAX_HISTORY / 64;

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Gap {
    request: Request,
    sequence: u64,
    mapping: u8,
    reason: String,
    seed: SourceEnd,
}

// Indices into the ordered incarnations. A first failure during replacement
// has its last good result on the predecessor and its failure on the new seed.
#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Frozen {
    good: usize,
    failed: usize,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    source: String,
    mapping: u8,
    #[serde(deserialize_with = "super::bounded_sequence::<_, _, MAX_GAPS>")]
    gaps: Vec<Gap>,
    orders: Option<Frozen>,
    r3: Option<Frozen>,
}

impl Request {
    fn valid_operation(&self) -> bool {
        // Fencing consumes the epoch even if this attempt never selects.
        self.operation.len() == 48
            && self.operation.starts_with(&format!("{:016x}", self.epoch))
            && self
                .operation
                .bytes()
                .all(|v| matches!(v, b'0'..=b'9' | b'a'..=b'f'))
    }
}

impl Binding {
    pub(super) fn initial(source: &str) -> Outcome<Self> {
        let (mapping, _, slot, _) = binding(source)?;
        if slot != "wfslot" {
            return Err("invalid initial binding".into());
        }
        Ok(Self {
            source: source.into(),
            mapping,
            gaps: vec![],
            orders: None,
            r3: None,
        })
    }

    pub(super) fn direct(
        source: &str,
        installation: &str,
        format: crate::native::NativeFormat,
    ) -> Outcome<Self> {
        if source != crate::native::direct::source_identity(installation, format)
            || !(3..=56).contains(&installation.len())
            || installation.starts_with('-')
            || installation.ends_with('-')
            || !installation
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
        {
            return Err("invalid direct binding".into());
        }
        Ok(Self {
            source: source.into(),
            mapping: 1,
            gaps: vec![],
            orders: None,
            r3: None,
        })
    }

    fn source_at(&self, index: usize) -> &str {
        self.gaps
            .get(index)
            .map_or(&self.source, |g| &g.request.parent)
    }

    fn validate(
        &self,
        anchor: &str,
        installation: &str,
        owner: u64,
        format: crate::native::NativeFormat,
    ) -> Outcome<()> {
        if anchor.starts_with("direct-ms140:")
            || anchor.starts_with("direct-ms146:")
            || anchor.starts_with("direct-ms147:")
        {
            let expected = crate::native::direct::source_identity(installation, format);
            if self.source != anchor
                || anchor != expected
                || self.mapping != 1
                || !self.gaps.is_empty()
                || self.orders.is_some()
                || self.r3.is_some()
                || owner == 0
            {
                return Err("invalid direct binding".into());
            }
            return Ok(());
        }
        let (mut mapping, origin, slot, _) = binding(anchor)?;
        if self.source_at(0) != anchor
            || slot != "wfslot"
            || to_vec(&self.gaps)?.len() > MAX_HISTORY
        {
            return Err("invalid binding history".into());
        }
        let mut operations = BTreeSet::new();
        let mut epoch = 0;
        for (i, gap) in self.gaps.iter().enumerate() {
            let req = &gap.request;
            let (_, _, _, start) = binding(&req.parent)?;
            let (version, domain, slot, seed) = binding(self.source_at(i + 1))?;
            if req.installation != installation
                || req.epoch <= epoch
                || !req.valid_operation()
                || req.cut.0 < start
                || gap.sequence == 0
                || (gap.sequence == 1) != (req.cut.0 == start)
                || !matches!(
                    gap.reason.as_str(),
                    "missing" | "idle_timeout" | "wal_removed"
                )
                || domain != origin
                || slot.strip_prefix("wfslot_") != Some(&req.operation)
                || !operations.insert(&req.operation)
                || gap.seed.0 != seed
                || (gap.sequence == 1 && gap.mapping != mapping)
                || gap.mapping < mapping
                || version < gap.mapping
            {
                return Err("invalid gap".into());
            }
            mapping = version;
            epoch = req.epoch;
        }
        if self.mapping < mapping || self.mapping > 2 || owner <= epoch {
            return Err("invalid mapping or owner".into());
        }
        for f in [self.orders, self.r3].into_iter().flatten() {
            if f.good >= self.gaps.len()
                || f.failed > self.gaps.len()
                || !(f.failed == f.good || f.failed == f.good + 1)
            {
                return Err("invalid frozen binding".into());
            }
        }
        Ok(())
    }

    fn frozen(&self, r3: bool) -> Option<Frozen> {
        if r3 { self.r3 } else { self.orders }
    }
}

impl State {
    // At most two complete sets of seven maps coexist during replacement.
    // Each map admits MAX_ROWS. Durable indexed writes additionally have
    // at most three maps of deletes and three maps of puts plus one head.
    pub(super) fn check_maps(&self) -> Outcome<()> {
        let counts = self.counts();
        if counts[0] > self.source_limit()
            || counts[1..].iter().any(|&n| n > MAX_ROWS)
            || self.overlap.as_ref().is_some_and(|o| {
                [o.r2.len(), o.r3.len(), o.r4.len(), o.r5.len()]
                    .into_iter()
                    .any(|n| n > MAX_ROWS)
            })
        {
            return Err("replacement map capacity".into());
        }
        Ok(())
    }

    pub(in crate::native) fn binding_source(&self) -> Option<&str> {
        self.binding.as_ref().map(|b| b.source.as_str())
    }

    pub(in crate::native) fn mapping_version(&self) -> u8 {
        self.binding.as_ref().map_or(1, |b| b.mapping)
    }

    pub(in crate::native) fn replacement_seed(&self) -> bool {
        self.sequence.0 == 1 && self.binding.as_ref().is_some_and(|b| !b.gaps.is_empty())
    }

    pub(super) fn preserves_groups(&self, prior: &Self, multiple_inputs: bool) -> bool {
        let preserved = |before, after, good, same_result| match (before, after) {
            (None, None) => true,
            (Some(a), Some(b)) => a == b && same_result,
            // Across multiple inputs the first failure can be anywhere strictly after the old cut.
            (None, Some(b)) if multiple_inputs => {
                prior.cut <= good
                    && good < b
                    && b <= self.cut
                    && (good != prior.cut || same_result && b < self.cut)
            }
            (None, Some(b)) => b == self.cut && same_result,
            _ => false,
        };
        if !preserved(
            prior.failed,
            self.failed,
            self.orders_cut,
            prior.orders_cut == self.orders_cut
                && (!self.online() || prior.wal_sizes[2] == self.wal_sizes[2]),
        ) {
            return false;
        }
        match (&prior.overlap, &self.overlap) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.mode == b.mode
                    && preserved(
                        a.r3_failed,
                        b.r3_failed,
                        b.r3_cut,
                        a.r3_cut == b.r3_cut && a.r3 == b.r3,
                    )
            }
            _ => false,
        }
    }

    // Compare the durable heads directly. A later manifest-only activation
    // can raise the manifest epoch without changing the selected owner.
    pub(in crate::native) fn matches_parent(
        &self,
        prior: &Self,
        installation: &str,
        owner: u64,
    ) -> bool {
        let (Some(old), Some(new)) = (&prior.binding, &self.binding) else {
            return false;
        };
        if !self.matches_extension(prior)
            || self.receipt.0 != self.cut
            || (self.receipt.1 == 0) != self.replacement_seed()
            || Self::validate_notes(
                &self.receipt.2,
                !self.replacement_seed() && new.mapping == 2,
            )
            .is_err()
        {
            return false;
        }
        if !self.preserves_groups(prior, false) {
            return false;
        }
        if !self.replacement_seed() {
            return prior.sequence.0.checked_add(1) == Some(self.sequence.0)
                && self.cut > prior.cut
                && new.source == old.source
                && (old.mapping..=2).contains(&new.mapping)
                && new.gaps == old.gaps
                && new.orders == old.orders
                && new.r3 == old.r3;
        }
        let Some((gap, prefix)) = new.gaps.split_last() else {
            return false;
        };
        let inherited = |frozen: Option<Frozen>, was_failed: bool, failed: bool| {
            frozen.or_else(|| {
                failed.then_some(Frozen {
                    good: old.gaps.len(),
                    failed: if was_failed {
                        old.gaps.len()
                    } else {
                        new.gaps.len()
                    },
                })
            })
        };
        gap.request.epoch.checked_add(1) == Some(owner)
            && gap.request.parent == old.source
            && gap.request.cut == prior.cut
            && gap.sequence == prior.sequence.0
            && gap.mapping == old.mapping
            && gap.seed == self.cut
            && prefix == old.gaps
            && new.orders == inherited(old.orders, prior.failed.is_some(), self.failed.is_some())
            && new.r3 == inherited(old.r3, prior.r3_failed(), self.r3_failed())
            && self.format().is_ok_and(|format| {
                new.validate(old.source_at(0), installation, owner, format)
                    .is_ok()
            })
    }

    pub(in crate::native) fn selected(&self, request: &Request) -> Outcome<bool> {
        let b = self.binding.as_ref().ok_or("missing binding")?;
        if let Some(gap) = b.gaps.last()
            && gap.request == *request
        {
            return Ok(true);
        }
        if b.gaps
            .iter()
            .any(|g| g.request.operation == request.operation)
        {
            return Err("operation already used".into());
        }
        Ok(false)
    }

    pub(in crate::native) fn validate_request(
        &self,
        request: &Request,
        bucket: &str,
        expected_epoch: u64,
    ) -> Outcome<()> {
        if self.selected(request)?
            || self.sequence.0 == 0
            || request.cut != self.cut
            || request.parent != self.source
            || request.installation != bucket
            || !(3..=63).contains(&bucket.len())
            || bucket.starts_with('-')
            || bucket.ends_with('-')
            || !bucket
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
            || request.epoch == 0
            || request.epoch != expected_epoch
            || !request.valid_operation()
        {
            return Err("invalid replacement request".into());
        }
        Ok(())
    }

    pub(in crate::native) fn apply_bound(
        &mut self,
        engine: &mut Engine<'_>,
        tx: &Tx,
        source: &str,
        mapping: u8,
    ) -> Outcome<WriteBatch> {
        // Check identity before consulting even an equal-end receipt.
        let b = self.binding.as_mut().ok_or("missing binding")?;
        if self.lifecycle.is_some() && self.delivery.is_none() && mapping != 1
            || b.source != source
            || mapping < b.mapping
            || (tx.lsn == self.cut && mapping != b.mapping)
            || mapping > 2
            || tx.xid == 0
            || (self.sequence.0 == 1 && tx.lsn == self.cut)
            || tx.bytes > 16 * 1024
            || tx.changes.len() > MAX_TX_CHANGES
        {
            return Err("invalid stream binding or transaction".into());
        }
        if tx.lsn > self.cut {
            b.mapping = mapping;
        }
        self.apply_inner(engine, tx, None)
    }

    // The caller retires the predecessor's kernels and admits at most two
    // 512-state / 256-output kernels. Reserve the remaining 1024 state and
    // 512 output rows before allocating the replacement. Each order can
    // match one customer, and a frozen projection may keep its old support.
    fn replacement_budget(&self, seed: &Tx) -> Outcome<MapCharge> {
        let orders = seed
            .changes
            .iter()
            .filter(|change| matches!(change.new, Some(Row::O(..))))
            .count();
        let customers = seed.changes.len().checked_sub(orders).ok_or("seed shape")?;
        let groups = orders.min(customers);
        let projected = |old: usize, new: usize, failed: bool| match (failed, new) {
            (true, _) => old,
            (false, 0) => 0,
            _ => old.max(new),
        };
        let paired = projected(self.paired.len(), orders, self.failed.is_some());
        let mut overlap = [0; 8];
        if let Some(o) = &self.overlap {
            overlap[..4].copy_from_slice(&[o.r2.len(), o.r3.len(), o.r4.len(), o.r5.len()]);
            if o.mode >= 2 {
                overlap[4] = groups;
            }
            if o.mode == 5 {
                let r3 = projected(o.r3.len(), groups, o.r3_failed.is_some());
                overlap[5..].copy_from_slice(&[r3, groups, groups]);
            }
        }
        let outputs = [self.sales.len(), self.paired.len(), groups, paired]
            .into_iter()
            .chain(overlap)
            .try_fold(0usize, usize::checked_add)
            .ok_or("output count")?;
        let rows = self
            .images
            .len()
            .checked_add(seed.changes.len())
            .and_then(|n| n.checked_add(outputs))
            .ok_or("state count")?;
        // Logical bytes, excluding allocator overhead. Reserve a record per
        // row for map, staging, encoded mutation and batch, plus both heads
        // and a serialization and batch copy of the new head. Head space
        // includes the frozen overlap maps, receipt and bounded gap history.
        let bytes = rows
            .checked_mul(4 * MAX_RECORD)
            .and_then(|n| n.checked_add(4 * MAX_OVERLAP_HEAD))
            .ok_or("replacement map bytes")?;
        // Charge a unit per reserved byte. For map work, bound even a full
        // scan per operation: image insert, touched key, projection lookup
        // and insert, prior scan and membership, frozen copy and head scan.
        let work = rows
            .checked_mul(8 * (MAX_ROWS + 1))
            .and_then(|n| n.checked_add(bytes))
            .ok_or("replacement map work")?;
        // Reserve both kernels even when the chosen mode needs only one.
        use crate::native::{LIMITS, MS110_LIMITS};
        if outputs > LIMITS.output_rows - 2 * MS110_LIMITS.output_rows
            || rows > LIMITS.state_rows - 2 * MS110_LIMITS.state_rows
            || bytes > LIMITS.bytes - 2 * MS110_LIMITS.bytes
            || work > LIMITS.work - 2 * MS110_LIMITS.work
        {
            return Err("replacement map budget".into());
        }
        Ok(MapCharge {
            state_rows: rows,
            output_rows: outputs,
            bytes,
            work,
        })
    }

    pub(in crate::native) fn replacement(
        &self,
        engine: &mut Engine<'_>,
        request: Request,
        reason: &str,
        id: String,
        seed: &Tx,
    ) -> Outcome<(Self, WriteBatch)> {
        self.check_maps()?;
        let mode = self.overlap.as_ref().map(|o| o.mode);
        let (mapping, _, _, base) = binding(&id)?;
        if seed.xid != 0
            || seed.lsn.0 != base
            || seed.changes.len() > MAX_TX_CHANGES
            || seed.bytes > 16 * 1024
            || engine.sales.epoch().0 != 0
            || engine.filtered.is_some() != (mode == Some(5))
            || engine.filtered.as_ref().is_some_and(|e| e.epoch().0 != 0)
            || !matches!(reason, "missing" | "idle_timeout" | "wal_removed")
        {
            return Err("invalid replacement seed or engine".into());
        }
        engine.counters.seed_work(engine.init_work()?)?;
        engine
            .counters
            .reserve_maps(self.replacement_budget(seed)?)?;
        self.validate_request(&request, &request.installation, request.epoch)?;
        let current = self.binding.as_ref().ok_or("missing binding")?;
        let gap = Gap {
            request,
            sequence: self.sequence.0,
            mapping: current.mapping,
            reason: reason.into(),
            seed: seed.lsn,
        };
        if to_vec(&current.gaps)?
            .len()
            .checked_add(to_vec(&gap)?.len())
            .and_then(|n| n.checked_add(1))
            .is_none_or(|n| n > MAX_HISTORY)
        {
            return Err("replacement history full".into());
        }
        let mut next = current.clone();
        next.source = id.clone();
        next.mapping = mapping;
        let owner = gap.request.epoch.checked_add(1).ok_or("owner exhausted")?;
        next.gaps.push(gap);
        next.validate(
            current.source_at(0),
            &next.gaps.last().ok_or("missing gap")?.request.installation,
            owner,
            self.format()?,
        )?;

        // The caller retires the parent's kernels before allocating this pair.
        let mut candidate = Self {
            source: id,
            binding: Some(next),
            failed: self.failed,
            overlap: self.overlap.as_ref().map(|o| Overlap {
                mode: o.mode,
                r3_failed: o.r3_failed,
                ..Default::default()
            }),
            ..Default::default()
        };
        let batch = candidate.apply_inner(engine, seed, Some(self))?;
        Ok((candidate, batch))
    }

    pub(super) fn finish_replacement(
        &mut self,
        prior: &Self,
        batch: &mut WriteBatch,
        counters: &mut Counters,
        batch_rows: &mut usize,
    ) -> Outcome<()> {
        let b = self.binding.as_mut().ok_or("missing binding")?;
        let good = b.gaps.len().checked_sub(1).ok_or("missing gap")?;
        let origin = |inherited: bool| Frozen {
            good,
            failed: if inherited { good } else { good + 1 },
        };
        if self.failed.is_some() {
            b.orders
                .get_or_insert_with(|| origin(prior.failed.is_some()));
            self.orders_cut = prior.orders_cut;
            self.paired.clone_from(&prior.paired);
        }
        if let (Some(old), Some(new)) = (&prior.overlap, &mut self.overlap)
            && new.r3_failed.is_some()
        {
            b.r3.get_or_insert_with(|| origin(old.r3_failed.is_some()));
            new.r3_cut = old.r3_cut;
            new.r3.clone_from(&old.r3);
        }
        // Fresh engine deltas contain only inserts. Retire every obsolete
        // durable key, including keys outside the new transaction's support.
        counters.source(prior.images.len())?;
        for k in prior.images.keys() {
            if !self.images.contains_key(k) {
                super::count_batch_row(batch_rows)?;
                batch.delete(k);
            }
        }
        counters.result(0, prior.sales.len())?;
        for region in prior.sales.keys() {
            if !self.sales.contains_key(region) {
                super::count_batch_row(batch_rows)?;
                batch.delete(format!("S{region}"));
            }
        }
        counters.result(5, prior.paired.len())?;
        for id in prior.paired.keys() {
            if !self.paired.contains_key(id) {
                super::count_batch_row(batch_rows)?;
                batch.delete(key(b'P', *id));
            }
        }
        Ok(())
    }

    pub(super) fn online_seed(&self) -> Outcome<SourceEnd> {
        let b = self.binding.as_ref().ok_or("missing online binding")?;
        if self.direct.is_some() {
            if b.mapping != 1 || !b.gaps.is_empty() || b.orders.is_some() || b.r3.is_some() {
                return Err("invalid direct online binding".into());
            }
            return Ok(SourceEnd(1));
        }
        let (1, _, "wfslot", end) = binding(&b.source)? else {
            return Err("invalid online binding".into());
        };
        if !(b.mapping == 1 || (self.delivering() && b.mapping == 2))
            || !b.gaps.is_empty()
            || b.orders.is_some()
            || b.r3.is_some()
        {
            return Err("invalid online binding".into());
        }
        Ok(SourceEnd(end))
    }

    pub(super) fn restore_binding(&mut self, owner: Option<&[u8]>) -> Outcome<()> {
        let Some(b) = &self.binding else {
            return if self.source.starts_with("ms110:") {
                Err("missing binding".into())
            } else {
                Ok(())
            };
        };
        let (installation, writer, _, _) =
            super::super::recovery_tail::decode_owner(owner.ok_or("missing owner")?)?;
        let bucket = installation
            .strip_prefix(if self.ms147 {
                "ms147-v1/"
            } else if self.ms146 {
                "ms146-v1/"
            } else if self.delivering() {
                "ms140-v2/"
            } else if self.application_query().is_some() {
                "ms130-v1/"
            } else if self.online() {
                "ms120-v1/"
            } else {
                "ms110-v3/"
            })
            .ok_or("invalid owner")?;
        let direct = self.direct.is_some();
        let bucket = if direct {
            bucket
                .strip_prefix("direct-")
                .ok_or("invalid direct owner")?
        } else {
            bucket
        };
        let source_mapping = if direct { 1 } else { binding(&b.source)?.0 };
        if bucket.is_empty()
            || bucket.contains('/')
            || self.sequence.0 == 1 && b.mapping != source_mapping
            || b.orders.is_some() && self.failed.is_none()
            || b.r3.is_some() && !self.r3_failed()
        {
            return Err("inconsistent binding".into());
        }
        self.check_maps()?;
        b.validate(&self.source, bucket, writer, self.format()?)?;
        self.source.clone_from(&b.source);
        if direct {
            self.validate_direct(bucket)?;
        }
        Ok(())
    }

    pub(super) fn valid_failure(&self, r3: bool, cut: SourceEnd, failed: SourceEnd) -> bool {
        if self.direct.is_some() {
            return cut.0.checked_add(1) == Some(failed.0) && failed <= self.cut;
        }
        let Some(b) = &self.binding else {
            return failed <= self.cut
                && if cut.0 == 0 {
                    self.source
                        .rsplit_once(':')
                        .and_then(|(_, s)| s.parse::<u64>().ok())
                        == Some(failed.0)
                } else {
                    cut < failed
                };
        };
        let current = b.gaps.len();
        let f = b.frozen(r3).unwrap_or(Frozen {
            good: current,
            failed: current,
        });
        let through = |i| b.gaps.get(i).map_or(self.cut, |g: &Gap| g.request.cut);
        let Ok((_, _, _, start)) = binding(b.source_at(f.failed)) else {
            return false;
        };
        if f.good != f.failed {
            cut == through(f.good) && failed.0 == start
        } else if cut.0 == 0 {
            f.good == 0 && failed.0 == start
        } else {
            start <= cut.0 && cut < failed && failed <= through(f.failed)
        }
    }

    fn origin(&self, r3: bool) -> (&str, &str) {
        if let Some(b) = &self.binding
            && let Some(f) = b.frozen(r3)
        {
            (b.source_at(f.good), b.source_at(f.failed))
        } else {
            (&self.source, &self.source)
        }
    }

    pub(in crate::native) fn read(&self, cmd: &str) -> serde_json::Value {
        if self.online() && cmd == "view" {
            return self.view();
        }
        let mut result = self.result(cmd);
        if self.binding.is_some()
            && (result.get("rows").is_some() || result.get("failed").is_some())
        {
            let (source, failure) = match cmd {
                "orders" | "orders stale" => self.origin(false),
                "r3" | "r3 stale" => self.origin(true),
                _ => (self.source.as_str(), self.source.as_str()),
            };
            result["source"] = json!(source);
            if failure != source {
                result["failed_source"] = json!(failure);
            }
        }
        result
    }

    pub(in crate::native) fn lineage(&self) -> serde_json::Value {
        let r3 = self.overlap.as_ref().is_some_and(|o| o.mode == 5);
        json!({
            "source":self.source, "mapping":self.mapping_version(), "sequence":self.sequence.0,
            "cut":self.cut, "floor":self.receipt.0, "receipt":self.receipt,
            "images":self.images.values().collect::<Vec<_>>(),
            "gap":self.binding.as_ref().and_then(|b| b.gaps.last()),
            "gaps":self.binding.as_ref().map(|b| &b.gaps),
            "orders_source":self.origin(false).0,
            "r3_source":r3.then(|| self.origin(true).0),
        })
    }
}
