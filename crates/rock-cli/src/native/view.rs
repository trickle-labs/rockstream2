//! Bounded physical state for the online regional count and fixed application SQL.
//!
//! MS-130 uses the same image staging and one sorted result vector in place
//! of the count map. See the compound reservation in state/lifecycle.rs.
//! A view owns complete customer and order images, including orders without a
//! matching customer. `Indexed` adds a customer-keyed order access path;
//! `Scan` finds the orders of changed customers by a bounded source scan.
//! Both plans use the same checked endpoint arithmetic.
//!
//! Application SQL touches at most 64 old/new customer keys. Scan visits at
//! most 2 × 64 × 32 images for key-local queries; NOT IN is capped at 256
//! image visits including global status and customer refresh. Indexed updates
//! use the customer-to-order index and visit at most 64 order IDs; NOT IN adds
//! bounded index probes and at most 64 image visits when global state changes.
//! Scalar indexes by amount instead and probes both ends, skipping only zero.
//! Regional aggregates update checked per-region totals from changed customers.
//!
//! Resource envelope per application-view call:
//! - at most 32 current source rows and 32 ordered changes;
//! - at most 64 source rows in the private candidate while changes are staged;
//! - customer regions are at most 32 UTF-8 bytes, and borrowed change notes are
//!   limited to 16 KiB total;
//! - apply stages only touched source-row keys (`staged_images`) and exact
//!   inverse snapshots (`undo_images`) plus changed order-index edges
//!   (`index_ops`), without cloning `self.images`, `self.order_index`, or
//!   `self.counts`. For application views, `app` is still cloned once into
//!   `next_app` (bounded by `MAX_CURRENT_ROWS` entries). Any error inside
//!   `apply_staged` or inside the post-apply window rolls back `undo_images`
//!   and the exact applied prefix of `index_ops` so `self` is restored
//!   unchanged. Regional `counts` updates are staged in `count_updates` and
//!   committed only after overflow/underflow/group-limit checks succeed.
//! - `Access.copied_images` records untouched whole-view image copies (0 under
//!   affected-key staging; field name retained for MS-130/MS-145 script
//!   compatibility). `Access.staged_row_clones` counts every `Row` clone made
//!   during `apply` across `staged_images`, `undo_images`, `apply_staged`, and
//!   `rollback_staged` (`app.clone()` is separate and bounded by
//!   `MAX_CURRENT_ROWS`).
//! - Key-local `Scan` visits at most 2 × 64 × 32 image entries; `Indexed`
//!   visits at most 64 matching order IDs and performs at most 256 customer
//!   and index lookups. NOT IN scans at most 256 image entries in the scan
//!   plan; the indexed plan scans at most 64 customer entries when global
//!   empty/NULL status changes. A conservative apply ceiling is 2,048 ordered
//!   map/set operations; each structure has at most 64 entries and region keys
//!   compare at most 32 bytes, so key comparison work is at most 4 MiB per
//!   call. Verification checks at most 32×32 = 1,024 customer/order pairs and
//!   reconstructs at most 32 index entries and 32 regional totals.
//!
//! Variable payload retained by one image map is at most 32×40 = 1,280 bytes
//! (8-byte customer ID plus a 32-byte region, or three 8-byte order fields).
//! During apply, `staged_images` and `undo_images` retain at most 64 touched
//! row entries each alongside `self.images` (<= 32 entries). `index_ops` holds
//! at most 64 edge operations, affected-ID sets at most 96 IDs (768 bytes),
//! and 64 regional delta keys at most 64×32 = 2,048 string bytes plus 512 bytes
//! of i64 values. Regional `counts` holds at most 32 entries and staged
//! `count_updates` at most 64 entries (2,048 string bytes + 512 bytes of i64
//! values); application `app`/`next_app` together hold at most 64 entries. The
//! input note payload is borrowed and capped at 16 KiB; the input changes also
//! carry at most 64 row images (2,560 payload bytes). Verification borrows at
//! most 32 source rows and reconstructs at most 32 index entries, 32 customer
//! refs, 32 order refs and 32 grouped rows. These are payload bounds; the owner
//! must include bounded B-tree node and allocator overhead in the aggregate
//! reservation. No call performs work proportional to more than the fixed
//! 32-row fixture and its 32-change turn.

mod application;
use super::{Change, Outcome, Row};
pub(super) use application::Application;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MAX_CURRENT_ROWS: usize = 32;
const MAX_CHANGES: usize = 32;
const MAX_NOTE_BYTES: usize = 16 * 1024;

type Images = BTreeMap<[u8; 9], Row>;
type OrderIndex = BTreeMap<i64, BTreeSet<i64>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Plan {
    Scan,
    Indexed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct View {
    plan: Plan,
    images: Images,
    order_index: Option<OrderIndex>,
    counts: BTreeMap<String, i64>,
    pub(super) app: Option<Application>,
    pub(super) access: Access,
    profile_rows: usize,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize)]
pub(super) struct Access {
    /// Untouched whole-view image copies (0 under affected-key staging).
    /// Retained for MS-130/MS-145 script compatibility.
    copied_images: usize,
    /// Exact count of `Row` clones during `apply` (staging, undo, apply, rollback).
    staged_row_clones: usize,
    affected_keys: usize,
    probes: usize,
    visits: usize,
}

impl View {
    fn bucket(&self, customer: i64, amount: i64) -> i64 {
        if self.query() == Some(rock_sql::ApplicationQuery::Scalar) {
            amount
        } else {
            customer
        }
    }

    pub(super) fn new(plan: Plan) -> Self {
        Self::new_with_rows(plan, MAX_CURRENT_ROWS)
    }

    fn new_with_rows(plan: Plan, rows: usize) -> Self {
        Self {
            plan,
            images: BTreeMap::new(),
            order_index: (plan == Plan::Indexed).then(BTreeMap::new),
            counts: BTreeMap::new(),
            app: None,
            access: Access::default(),
            profile_rows: rows,
        }
    }

    pub(super) fn new_profile(plan: Plan, rows: usize) -> Self {
        Self::new_with_rows(plan, rows)
    }

    fn current_rows(&self) -> usize {
        self.profile_rows
    }

    /// Apply one ordered source transaction atomically to this private view.
    /// Each change must preserve its primary key; repeated changes to that key
    /// are valid when each old image matches the preceding endpoint.
    pub(super) fn apply(&mut self, changes: &[Change]) -> Outcome<()> {
        if changes.len() > MAX_CHANGES {
            return Err("view change limit".into());
        }
        if self.images.len() > self.current_rows() {
            return Err("view current image limit".into());
        }
        if !matches!(
            (&self.order_index, self.plan),
            (None, Plan::Scan) | (Some(_), Plan::Indexed)
        ) {
            return Err("view plan index shape".into());
        }

        // Stage only affected keys and index edges without cloning the whole view.
        let mut staged_images: BTreeMap<[u8; 9], Option<Row>> = BTreeMap::new();
        let mut staged_len = self.images.len();
        let mut staged_row_clones = 0usize;
        let mut index_ops: Vec<(i64, i64, bool)> = Vec::new();
        let mut staged_buckets: BTreeMap<i64, BTreeMap<i64, bool>> = BTreeMap::new();
        let mut note_bytes = 0usize;
        let mut changed_customers = BTreeSet::new();
        let mut changed_orders = BTreeSet::new();

        for change in changes {
            let change_note_bytes = match &change.note {
                Some((old, new)) => old
                    .as_ref()
                    .map_or(0, String::len)
                    .checked_add(new.as_ref().map_or(0, String::len))
                    .ok_or("view note byte overflow")?,
                None => 0,
            };
            note_bytes = note_bytes
                .checked_add(change_note_bytes)
                .ok_or("view note byte overflow")?;
            if note_bytes > MAX_NOTE_BYTES {
                return Err("view note byte limit".into());
            }

            let (old_row, new_row) = match (&change.old, &change.new) {
                (None, None) => return Err("empty view change".into()),
                (Some(old), Some(new)) if old.key() != new.key() => {
                    return Err("view primary key changed".into());
                }
                (old, new) => (old.as_ref(), new.as_ref()),
            };
            for row in old_row.into_iter().chain(new_row) {
                row.validate()?;
                match row {
                    Row::C(id, _) => {
                        changed_customers.insert(*id);
                    }
                    Row::O(id, key, _) => {
                        if self.app.is_some() {
                            changed_customers.insert(*key);
                        } else {
                            changed_orders.insert(*id);
                        }
                    }
                }
            }

            if let Some(old) = &change.old {
                let key = old.key();
                let current = match staged_images.get(&key) {
                    Some(entry) => entry.as_ref(),
                    None => self.images.get(&key),
                };
                if current != Some(old) {
                    return Err("view old image mismatch".into());
                }
                staged_images.insert(key, None);
                staged_len = staged_len
                    .checked_sub(1)
                    .ok_or("view image count underflow")?;
                if let Row::O(id, customer_id, amount) = old
                    && self.order_index.is_some()
                {
                    let bucket = self.bucket(*customer_id, *amount);
                    let present = staged_buckets
                        .get(&bucket)
                        .and_then(|m| m.get(id))
                        .copied()
                        .unwrap_or_else(|| {
                            self.order_index
                                .as_ref()
                                .and_then(|idx| idx.get(&bucket))
                                .is_some_and(|set| set.contains(id))
                        });
                    if !present {
                        return Err("missing view order index entry".into());
                    }
                    staged_buckets.entry(bucket).or_default().insert(*id, false);
                    index_ops.push((bucket, *id, false));
                }
            }
            if let Some(new) = &change.new {
                if staged_len >= self.current_rows() + MAX_CHANGES {
                    return Err("view transient image limit".into());
                }
                let key = new.key();
                let occupied = match staged_images.get(&key) {
                    Some(entry) => entry.is_some(),
                    None => self.images.contains_key(&key),
                };
                if occupied {
                    return Err("view duplicate image".into());
                }
                staged_images.insert(key, Some(new.clone()));
                staged_row_clones = staged_row_clones
                    .checked_add(1)
                    .ok_or("staged clone count overflow")?;
                staged_len = staged_len
                    .checked_add(1)
                    .ok_or("view image count overflow")?;
                if let Row::O(id, customer_id, amount) = new
                    && self.order_index.is_some()
                {
                    let bucket = self.bucket(*customer_id, *amount);
                    let present = staged_buckets
                        .get(&bucket)
                        .and_then(|m| m.get(id))
                        .copied()
                        .unwrap_or_else(|| {
                            self.order_index
                                .as_ref()
                                .and_then(|idx| idx.get(&bucket))
                                .is_some_and(|set| set.contains(id))
                        });
                    if present {
                        return Err("duplicate view order index entry".into());
                    }
                    staged_buckets.entry(bucket).or_default().insert(*id, true);
                    index_ops.push((bucket, *id, true));
                }
            }
        }

        if staged_len > self.current_rows() {
            return Err("view current image limit".into());
        }

        let mut undo_images: Vec<([u8; 9], Option<Row>)> = Vec::with_capacity(staged_images.len());
        for k in staged_images.keys() {
            let prev = self.images.get(k).cloned();
            if prev.is_some() {
                staged_row_clones = staged_row_clones
                    .checked_add(1)
                    .ok_or("staged clone count overflow")?;
            }
            undo_images.push((*k, prev));
        }

        if let Some(mut app) = self.app.take() {
            let mut access = Access {
                copied_images: 0,
                staged_row_clones,
                affected_keys: changed_customers.len(),
                ..Access::default()
            };
            let result = (|| -> Outcome<()> {
                let mut next_app = app.clone();
                if next_app.query == rock_sql::ApplicationQuery::NotIn {
                    let before_flags = Application::not_in_flags(self, &mut access)?;
                    let (global_changed, precheck_clones) = with_staged_and_rollback(
                        self,
                        &staged_images,
                        &undo_images,
                        &index_ops,
                        true,
                        |view| {
                            not_in_after_scan(
                                view,
                                before_flags,
                                &mut access,
                                &mut changed_customers,
                            )
                        },
                    )?;
                    access.staged_row_clones = access
                        .staged_row_clones
                        .checked_add(precheck_clones)
                        .ok_or("staged clone count overflow")?;
                    if global_changed {
                        access.visits = access
                            .visits
                            .checked_add(self.images.len())
                            .ok_or("NOT IN customer scan visits")?;
                        changed_customers.extend(self.images.values().filter_map(
                            |row| match row {
                                Row::C(id, _) => Some(*id),
                                Row::O(..) => None,
                            },
                        ));
                    }
                }
                access.affected_keys = changed_customers.len();
                next_app.endpoint(self, &changed_customers, -1, &mut access)?;
                let ((), applied_clones) = with_staged_and_rollback(
                    self,
                    &staged_images,
                    &undo_images,
                    &index_ops,
                    false,
                    |view| next_app.endpoint(view, &changed_customers, 1, &mut access),
                )?;
                if let Some(next_clones) = access.staged_row_clones.checked_add(applied_clones) {
                    access.staged_row_clones = next_clones;
                } else {
                    rollback_staged(self, &undo_images, &index_ops);
                    return Err("staged clone count overflow".into());
                }
                app = next_app;
                self.access = access;
                Ok(())
            })();
            self.app = Some(app);
            return result;
        }

        let mut affected_orders = changed_orders;
        affected_orders.retain(|id| {
            let key = order_key(*id);
            self.images.contains_key(&key) || staged_images.get(&key).is_some_and(Option::is_some)
        });
        match self.plan {
            Plan::Scan => {
                collect_customer_orders(&self.images, &changed_customers, &mut affected_orders);
                for row in staged_images.values().flatten() {
                    if let Row::O(id, customer_id, _) = row
                        && changed_customers.contains(customer_id)
                    {
                        affected_orders.insert(*id);
                    }
                }
            }
            Plan::Indexed => {
                collect_indexed_orders(
                    self.order_index.as_ref(),
                    &changed_customers,
                    &mut affected_orders,
                );
                for &(bucket, id, added) in &index_ops {
                    if added && changed_customers.contains(&bucket) {
                        affected_orders.insert(id);
                    }
                }
            }
        }

        let mut regional_delta = BTreeMap::new();
        for &order_id in &affected_orders {
            if let Some(Row::O(_, customer_id, _)) = self.images.get(&order_key(order_id))
                && let Some(Row::C(_, region)) = self.images.get(&customer_key(*customer_id))
            {
                add_delta(&mut regional_delta, region, -1)?;
            }
        }
        with_staged_and_rollback(
            self,
            &staged_images,
            &undo_images,
            &index_ops,
            false,
            |view| {
                for &order_id in &affected_orders {
                    if let Some(Row::O(_, customer_id, _)) = view.images.get(&order_key(order_id))
                        && let Some(Row::C(_, region)) =
                            view.images.get(&customer_key(*customer_id))
                    {
                        add_delta(&mut regional_delta, region, 1)?;
                    }
                }
                let mut count_updates: Vec<(String, i64)> =
                    Vec::with_capacity(regional_delta.len());
                let mut next_count_len = view.counts.len();
                for (region, delta) in regional_delta {
                    let prior = view.counts.get(&region).copied().unwrap_or(0);
                    let next = prior.checked_add(delta).ok_or("view count overflow")?;
                    if next < 0 {
                        return Err("view count underflow".into());
                    }
                    if prior == 0 && next != 0 {
                        next_count_len = next_count_len
                            .checked_add(1)
                            .ok_or("view group count overflow")?;
                    } else if prior != 0 && next == 0 {
                        next_count_len = next_count_len
                            .checked_sub(1)
                            .ok_or("view group count underflow")?;
                    }
                    count_updates.push((region, next));
                }
                if next_count_len > MAX_CURRENT_ROWS {
                    return Err("view group limit".into());
                }
                for (region, next) in count_updates {
                    if next == 0 {
                        view.counts.remove(&region);
                    } else {
                        view.counts.insert(region, next);
                    }
                }
                Ok(())
            },
        )?;
        Ok(())
    }

    /// Reconstruct from canonical full images using an independent nested-loop
    /// join, including unmatched orders, and compare every maintained structure.
    pub(super) fn verify(&self, images: &BTreeMap<[u8; 9], Row>) -> Outcome<()> {
        let row_limit = self.current_rows();
        if images.len() > row_limit || self.images.len() > row_limit {
            return Err("view verification image limit".into());
        }

        let mut expected_index = OrderIndex::new();
        for (key, row) in images {
            row.validate()?;
            if key != &row.key() {
                return Err("view noncanonical image key".into());
            }
            if let Row::O(id, customer_id, amount) = row {
                expected_index
                    .entry(self.bucket(*customer_id, *amount))
                    .or_default()
                    .insert(*id);
            }
        }
        if &self.images != images {
            return Err("view canonical images differ".into());
        }
        if let Some(app) = &self.app {
            app.verify_profile(images.values(), row_limit)?;
        } else {
            Self::verify_counts_profile(images.values(), &self.counts, row_limit)?;
        }
        match (&self.order_index, self.plan) {
            (Some(index), Plan::Indexed) if *index == expected_index => {}
            (None, Plan::Scan) => {}
            _ => return Err("view order index differs from reconstruction".into()),
        }
        Ok(())
    }

    pub(super) fn verify_counts<'a>(
        images: impl ExactSizeIterator<Item = &'a Row> + Clone,
        counts: &BTreeMap<String, i64>,
    ) -> Outcome<()> {
        Self::verify_counts_profile(images, counts, MAX_CURRENT_ROWS)
    }

    fn verify_counts_profile<'a>(
        images: impl ExactSizeIterator<Item = &'a Row> + Clone,
        counts: &BTreeMap<String, i64>,
        row_limit: usize,
    ) -> Outcome<()> {
        if images.len() > row_limit {
            return Err("view verification image limit".into());
        }
        let mut customers: BTreeMap<i64, &str> = BTreeMap::new();
        for row in images.clone() {
            if let Row::C(id, region) = row
                && customers.insert(*id, region.as_str()).is_some()
            {
                return Err("duplicate customer in verification".into());
            }
        }
        let mut expected = BTreeMap::new();
        for row in images {
            if let Row::O(_, customer, _) = row
                && let Some(&region) = customers.get(customer)
            {
                let count = expected.entry(region.to_owned()).or_insert(0i64);
                *count = count
                    .checked_add(1)
                    .ok_or("view verification count overflow")?;
            }
        }
        if counts != &expected {
            return Err("view counts differ from reconstruction".into());
        }
        Ok(())
    }

    pub(super) fn counts(&self) -> &BTreeMap<String, i64> {
        &self.counts
    }

    pub(super) fn plan(&self) -> Plan {
        self.plan
    }
}

fn customer_key(id: i64) -> [u8; 9] {
    let mut key = [b'C'; 9];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

fn order_key(id: i64) -> [u8; 9] {
    let mut key = [b'O'; 9];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

fn not_in_after_scan(
    view: &View,
    before_flags: (bool, bool),
    access: &mut Access,
    changed_customers: &mut BTreeSet<i64>,
) -> Outcome<bool> {
    let after_flags = Application::not_in_flags(view, access)?;
    if before_flags != after_flags {
        access.visits = access
            .visits
            .checked_add(view.images.len())
            .ok_or("NOT IN customer scan visits")?;
        changed_customers.extend(view.images.values().filter_map(|row| match row {
            Row::C(id, _) => Some(*id),
            Row::O(..) => None,
        }));
        Ok(true)
    } else {
        Ok(false)
    }
}

fn with_staged_and_rollback<T>(
    view: &mut View,
    staged_images: &BTreeMap<[u8; 9], Option<Row>>,
    undo_images: &[([u8; 9], Option<Row>)],
    index_ops: &[(i64, i64, bool)],
    rollback_always: bool,
    f: impl FnOnce(&mut View) -> Outcome<T>,
) -> Outcome<(T, usize)> {
    let mut clones = apply_staged(view, staged_images, undo_images, index_ops)?;
    let res = f(view);
    if rollback_always || res.is_err() {
        let rb =
            rollback_staged(view, undo_images, index_ops).ok_or("staged clone count overflow")?;
        clones = clones
            .checked_add(rb)
            .ok_or("staged clone count overflow")?;
    }
    Ok((res?, clones))
}

fn apply_staged(
    view: &mut View,
    staged_images: &BTreeMap<[u8; 9], Option<Row>>,
    undo_images: &[([u8; 9], Option<Row>)],
    index_ops: &[(i64, i64, bool)],
) -> Outcome<usize> {
    let mut clones = 0usize;
    for (key, value) in staged_images {
        match value {
            Some(row) => {
                view.images.insert(*key, row.clone());
                clones = match clones.checked_add(1) {
                    Some(n) => n,
                    None => {
                        rollback_staged(view, undo_images, &[]);
                        return Err("staged clone count overflow".into());
                    }
                };
            }
            None => {
                view.images.remove(key);
            }
        }
    }
    let mut applied = 0usize;
    for &(bucket, id, added) in index_ops {
        let step = if added {
            insert_index_entry(&mut view.order_index, bucket, id)
        } else {
            remove_index_entry(&mut view.order_index, bucket, id)
        };
        if let Err(err) = step {
            rollback_staged(view, undo_images, &index_ops[..applied]);
            return Err(err);
        }
        applied = match applied.checked_add(1) {
            Some(n) => n,
            None => {
                rollback_staged(view, undo_images, &index_ops[..applied]);
                return Err("index op count overflow".into());
            }
        };
    }
    Ok(clones)
}

fn rollback_staged(
    view: &mut View,
    undo_images: &[([u8; 9], Option<Row>)],
    index_ops: &[(i64, i64, bool)],
) -> Option<usize> {
    let mut clones = Some(0usize);
    for (key, prev) in undo_images {
        match prev {
            Some(row) => {
                view.images.insert(*key, row.clone());
                clones = clones.and_then(|n| n.checked_add(1));
            }
            None => {
                view.images.remove(key);
            }
        }
    }
    if let Some(index) = view.order_index.as_mut() {
        for &(bucket, id, added) in index_ops.iter().rev() {
            if added {
                if let Some(set) = index.get_mut(&bucket) {
                    set.remove(&id);
                    if set.is_empty() {
                        index.remove(&bucket);
                    }
                }
            } else {
                index.entry(bucket).or_default().insert(id);
            }
        }
    }
    clones
}

fn insert_index_entry(
    index: &mut Option<OrderIndex>,
    customer_id: i64,
    order_id: i64,
) -> Outcome<()> {
    if let Some(index) = index
        && !index.entry(customer_id).or_default().insert(order_id)
    {
        return Err("duplicate view order index entry".into());
    }
    Ok(())
}

fn remove_index_entry(
    index: &mut Option<OrderIndex>,
    customer_id: i64,
    order_id: i64,
) -> Outcome<()> {
    if let Some(index) = index {
        let orders = index
            .get_mut(&customer_id)
            .ok_or("missing view order index")?;
        if !orders.remove(&order_id) {
            return Err("missing view order index entry".into());
        }
        if orders.is_empty() {
            index.remove(&customer_id);
        }
    }
    Ok(())
}

fn collect_customer_orders(images: &Images, customers: &BTreeSet<i64>, orders: &mut BTreeSet<i64>) {
    for row in images.values() {
        if let Row::O(id, customer_id, _) = row
            && customers.contains(customer_id)
        {
            orders.insert(*id);
        }
    }
}

fn collect_indexed_orders(
    index: Option<&OrderIndex>,
    customers: &BTreeSet<i64>,
    orders: &mut BTreeSet<i64>,
) {
    if let Some(index) = index {
        for customer_id in customers {
            if let Some(ids) = index.get(customer_id) {
                orders.extend(ids);
            }
        }
    }
}

fn add_delta(deltas: &mut BTreeMap<String, i64>, region: &str, weight: i64) -> Outcome<()> {
    let next = deltas
        .get(region)
        .copied()
        .unwrap_or(0)
        .checked_add(weight)
        .ok_or("view regional delta overflow")?;
    if next == 0 {
        deltas.remove(region);
    } else {
        deltas.insert(region.to_owned(), next);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(old: Option<Row>, new: Option<Row>) -> Change {
        Change {
            old,
            new,
            note: None,
        }
    }

    fn images(rows: impl IntoIterator<Item = Row>) -> Images {
        let mut images = Images::new();
        for row in rows {
            assert!(images.insert(row.key(), row).is_none());
        }
        images
    }

    fn count(view: &View, region: &str) -> i64 {
        view.counts().get(region).copied().unwrap_or(0)
    }

    #[test]
    fn plans_retain_unmatched_orders_for_later_customer_insert_and_delete() -> Outcome<()> {
        for plan in [Plan::Scan, Plan::Indexed] {
            let order = Row::O(4, 9, -500);
            let mut view = View::new(plan);
            view.apply(&[change(None, Some(order.clone()))])?;
            let current = images([order.clone()]);
            view.verify(&current)?;
            assert!(view.counts().is_empty());

            let customer = Row::C(9, "North".into());
            view.apply(&[change(None, Some(customer.clone()))])?;
            let current = images([customer.clone(), order.clone()]);
            view.verify(&current)?;
            assert_eq!(count(&view, "North"), 1);

            view.apply(&[change(Some(customer), None)])?;
            view.verify(&images([order]))?;
            assert!(view.counts().is_empty());
        }
        Ok(())
    }

    #[test]
    fn plans_apply_signed_crossing_and_simultaneous_moves_once_per_endpoint() -> Outcome<()> {
        for plan in [Plan::Scan, Plan::Indexed] {
            let c1 = Row::C(1, "North".into());
            let c2 = Row::C(2, "South".into());
            let c3 = Row::C(3, "East".into());
            let o10 = Row::O(10, 1, 7);
            let o20 = Row::O(20, 2, -1);
            let initial = images([c1.clone(), c2.clone(), c3.clone(), o10.clone(), o20.clone()]);
            let mut view = View::new(plan);
            view.apply(&[
                change(None, Some(c1.clone())),
                change(None, Some(c2.clone())),
                change(None, Some(c3.clone())),
                change(None, Some(o10.clone())),
                change(None, Some(o20.clone())),
            ])?;
            view.verify(&initial)?;

            let negative = Row::O(10, 1, -7);
            view.apply(&[change(Some(o10), Some(negative.clone()))])?;
            view.verify(&images([
                c1.clone(),
                c2.clone(),
                c3.clone(),
                negative.clone(),
                o20.clone(),
            ]))?;
            assert_eq!(count(&view, "North"), 1, "negative amount still joins");

            let moved_c1 = Row::C(1, "West".into());
            let moved_c2 = Row::C(2, "North".into());
            let moved_o10 = Row::O(10, 2, 0);
            let repeated_o10 = Row::O(10, 3, -9);
            view.apply(&[
                change(Some(c1), Some(moved_c1.clone())),
                change(Some(c2), Some(moved_c2.clone())),
                change(Some(negative), Some(moved_o10.clone())),
                change(Some(moved_o10), Some(repeated_o10.clone())),
            ])?;
            let expected = images([moved_c1, moved_c2, c3, repeated_o10, o20]);
            view.verify(&expected)?;
            assert_eq!(view.counts().len(), 2);
            assert_eq!(count(&view, "North"), 1);
            assert_eq!(count(&view, "East"), 1);
            assert_eq!(view.plan(), plan);
        }
        Ok(())
    }

    #[test]
    fn both_plans_follow_the_same_alternate_continuation() -> Outcome<()> {
        let mut views = [View::new(Plan::Scan), View::new(Plan::Indexed)];
        let history = [
            vec![
                change(None, Some(Row::O(1, 8, 3))),
                change(None, Some(Row::C(8, "A".into()))),
            ],
            vec![
                change(Some(Row::C(8, "A".into())), Some(Row::C(8, "B".into()))),
                change(Some(Row::O(1, 8, 3)), Some(Row::O(1, 9, 3))),
            ],
            vec![change(None, Some(Row::C(9, "B".into())))],
            vec![change(Some(Row::O(1, 9, 3)), None)],
        ];

        for changes in history {
            for view in &mut views {
                view.apply(&changes)?;
            }
            let source = [views[0].images.clone()];
            assert_eq!(views[0].counts(), views[1].counts());
            views[0].verify(&source[0])?;
            views[1].verify(&source[0])?;
        }
        Ok(())
    }

    #[test]
    fn indexed_verification_rejects_corrupt_and_unmatched_entries() -> Outcome<()> {
        let order = Row::O(12, 99, 0);
        let source = images([order.clone()]);
        let mut view = View::new(Plan::Indexed);
        view.apply(&[change(None, Some(order))])?;
        view.verify(&source)?;
        view.order_index.as_mut().unwrap().clear();
        assert!(view.verify(&source).is_err());
        Ok(())
    }

    #[test]
    fn failed_batch_keeps_the_original_endpoint() -> Outcome<()> {
        let customer = Row::C(1, "North".into());
        let order = Row::O(1, 1, 10);
        let source = images([customer.clone(), order.clone()]);
        let mut view = View::new(Plan::Indexed);
        view.apply(&[
            change(None, Some(customer.clone())),
            change(None, Some(order.clone())),
        ])?;
        let before = view.clone();
        let moved = Row::C(1, "South".into());
        let result = view.apply(&[
            change(Some(customer), Some(moved)),
            change(Some(Row::O(1, 1, 11)), Some(Row::O(1, 1, 12))),
        ]);
        assert!(result.is_err());
        assert_eq!(view, before);
        view.verify(&source)?;
        Ok(())
    }

    #[test]
    fn exact_row_and_change_limits_are_admitted_and_one_over_is_rejected() -> Outcome<()> {
        let mut rows = Vec::new();
        for id in 0..16 {
            rows.push(Row::C(id, format!("R{id}")));
        }
        for id in 0..16 {
            rows.push(Row::O(id, id, -id));
        }
        let seed: Vec<_> = rows
            .iter()
            .cloned()
            .map(|row| change(None, Some(row)))
            .collect();
        assert_eq!(seed.len(), MAX_CHANGES);

        let mut view = View::new(Plan::Indexed);
        view.apply(&seed)?;
        let source = images(rows.clone());
        view.verify(&source)?;
        assert_eq!(source.len(), MAX_CURRENT_ROWS);

        let extra = Row::O(16, 0, 1);
        assert!(view.apply(&[change(None, Some(extra.clone()))]).is_err());
        assert_eq!(view.images, source);
        view.verify(&source)?;

        let mut too_many = View::new(Plan::Scan);
        let changes: Vec<_> = (0..=MAX_CHANGES)
            .map(|id| change(None, Some(Row::C(id as i64, "x".into()))))
            .collect();
        assert!(too_many.apply(&changes).is_err());
        assert!(too_many.images.is_empty());

        let mut overfull = source.clone();
        overfull.insert(extra.key(), extra);
        assert!(view.verify(&overfull).is_err());
        Ok(())
    }

    #[test]
    fn apply_staged_rolls_back_images_and_index_prefix_on_mid_loop_error() -> Outcome<()> {
        let c1 = Row::C(1, "West".into());
        let o1 = Row::O(1, 1, 100);
        let o2 = Row::O(2, 1, 200);
        let mut view = View::new(Plan::Indexed);
        view.apply(&[
            change(None, Some(c1)),
            change(None, Some(o1.clone())),
            change(None, Some(o2.clone())),
        ])?;
        // Corrupt bucket 2 so the third index_op (remove (2, 2)) fails after
        // the first two index_ops have already mutated view.order_index.
        let mut staged = BTreeMap::new();
        staged.insert(order_key(1), Some(Row::O(1, 2, 100)));
        staged.insert(order_key(2), None);
        let undo = vec![(order_key(1), Some(o1)), (order_key(2), Some(o2))];
        let index_ops = vec![(1, 1, false), (2, 1, true), (2, 2, false)];
        let before = view.clone();

        let err = apply_staged(&mut view, &staged, &undo, &index_ops);
        assert_eq!(
            err.unwrap_err().to_string(),
            "missing view order index entry"
        );
        assert_eq!(view, before);

        // Also exercise duplicate insert mid-loop after bucket mutation.
        let dup_ops = vec![(1, 1, false), (1, 2, true)];
        let err = apply_staged(&mut view, &staged, &undo, &dup_ops);
        assert_eq!(
            err.unwrap_err().to_string(),
            "duplicate view order index entry"
        );
        assert_eq!(view, before);
        Ok(())
    }

    #[test]
    fn regional_apply_rolls_back_after_apply_staged_on_count_errors() -> Outcome<()> {
        let c1 = Row::C(1, "West".into());
        let c2 = Row::C(2, "East".into());
        let o1 = Row::O(1, 1, 100);
        let o2 = Row::O(2, 2, 200);
        let moves = [
            change(Some(o1.clone()), Some(Row::O(1, 2, 150))),
            change(Some(o2.clone()), Some(Row::O(2, 1, 250))),
            change(Some(c2.clone()), Some(Row::C(2, "North".into()))),
        ];
        for plan in [Plan::Scan, Plan::Indexed] {
            // Underflow on post-apply delta computation.
            let mut view = View::new(plan);
            view.apply(&[
                change(None, Some(c1.clone())),
                change(None, Some(c2.clone())),
                change(None, Some(o1.clone())),
                change(None, Some(o2.clone())),
            ])?;
            view.counts.remove("East");
            let before = view.clone();
            let err = view.apply(&moves);
            assert_eq!(err.unwrap_err().to_string(), "view count underflow");
            assert_eq!(view, before);

            // Overflow on post-apply delta computation.
            let mut view = View::new(plan);
            view.apply(&[
                change(None, Some(c1.clone())),
                change(None, Some(c2.clone())),
                change(None, Some(o1.clone())),
                change(None, Some(o2.clone())),
            ])?;
            view.counts.insert("North".into(), i64::MAX);
            let before = view.clone();
            let err = view.apply(&moves);
            assert_eq!(err.unwrap_err().to_string(), "view count overflow");
            assert_eq!(view, before);

            // Group limit after apply_staged succeeded.
            let mut view = View::new(plan);
            view.apply(&[
                change(None, Some(c1.clone())),
                change(None, Some(c2.clone())),
                change(None, Some(o1.clone())),
                change(None, Some(o2.clone())),
            ])?;
            for i in 0..(MAX_CURRENT_ROWS - 2) {
                view.counts.insert(format!("G{i}"), 1);
            }
            let before = view.clone();
            let err = view.apply(&[
                change(Some(o1.clone()), Some(Row::O(1, 1, 150))),
                change(None, Some(Row::C(3, "New".into()))),
                change(None, Some(Row::O(3, 3, 50))),
            ]);
            assert_eq!(err.unwrap_err().to_string(), "view group limit");
            assert_eq!(view, before);
        }
        Ok(())
    }

    #[test]
    fn application_apply_rolls_back_on_endpoint_and_not_in_post_apply_errors() -> Outcome<()> {
        let c1 = Row::C(1, "West".into());
        let o1 = Row::O(1, 1, 100);
        let o2 = Row::O(2, 1, 200);
        for plan in [Plan::Scan, Plan::Indexed] {
            // Force endpoint(+1) to fail after apply_staged succeeds by filling
            // app.rows to MAX_CURRENT_ROWS while keeping West nonzero during
            // endpoint(-1).
            let mut view = View::application(plan, rock_sql::ApplicationQuery::RegionalSales);
            let mut seed = vec![
                change(None, Some(c1.clone())),
                change(None, Some(o1.clone())),
                change(None, Some(o2.clone())),
            ];
            for i in 2..=15 {
                seed.push(change(None, Some(Row::C(i, format!("R{i}")))));
                seed.push(change(None, Some(Row::O(i + 10, i, 10))));
            }
            assert!(seed.len() <= MAX_CHANGES);
            view.apply(&seed)?;
            let mut fill_app = view.app.clone().unwrap();
            fill_app.fill_rows_to_limit();
            view.app = Some(fill_app);
            let before = view.clone();
            let err = view.apply(&[
                change(Some(o1.clone()), Some(Row::O(1, 20, 100))),
                change(None, Some(Row::C(20, "Overflow".into()))),
            ]);
            // Note: c20 inserts a brand new region "Overflow" into a full 32-row app
            // while West still has o2, so endpoint(-1) succeeds and endpoint(+1) fails.
            assert_eq!(
                err.unwrap_err().to_string(),
                "missing contribution or full result"
            );
            assert_eq!(view, before);

            // Force NotIn post-apply visit overflow inside with_staged_and_rollback.
            let mut view = View::application(plan, rock_sql::ApplicationQuery::NotIn);
            view.apply(&[change(None, Some(c1.clone()))])?;
            let before = view.clone();
            let mut staged = BTreeMap::new();
            let new_order = Row::O(9, 9, 10);
            staged.insert(order_key(9), Some(new_order.clone()));
            let undo = vec![(order_key(9), None)];
            let index_ops = if plan == Plan::Indexed {
                vec![(9, 9, true)]
            } else {
                vec![]
            };
            let mut access = Access {
                visits: usize::MAX,
                ..Access::default()
            };
            let mut changed_customers = BTreeSet::new();
            let before_flags = Application::not_in_flags(&view, &mut Access::default())?;
            let err = with_staged_and_rollback(&mut view, &staged, &undo, &index_ops, true, |v| {
                not_in_after_scan(v, before_flags, &mut access, &mut changed_customers)
            });
            // On Plan::Scan, not_in_flags overflows visits before the branch;
            // on Plan::Indexed, not_in_flags uses probes so the overflow hits
            // inside `if before_flags != after_flags` after apply_staged.
            let expected_err = match plan {
                Plan::Scan => "NOT IN scan visits",
                Plan::Indexed => "NOT IN customer scan visits",
            };
            assert_eq!(err.unwrap_err().to_string(), expected_err);
            assert_eq!(view, before);
        }
        Ok(())
    }

    #[test]
    fn plan_serde_uses_lowercase_discriminators() -> Outcome<()> {
        assert_eq!(serde_json::to_string(&Plan::Scan)?, "\"scan\"");
        assert_eq!(serde_json::to_string(&Plan::Indexed)?, "\"indexed\"");
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod histories;
