//! The selected delivery history is a suffix of complete bags. Slot state
//! protects a position, never a physical SlateDB snapshot.
use super::{Outcome, SourceEnd, State, bounded_sequence, to_vec};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

mod access;
mod output;
use output::Output;
pub(in crate::native) use output::Target;
mod pin;
mod protocol;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
struct Position(u64);
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
struct Generation(u64);
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
struct RequestId(u64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    delivery_sequence: Position,
    parent: SourceEnd,
    cut: SourceEnd,
    xid: u32,
    logical: Generation,
    physical: Generation,
    mapping: u8,
    rows: Output,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
enum Status {
    #[default]
    Vacant,
    Snapshot,
    Tail,
    Expired,
    Cancelled,
    Revoked,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
enum Action {
    #[default]
    None,
    Register,
    Ack,
    Renew,
    Cancel,
    Acquire,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    generation: Generation,
    request: RequestId,
    action: Action,
    status: Status,
    selected: Position,
    acknowledged: bool,
    cursor: Position,
    created: u64,
    renewed: u64,
}

impl Slot {
    fn live(self) -> bool {
        matches!(self.status, Status::Snapshot | Status::Tail)
    }
    fn expired(self, ms: u64) -> bool {
        ms.checked_sub(self.created).is_none_or(|d| d >= 120_000)
            || ms
                .checked_sub(self.renewed.max(self.created))
                .is_none_or(|d| d >= 60_000)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native) struct Delivery {
    installation: String,
    revision: u64,
    ms: u64,
    target: Target,
    query: u8,
    grants: [access::Grant; 3],
    slots: [Slot; 3],
    pin: pin::Pin,
    #[serde(deserialize_with = "bounded_sequence::<_, Version, 4>")]
    history: Vec<Version>,
}

impl Delivery {
    fn head(&self) -> Outcome<&Version> {
        self.history
            .last()
            .ok_or_else(|| "empty delivery history".into())
    }
    fn find(&self, p: Position) -> Outcome<&Version> {
        self.history
            .iter()
            .find(|v| v.delivery_sequence == p)
            .ok_or_else(|| "missing protected version".into())
    }
    fn minimum(&self, upper: Position) -> Position {
        self.slots
            .iter()
            .filter(|s| s.live())
            .map(|s| s.cursor)
            .min()
            .unwrap_or(upper)
    }
    fn trim(&mut self, ms: u64, upper: Position, keep_receipts: bool) -> Outcome<()> {
        if ms < self.ms {
            return Err("delivery clock regression".into());
        }
        self.ms = ms;
        self.pin.trim(ms);
        for slot in &mut self.slots {
            if slot.live()
                && (!keep_receipts && slot.expired(ms)
                    || upper.0.checked_sub(slot.cursor.0).ok_or("future cursor")? > 3)
            {
                slot.status = Status::Expired;
            }
        }
        let keep = self.minimum(upper);
        self.history.retain(|v| v.delivery_sequence >= keep);
        Ok(())
    }
}

impl State {
    pub(in crate::native) fn init_delivery(&mut self, installation: &str) -> Outcome<()> {
        if self.delivery.is_some()
            || self.sequence.0 != 0
            || installation.is_empty()
            || installation.len() > 63
            || installation.contains('/')
        {
            return Err("bad delivery installation".into());
        }
        self.delivery = Some(Delivery {
            installation: installation.to_owned(),
            revision: 0,
            ms: 0,
            target: crate::native::subscription::target(),
            query: self.application_query().ok_or("missing definition")?.id(),
            grants: Default::default(),
            slots: Default::default(),
            pin: Default::default(),
            history: Vec::with_capacity(4),
        });
        Ok(())
    }

    pub(in crate::native) fn check_delivery_time(&self) -> Outcome<()> {
        if let Some(d) = &self.delivery
            && crate::native::subscription::now()? < d.ms
        {
            return Err("delivery clock regression".into());
        }
        Ok(())
    }

    pub(in crate::native) fn delivery_stats(&self, reply: &mut Value, ms: u64) -> Outcome<()> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let bytes = to_vec(d)?.len();
        let history = to_vec(&d.history)?.len();
        reply["delivery_record_bytes"] = json!(bytes);
        reply["delivery_versions"] = json!(d.history.len());
        reply["delivery_history_bytes"] = json!(history);
        reply["delivery_metadata_bytes"] =
            json!(bytes.checked_sub(history).ok_or("delivery accounting")?);
        reply["delivery_live"] = json!(
            d.slots
                .iter()
                .enumerate()
                .filter(|(index, slot)| slot.live()
                    && if self.ms147() {
                        self.subscription_grants.valid(*index, slot.generation.0)
                    } else {
                        !slot.expired(ms)
                    })
                .count()
        );
        Ok(())
    }

    pub(in crate::native) fn delivery_revision(&self) -> u64 {
        self.delivery.as_ref().map_or(0, |d| d.revision)
    }
    pub(in crate::native) fn check_release(&self, cmd: &str, ms: u64) -> Outcome<bool> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let slot = cmd
            .split(' ')
            .nth(1)
            .ok_or("missing principal")?
            .parse::<usize>()?;
        let s = d.slots.get(slot).ok_or("unknown principal")?;
        Ok(s.live() && !s.expired(ms))
    }

    pub(in crate::native) fn live_generations(&self) -> [Option<u64>; 3] {
        self.delivery.as_ref().map_or([None; 3], |d| {
            d.slots.map(|slot| slot.live().then_some(slot.generation.0))
        })
    }

    pub(in crate::native) fn lag_three(&self, index: usize, ms: u64) -> Outcome<bool> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let slot = d.slots.get(index).ok_or("missing slot")?;
        Ok(slot.live()
            && (self.ms147() || !slot.expired(ms))
            && d.head()?.delivery_sequence.0.checked_sub(slot.cursor.0) == Some(3))
    }

    pub(in crate::native) fn sealed_retirement_due(&self, index: usize, ms: u64) -> bool {
        self.target_sealed()
            && self
                .delivery
                .as_ref()
                .is_some_and(|d| d.slots[index].live() && d.slots[index].expired(ms))
    }

    pub(in crate::native) fn target_sealed(&self) -> bool {
        self.delivery
            .as_ref()
            .is_some_and(|d| d.target == Target::View && self.active_application().is_none())
    }
    pub(in crate::native) fn awaiting_retirement(&self, ms: u64) -> bool {
        self.target_sealed()
            && self
                .delivery
                .as_ref()
                .is_some_and(|d| ms < d.ms || d.slots.iter().any(|s| s.live() && !s.expired(ms)))
    }

    pub(super) fn trim_delivery(&mut self) -> Outcome<()> {
        let keep_receipts = self.ms147();
        if let Some(d) = self.delivery.as_mut() {
            let upper = d
                .history
                .last()
                .map_or(Position(0), |v| v.delivery_sequence);
            d.trim(crate::native::subscription::now()?, upper, keep_receipts)?;
        }
        Ok(())
    }

    pub(super) fn activate_delivery(&mut self, ms: u64) -> Outcome<()> {
        let keep_receipts = self.ms147();
        if let Some(d) = self.delivery.as_mut()
            && d.target == Target::View
        {
            if d.slots.iter().any(|s| s.live() && !s.expired(ms)) {
                return Err("prior stream still protected".into());
            }
            if keep_receipts {
                for slot in &mut d.slots {
                    if slot.live() {
                        slot.status = Status::Expired;
                    }
                }
            }
            d.history.clear();
            self.advance_delivery(ms)?;
        }
        Ok(())
    }

    pub(in crate::native) fn advance_delivery(&mut self, ms: u64) -> Outcome<()> {
        let keep_receipts = self.ms147();
        let d = self.delivery.as_ref().ok_or("missing delivery state")?;
        if self.images.len() > self.source_limit() {
            return Err("delivery image capacity".into());
        }
        if self.target_sealed() {
            let upper = d
                .history
                .last()
                .map_or(Position(0), |v| v.delivery_sequence);
            return self.delivery.as_mut().ok_or("missing delivery")?.trim(
                ms,
                upper,
                keep_receipts,
            );
        }
        let pos = Position(self.sequence.0);
        let physical = Generation(if d.target == Target::View {
            self.physical_generation()
                .ok_or("missing live generation")?
        } else {
            1
        });
        let v = Version {
            delivery_sequence: pos,
            parent: d.history.last().map_or(SourceEnd(0), |v| v.cut),
            cut: self.cut,
            xid: self.receipt.1,
            logical: d.history.last().map_or(physical, |v| v.logical),
            physical,
            mapping: self.mapping_version(),
            rows: Output::select(self, d.target)?,
        };
        v.validate(d.target)?;
        let d = self.delivery.as_mut().ok_or("missing delivery")?;
        d.trim(ms, pos, keep_receipts)?;
        if d.history.len() >= 4 {
            return Err("retained too many versions".into());
        }
        d.history.push(v);
        let installation = d.installation.clone();
        let target = d.target;
        self.validate_delivery(&installation, target)
    }

    pub(in crate::native) fn verify_delivery_output(&self) -> Outcome<()> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if self.images.len() > self.source_limit()
            || !self.target_sealed() && d.head()?.rows != Output::select(self, d.target)?
        {
            return Err("delivery result mismatch".into());
        }
        Ok(())
    }
    pub(super) fn delivers_view(&self) -> bool {
        self.delivery
            .as_ref()
            .is_some_and(|d| d.target == Target::View)
    }

    pub(in crate::native) fn validate_delivery(
        &self,
        installation: &str,
        target: Target,
    ) -> Outcome<()> {
        let Some(d) = &self.delivery else {
            return Ok(());
        };
        let upper = d
            .history
            .last()
            .map_or(Position(0), |h| h.delivery_sequence);
        let sealed = self.target_sealed();
        if !sealed
            && !d.head().is_ok_and(|h| {
                h.delivery_sequence.0 == self.sequence.0
                    && (h.cut, h.xid, h.mapping)
                        == (self.cut, self.receipt.1, self.mapping_version())
            })
        {
            return Err("incomplete delivery head".into());
        }
        if d.target != target
            || Some(d.query) != self.application_query().map(|q| q.id())
            || d.installation != installation
            || installation.is_empty()
            || installation.len() > 63
            || upper.0 > self.sequence.0
            || d.history.len() > 4
            || d.history
                .first()
                .is_some_and(|v| v.delivery_sequence != d.minimum(upper))
            || d.history.windows(2).any(|p| {
                p[0].cut != p[1].parent
                    || p[0].logical != p[1].logical
                    || p[0].physical > p[1].physical
                    || p[0].mapping > p[1].mapping
                    || p[0].delivery_sequence.0.checked_add(1) != Some(p[1].delivery_sequence.0)
            })
        {
            return Err("invalid delivery chain".into());
        }
        for v in &d.history {
            v.validate(d.target)?;
            if d.target == Target::View
                && !sealed
                && !self.publication_matches_plan(v.delivery_sequence.0, v.physical.0)
            {
                return Err("stale envelope plan".into());
            }
        }
        let mut requests = d.pin.validate(d)?;
        for (s, g) in d.slots.into_iter().zip(d.grants) {
            if !g.validate(d.target, s.live()) {
                return Err("invalid subscription grants".into());
            }
            requests = requests
                .checked_add(g.revision)
                .ok_or("grant revision overflow")?;
            requests = requests
                .checked_add(s.request.0)
                .ok_or("delivery revision overflow")?;
            if s.status == Status::Vacant {
                if s != Slot::default() {
                    return Err("invalid vacant slot".into());
                }
                continue;
            }
            if s.generation.0 == 0
                || s.generation.0 > s.request.0
                || s.action == Action::None
                || s.action == Action::Acquire && !self.ms147()
                || s.created > d.ms
                || s.renewed > d.ms
                || s.selected.0 == 0
                || s.selected > s.cursor
                || s.cursor > upper
                || s.status == Status::Snapshot && (s.selected != s.cursor || s.acknowledged)
                || s.status == Status::Tail && !s.acknowledged
                || s.live()
                    && ((!self.ms147() && s.expired(d.ms))
                        || d.find(s.cursor).is_err()
                        || upper.0.checked_sub(s.cursor.0).is_none_or(|lag| lag > 3))
            {
                return Err("invalid protected position".into());
            }
        }
        if requests != d.revision {
            return Err("delivery revision mismatch".into());
        }
        Ok(())
    }

    pub(in crate::native) fn delivery_follows(&self, prior: &Self, kind: &str) -> bool {
        let (Some(a), Some(b)) = (&prior.delivery, &self.delivery) else {
            return !self.delivering() && !prior.delivering();
        };
        if a.target != b.target
            || a.query != b.query
            || b.target == Target::View
                && prior.physical_generation().is_some_and(|active| {
                    b.history
                        .iter()
                        .any(|v| v.delivery_sequence.0 > prior.sequence.0 && v.physical.0 < active)
                })
            || !b.pin.follows(a, b, kind == "gap")
            || a.installation != b.installation
            || a.ms > b.ms
            || self.binding_source() != prior.binding_source()
            || a.history.iter().any(|v| {
                b.find(v.delivery_sequence)
                    .is_ok_and(|w| w.logical == v.logical && w != v)
            })
        {
            return false;
        }
        let Some(growth) = b.revision.checked_sub(a.revision) else {
            return false;
        };
        let activated = prior.target_sealed() && !self.target_sealed();
        if kind == "lifecycle" {
            if growth != 0 || a.grants != b.grants {
                return false;
            }
            if activated {
                if b.history.len() != 1
                    || prior.awaiting_retirement(b.ms)
                    || !b.head().is_ok_and(|h| {
                        h.logical == h.physical
                            && h.parent.0 == 0
                            && Some(h.physical.0) == self.physical_generation()
                            && Output::select(self, b.target).is_ok_and(|q| q == h.rows)
                    })
                {
                    return false;
                }
            } else if a.history.last() != b.history.last() || !a.history.ends_with(&b.history) {
                return false;
            }
        }
        let upper = b
            .history
            .last()
            .map_or(Position(0), |h| h.delivery_sequence);
        if kind == "data"
            && (growth != 0
                || if self.target_sealed() {
                    a.history.last() != b.history.last()
                } else {
                    !b.head().is_ok_and(|h| {
                        h.parent == prior.cut
                            && (b.target != Target::View
                                || self.physical_generation() == Some(h.physical.0))
                            && a.head().is_ok_and(|old| old.logical == h.logical)
                    })
                })
        {
            return false;
        }
        if kind == "delivery"
            && (growth != 1
                || self.sequence.0 != prior.sequence.0
                || a.history.last() != b.history.last())
        {
            return false;
        }
        for (i, (old, new)) in a.slots.into_iter().zip(b.slots).enumerate() {
            if !b.grants[i].follows(a.grants[i]) {
                return false;
            }
            let revoked = b.grants[i] != a.grants[i] && old.generation.0 != 0;
            if old.request == new.request {
                let mut expected = old;
                if revoked {
                    expected.status = Status::Revoked;
                } else if old.live()
                    && (old.expired(b.ms)
                        || upper.0.checked_sub(old.cursor.0).is_none_or(|x| x > 3))
                {
                    expected.status = Status::Expired;
                }
                // Older selections retired timed-out slots. The revised writer
                // can keep the same protected receipt up to the normal lag limit.
                let retained = self.ms147()
                    && !activated
                    && !revoked
                    && new == old
                    && upper
                        .0
                        .checked_sub(old.cursor.0)
                        .is_some_and(|lag| lag <= 3);
                if new != expected && !retained {
                    return false;
                }
            } else if new.request < old.request
                || new.generation < old.generation
                || new.cursor < old.cursor
                || new.created < old.created
                || new.renewed < old.renewed && !(self.ms147() && new.generation > old.generation)
                || kind == "delivery"
                    && old.transition(new.action, upper, b.ms, false) != Some(new)
                    && !(self.ms147() && old.transition(new.action, upper, b.ms, true) == Some(new))
            {
                return false;
            }
        }
        true
    }
}

impl Slot {
    fn transition(
        mut self,
        action: Action,
        upper: Position,
        ms: u64,
        immutable: bool,
    ) -> Option<Self> {
        let active = self.live() && (immutable || !self.expired(ms));
        match action {
            Action::Register | Action::Acquire
                if (action == Action::Acquire && immutable
                    || action == Action::Register && !active)
                    && (self.generation.0 == 0 || ms.checked_sub(self.created)? >= 5000) =>
            {
                self.generation.0 = self.generation.0.checked_add(1)?;
                self.created = ms;
                if action == Action::Acquire {
                    self.renewed = 0;
                }
                self.cursor = upper;
                self.selected = upper;
                self.acknowledged = false;
                self.status = Status::Snapshot;
            }
            Action::Ack if active => {
                if self.status == Status::Tail {
                    self.cursor.0 = self.cursor.0.checked_add(1)?;
                    if self.cursor > upper {
                        return None;
                    }
                }
                self.acknowledged = true;
                self.status = Status::Tail;
            }
            Action::Renew
                if !immutable
                    && active
                    && (self.renewed == 0 || ms.checked_sub(self.renewed)? >= 5000) =>
            {
                self.renewed = ms
            }
            Action::Cancel if active => self.status = Status::Cancelled,
            _ => return None,
        }
        self.request.0 = self.request.0.checked_add(1)?;
        self.action = action;
        Some(self)
    }
}

#[cfg(test)]
mod tests;

impl Version {
    fn validate(&self, target: Target) -> Outcome<()> {
        if self.delivery_sequence.0 == 0
            || self.cut <= self.parent
            || self.logical.0 == 0
            || self.physical < self.logical
            || !(1..=2).contains(&self.mapping)
            || target != Target::View
                && (self.physical.0 != 1 || (self.parent.0 == 0) != (self.delivery_sequence.0 == 1))
            || to_vec(self)?.len() > 8192
        {
            return Err("invalid delivery version".into());
        }
        self.rows.validate(target)
    }
}
