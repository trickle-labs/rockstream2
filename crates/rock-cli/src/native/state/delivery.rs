//! The selected sales history is a suffix of complete bags. Slot state
//! protects a position, never a physical SlateDB snapshot.
use super::{Outcome, Sale, SourceEnd, State, bounded_sequence, to_vec};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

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
    #[serde(deserialize_with = "bounded_sequence::<_, Sale, 16>")]
    rows: Vec<Sale>,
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
    Revoke,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    generation: Generation,
    request: RequestId,
    action: Action,
    status: Status,
    selected: Position,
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
    fn trim(&mut self, ms: u64, upper: Position) -> Outcome<()> {
        if ms < self.ms {
            return Err("delivery clock regression".into());
        }
        self.ms = ms;
        self.pin.trim(ms);
        for slot in &mut self.slots {
            if slot.live()
                && (slot.expired(ms)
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
            slots: Default::default(),
            pin: Default::default(),
            history: Vec::with_capacity(4),
        });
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

    pub(in crate::native) fn lag_three(&self, index: usize, ms: u64) -> Outcome<bool> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let slot = d.slots.get(index).ok_or("missing slot")?;
        Ok(slot.live()
            && !slot.expired(ms)
            && d.head()?.delivery_sequence.0.checked_sub(slot.cursor.0) == Some(3))
    }

    pub(in crate::native) fn advance_delivery(&mut self, ms: u64) -> Outcome<()> {
        let d = self.delivery.as_mut().ok_or("missing delivery state")?;
        // At most 16 groups. Each needs a distinct customer and order in 32 images.
        if self.sales.len() > 16 || self.images.len() > 32 {
            return Err("sales history capacity".into());
        }
        let pos = Position(self.sequence.0);
        let parent = d.history.last().map_or(SourceEnd(0), |v| v.cut);
        d.trim(ms, pos)?;
        if d.history.len() >= 4 {
            return Err("retained too many versions".into());
        }
        let v = Version {
            delivery_sequence: pos,
            parent,
            cut: self.cut,
            xid: self.receipt.1,
            rows: self
                .sales
                .iter()
                .map(|(k, (n, c))| (k.clone(), *n, c.clone()))
                .collect(),
        };
        if to_vec(&v)?.len() > 8192 {
            return Err("version capacity".into());
        }
        d.history.push(v);
        let installation = d.installation.clone();
        self.validate_delivery(&installation)
    }

    pub(in crate::native) fn verify_delivery_sales(&self) -> Outcome<()> {
        let d = self.delivery.as_ref().ok_or("missing delivery state")?;
        if self.images.len() > 32
            || !d
                .head()?
                .rows
                .iter()
                .map(|(k, n, c)| (k, *n, c))
                .eq(self.sales.iter().map(|(k, (n, c))| (k, *n, c)))
        {
            return Err("sales history mismatch".into());
        }
        Ok(())
    }
}

impl State {
    pub(in crate::native) fn validate_delivery(&self, installation: &str) -> Outcome<()> {
        let Some(d) = &self.delivery else {
            return Ok(());
        };
        let h = d.head()?;
        if d.installation != installation
            || installation.is_empty()
            || installation.len() > 63
            || h.delivery_sequence.0 != self.sequence.0
            || (h.cut, h.xid) != (self.cut, self.receipt.1)
            || d.history.len() > 4
            || d.history[0].delivery_sequence != d.minimum(h.delivery_sequence)
            || d.history.windows(2).any(|p| {
                p[0].cut != p[1].parent
                    || p[0].delivery_sequence.0.checked_add(1) != Some(p[1].delivery_sequence.0)
            })
        {
            return Err("invalid delivery chain".into());
        }
        for v in &d.history {
            v.validate()?;
        }
        let mut requests = d.pin.validate(d)?;
        for s in d.slots {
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
                || s.created > d.ms
                || s.renewed > d.ms
                || s.selected.0 == 0
                || s.selected > s.cursor
                || s.cursor > h.delivery_sequence
                || s.status == Status::Snapshot && s.selected != s.cursor
                || s.live() && (s.expired(d.ms) || d.find(s.cursor).is_err())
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
        if !b.pin.follows(a, b, kind == "gap")
            || a.installation != b.installation
            || a.ms > b.ms
            || self.binding_source() != prior.binding_source()
            || a.history
                .iter()
                .any(|v| b.find(v.delivery_sequence).is_ok_and(|w| w != v))
        {
            return false;
        }
        let Some(growth) = b.revision.checked_sub(a.revision) else {
            return false;
        };
        if kind == "lifecycle" {
            return a == b;
        }
        let upper = Position(self.sequence.0);
        if kind == "data" && (growth != 0 || !b.head().is_ok_and(|h| h.parent == prior.cut)) {
            return false;
        }
        if kind == "delivery" && (growth != 1 || self.sequence.0 != prior.sequence.0) {
            return false;
        }
        for (old, new) in a.slots.into_iter().zip(b.slots) {
            if old.request == new.request {
                let mut expected = old;
                if old.live()
                    && (old.expired(b.ms)
                        || upper.0.checked_sub(old.cursor.0).is_none_or(|x| x > 3))
                {
                    expected.status = Status::Expired;
                }
                if new != expected {
                    return false;
                }
            } else if new.request < old.request
                || new.generation < old.generation
                || new.cursor < old.cursor
                || old.status == Status::Revoked
                || new.created < old.created
                || new.renewed < old.renewed
                || kind == "delivery" && old.transition(new.action, upper, b.ms) != Some(new)
            {
                return false;
            }
        }
        true
    }
}

impl Slot {
    fn transition(mut self, action: Action, upper: Position, ms: u64) -> Option<Self> {
        let active = self.live() && !self.expired(ms);
        match action {
            Action::Register
                if !active
                    && self.status != Status::Revoked
                    && (self.generation.0 == 0 || ms.checked_sub(self.created)? >= 5000) =>
            {
                self.generation.0 = self.generation.0.checked_add(1)?;
                self.created = ms;
                self.cursor = upper;
                self.selected = upper;
                self.status = Status::Snapshot;
            }
            Action::Ack if active => {
                if self.status == Status::Tail {
                    self.cursor.0 = self.cursor.0.checked_add(1)?;
                    if self.cursor > upper {
                        return None;
                    }
                }
                self.status = Status::Tail;
            }
            Action::Renew
                if active && (self.renewed == 0 || ms.checked_sub(self.renewed)? >= 5000) =>
            {
                self.renewed = ms
            }
            Action::Cancel if active => self.status = Status::Cancelled,
            Action::Revoke if self.live() => self.status = Status::Revoked,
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
    fn validate(&self) -> Outcome<()> {
        if self.delivery_sequence.0 == 0
            || self.cut <= self.parent
            || (self.parent.0 == 0) != (self.delivery_sequence.0 == 1)
            || self.rows.len() > 16
            || self.rows.windows(2).any(|p| p[0].0 >= p[1].0)
            || self.rows.iter().any(|(k, n, c)| {
                k.len() > 32
                    || k.contains('\0')
                    || !(1..=31).contains(n)
                    || c.len() > 40
                    || !c.parse::<i128>().is_ok_and(|x| x.to_string() == *c)
            })
        {
            return Err("invalid delivery rows".into());
        }
        Ok(())
    }
}
