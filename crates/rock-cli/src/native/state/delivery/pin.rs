//! Independent repeatable read. The copied version survives suffix trimming.
//! A release receipt or expired id remains until the next selection.
use super::*;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
struct PinId(u64);

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pin {
    id: PinId,
    created: u64,
    releases: u64,
    released: bool,
    copy: Option<Version>,
}

impl Pin {
    fn expired(&self, ms: u64) -> bool {
        ms.checked_sub(self.created)
            .is_none_or(|age| age >= 120_000)
    }

    pub(super) fn trim(&mut self, ms: u64) {
        if self.expired(ms) {
            self.copy = None;
        }
    }

    pub(super) fn validate(&self, d: &Delivery) -> Outcome<u64> {
        if self.id.0 == 0 {
            return if self == &Self::default() {
                Ok(0)
            } else {
                Err("invalid empty pin".into())
            };
        }
        if self.created > d.ms
            || self.releases > self.id.0
            || self.released && self.releases == 0
            || !self.released && self.releases == self.id.0
            || self.copy.is_some() != (!self.released && !self.expired(d.ms))
        {
            return Err("invalid read pin".into());
        }
        if let Some(v) = &self.copy {
            let head = d.head()?;
            v.validate(d.target)?;
            if v.delivery_sequence > head.delivery_sequence
                || (v.delivery_sequence < head.delivery_sequence && v.cut >= head.cut)
                || d.find(v.delivery_sequence)
                    .is_ok_and(|w| v.logical == w.logical && v != w)
            {
                return Err("inconsistent read pin".into());
            }
        }
        self.id
            .0
            .checked_add(self.releases)
            .ok_or_else(|| "pin revision overflow".into())
    }

    pub(super) fn follows(&self, a: &Delivery, b: &Delivery, gap: bool) -> bool {
        let old = &a.pin;
        if self.id == old.id {
            if self.created != old.created {
                return false;
            }
            if self.released != old.released {
                return self.released
                    && old.copy.is_some()
                    && (gap || !old.expired(b.ms))
                    && old.releases.checked_add(1) == Some(self.releases);
            }
            return self.releases == old.releases
                && (self.copy == old.copy || old.expired(b.ms) && self.copy.is_none());
        }
        if gap {
            return self.id.0 > old.id.0
                && self.created >= a.ms
                && self.releases >= old.releases
                && self.copy.as_ref().is_none_or(|v| {
                    a.history.last().is_none_or(|w| {
                        v.logical >= w.logical
                            && (v.delivery_sequence > w.delivery_sequence
                                || v == w
                                || (v.logical > w.logical
                                    && v.delivery_sequence == w.delivery_sequence
                                    && v.cut == w.cut))
                    })
                });
        }
        (old.copy.is_none() || old.expired(b.ms))
            && !self.released
            && old.id.0.checked_add(1) == Some(self.id.0)
            && old.releases == self.releases
            && self.created == b.ms
            && self.copy.as_ref() == a.head().ok()
    }
}

impl State {
    // Cold administrative inspection must distinguish a healthy view with
    // missing subscriber or read protection from a complete recovered head.
    pub(in crate::native) fn inspect_protection(&self, reply: &mut Value, ms: u64) -> Outcome<()> {
        if !self.pin_release_valid(ms)? {
            return Ok(());
        }
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        let mut acknowledged = [None; 3];
        for (cut, slot) in acknowledged.iter_mut().zip(d.slots) {
            if slot.live() && slot.acknowledged && (self.ms147() || !slot.expired(ms)) {
                *cut = Some(d.find(slot.cursor)?.cut);
            }
        }
        reply["protection"] = json!({
            "pin_cut":d.pin.copy.as_ref().ok_or("missing protected result")?.cut,
            "cuts":d.history.iter().map(|v| v.cut).collect::<Vec<_>>(),
            "acknowledged":acknowledged,
        });
        Ok(())
    }

    pub(in crate::native) fn pin_release_valid(&self, ms: u64) -> Outcome<bool> {
        let d = self.delivery.as_ref().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        Ok(d.pin.copy.is_some() && !d.pin.expired(ms))
    }

    pub(super) fn pin_request(&mut self, op: &str, arg: &str, ms: u64) -> Outcome<(Value, bool)> {
        let refuse = |e: &str| Ok((json!({"error":e}), false));
        let Ok(n) = arg.parse::<u64>() else {
            return refuse("invalid pin");
        };
        let sealed = self.target_sealed();
        let keep_receipts = self.ms147();
        let d = self.delivery.as_mut().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let mut changed = false;
        let upper = d
            .history
            .last()
            .map_or(Position(0), |v| v.delivery_sequence);
        if n == 0 {
            return refuse("invalid pin");
        }
        if op == "protect" && d.pin.id.0.checked_add(1) == Some(n) {
            if sealed {
                return refuse("inactive");
            }
            if d.pin.copy.is_some() && !d.pin.expired(ms) {
                return refuse("pin capacity");
            }
            d.pin = Pin {
                id: PinId(n),
                created: ms,
                releases: d.pin.releases,
                released: false,
                copy: Some(d.head()?.clone()),
            };
            changed = true;
        } else if d.pin.id != PinId(n)
            || d.pin.released && op != "release"
            || !d.pin.released && d.pin.expired(ms)
        {
            return refuse("RS_SNAPSHOT_EXPIRED");
        } else if op == "release" && !d.pin.released {
            d.pin.releases = d.pin.releases.checked_add(1).ok_or("release overflow")?;
            d.pin.released = true;
            d.pin.copy = None;
            changed = true;
        }
        if changed {
            d.revision = d
                .revision
                .checked_add(1)
                .ok_or("delivery revision overflow")?;
            d.trim(ms, upper, keep_receipts)?;
        }
        if op == "release" {
            return Ok((json!({"status":"released","id":n}), changed));
        }
        let v = d.pin.copy.as_ref().ok_or("missing protected result")?;
        let mut response = json!({"status":"protected","id":n,"cut":v.cut,"rows":v.rows.read()?});
        if d.target == Target::View {
            response["logical"] = json!(v.logical);
            response["physical"] = json!(v.physical);
            response["sequence"] = json!(v.delivery_sequence);
            response["xid"] = json!(v.xid);
            response["mapping"] = json!(v.mapping);
        }
        Ok((response, changed))
    }
}
