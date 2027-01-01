//! Fixed object ids within the one tenant/database of this installation.
//! Persist the SELECT bitmap and revision. Resolve references only at bootstrap.
use super::*;
use crate::native::identity::{ApplicationIdentity, AuthenticatedPrincipal};
use rock_meta::{CatalogGrant, CatalogPrivilege, ViewId};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Grant {
    pub(super) revision: u64,
    mask: u8,
}

impl Target {
    fn members(self) -> &'static [ViewId] {
        match self {
            Self::Sales => &[ViewId([1; 16])],
            Self::Group => &[ViewId([2; 16]), ViewId([3; 16])],
            Self::View => &[ViewId([4; 16])],
        }
    }
    fn full(self) -> u8 {
        if self == Self::Group { 3 } else { 1 }
    }
}

impl Grant {
    pub(super) fn validate(self, target: Target, live: bool) -> bool {
        self.mask <= target.full()
            && (self.revision > 0 || self.mask == 0)
            && (!live || self.mask == target.full())
    }
    pub(super) fn follows(self, old: Self) -> bool {
        self.revision > old.revision || self == old
    }
}

impl State {
    pub(in crate::native) fn authorized(
        &self,
        identities: &ApplicationIdentity,
        actor: &AuthenticatedPrincipal,
    ) -> bool {
        let Some(d) = &self.delivery else {
            return false;
        };
        let slot = usize::from(actor.id().slot());
        let grant = d.grants[slot];
        let name = &identities.catalog_principals()[slot].name;
        let members = d.target.members();
        let grants: Vec<_> = members
            .iter()
            .enumerate()
            .filter(|(i, _)| grant.mask & (1 << i) != 0)
            .map(|(_, v)| CatalogGrant {
                principal: name.clone(),
                schema_id: crate::SCHEMA_ID,
                view_id: *v,
                privilege: CatalogPrivilege::Select,
            })
            .collect();
        members
            .iter()
            .all(|view| identities.has_select(actor, &grants, crate::SCHEMA_ID, *view))
    }

    pub(super) fn grant_request(&mut self, cmd: &str, ms: u64) -> Outcome<(Value, bool)> {
        let invalid = || Ok((json!({"error":"invalid grant"}), false));
        let mut fields = cmd.split(' ');
        let (Some("grant"), Some(slot), Some(revision), Some(mask), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return invalid();
        };
        let (Ok(i), Ok(revision), Ok(mask)) = (
            slot.parse::<usize>(),
            revision.parse::<u64>(),
            mask.parse::<u8>(),
        ) else {
            return invalid();
        };
        let pending = self.pending();
        let keep_receipts = self.ms147();
        let d = self.delivery.as_mut().ok_or("missing delivery")?;
        if ms < d.ms {
            return Err("delivery clock regression".into());
        }
        let Some(&old) = d.grants.get(i) else {
            return invalid();
        };
        let next = Grant { revision, mask };
        if revision == 0 || !next.validate(d.target, false) {
            return invalid();
        }
        let done = json!({"status":"granted","revision":revision});
        if next == old {
            return Ok((done, false));
        }
        if old.revision.checked_add(1) != Some(revision) {
            return invalid();
        }
        if pending {
            return Ok((json!({"status":"pending","terminal":true}), false));
        }
        d.grants[i] = next;
        if d.slots[i].generation.0 > 0 {
            d.slots[i].status = Status::Revoked;
        }
        d.revision = d
            .revision
            .checked_add(1)
            .ok_or("delivery revision overflow")?;
        d.trim(
            ms,
            d.history
                .last()
                .map_or(Position(0), |v| v.delivery_sequence),
            keep_receipts,
        )?;
        Ok((done, true))
    }
}
