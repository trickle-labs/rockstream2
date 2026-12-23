//! MS-140 application authentication for the three fixed local principals.
use super::Outcome;
use ring::constant_time::verify_slices_are_equal;
use rock_meta::{
    CatalogGrant, CatalogPrincipal, CatalogPrivilege, SchemaId, SecretReference, ViewId,
};
use std::fmt;

const PRINCIPAL_NAMES: [&str; 3] = ["ms140_app_0", "ms140_app_1", "ms140_app_2"];
const REFERENCE_VARIABLES: [&str; 3] = [
    "ROCKSTREAM_NATIVE_PRINCIPAL_0",
    "ROCKSTREAM_NATIVE_PRINCIPAL_1",
    "ROCKSTREAM_NATIVE_PRINCIPAL_2",
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PrincipalId {
    P0,
    P1,
    P2,
}

impl PrincipalId {
    pub(super) const fn slot(self) -> u8 {
        match self {
            Self::P0 => 0,
            Self::P1 => 1,
            Self::P2 => 2,
        }
    }

    const fn index(self) -> usize {
        self.slot() as usize
    }
}

impl TryFrom<u8> for PrincipalId {
    type Error = ();

    fn try_from(slot: u8) -> Result<Self, Self::Error> {
        match slot {
            0 => Ok(Self::P0),
            1 => Ok(Self::P1),
            2 => Ok(Self::P2),
            _ => Err(()),
        }
    }
}

/// Issued only after the selected slot's configured credential matches.
pub(super) struct AuthenticatedPrincipal(PrincipalId);

impl AuthenticatedPrincipal {
    pub(super) const fn id(&self) -> PrincipalId {
        self.0
    }
}

struct Entry {
    principal: CatalogPrincipal,
    credential: Vec<u8>,
}

/// Resolves external credentials once, then authenticates each application request.
pub(super) struct ApplicationIdentity {
    entries: [Entry; 3],
}

impl fmt::Debug for ApplicationIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApplicationIdentity([redacted])")
    }
}

impl ApplicationIdentity {
    pub(super) fn load() -> Outcome<Self> {
        let mut principals = Vec::with_capacity(3);
        let mut credentials = Vec::with_capacity(3);
        for (name, variable) in PRINCIPAL_NAMES.into_iter().zip(REFERENCE_VARIABLES) {
            let reference = std::env::var(variable)
                .map_err(|_| "invalid application identity configuration")?;
            if !reference.starts_with("file:/") {
                return Err("invalid application identity configuration".into());
            }
            let secret_reference = SecretReference::new(reference)
                .map_err(|_| "invalid application identity configuration")?;
            let credential = crate::load_secret_reference(&secret_reference)
                .map_err(|_| "invalid application identity configuration")?;
            principals.push(CatalogPrincipal {
                name: name.to_owned(),
                secret_reference,
            });
            credentials.push(credential);
        }
        let principals: [CatalogPrincipal; 3] = principals
            .try_into()
            .map_err(|_| "invalid application identity configuration")?;
        let credentials: [Vec<u8>; 3] = credentials
            .try_into()
            .map_err(|_| "invalid application identity configuration")?;
        Self::from_parts(principals, credentials)
    }

    pub(super) fn catalog_principals(&self) -> [CatalogPrincipal; 3] {
        std::array::from_fn(|index| self.entries[index].principal.clone())
    }

    pub(super) fn authenticate(
        &self,
        untrusted_slot: u8,
        credential: &[u8],
    ) -> Option<AuthenticatedPrincipal> {
        let id = PrincipalId::try_from(untrusted_slot).ok()?;
        let expected = &self.entries[id.index()].credential;
        if !(12..=1024).contains(&credential.len())
            || verify_slices_are_equal(expected, credential).is_err()
        {
            return None;
        }
        Some(AuthenticatedPrincipal(id))
    }

    pub(super) fn name(&self, principal: &AuthenticatedPrincipal) -> &str {
        &self.entries[principal.id().index()].principal.name
    }

    /// Checks one current catalog object grant; callers must re-read the durable grant revision.
    pub(super) fn has_select(
        &self,
        principal: &AuthenticatedPrincipal,
        grants: &[CatalogGrant],
        schema_id: SchemaId,
        view_id: ViewId,
    ) -> bool {
        let name = self.name(principal);
        grants.iter().any(|grant| {
            grant.principal == name
                && grant.schema_id == schema_id
                && grant.view_id == view_id
                && grant.privilege == CatalogPrivilege::Select
        })
    }

    fn from_parts(principals: [CatalogPrincipal; 3], credentials: [Vec<u8>; 3]) -> Outcome<Self> {
        let mut entries = Vec::with_capacity(3);
        for (index, (principal, credential)) in principals.into_iter().zip(credentials).enumerate()
        {
            if principal.name != PRINCIPAL_NAMES[index]
                || !principal.secret_reference.as_str().starts_with("file:/")
            {
                return Err("invalid application identity configuration".into());
            }
            let credential = crate::validate_password(credential)
                .map_err(|_| "invalid application identity configuration")?;
            if entries.iter().any(|entry: &Entry| {
                entry.principal.secret_reference == principal.secret_reference
                    || verify_slices_are_equal(&entry.credential, &credential).is_ok()
            }) {
                return Err("invalid application identity configuration".into());
            }
            entries.push(Entry {
                principal,
                credential,
            });
        }
        let entries: [Entry; 3] = entries
            .try_into()
            .map_err(|_| "invalid application identity configuration")?;
        Ok(Self { entries })
    }
}

#[cfg(test)]
mod tests;
