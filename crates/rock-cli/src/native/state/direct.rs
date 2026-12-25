//! MS-140 direct input identities share the selected head and data commit.
use super::{Change, Engine, Outcome, Row, SourceEnd, State};
use crate::native::Tx;
use ring::digest;
use serde::{Deserialize, Serialize};
use slatedb::WriteBatch;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Direct {
    installation: String,
    generation: u64,
    generation_floor: u64,
    request_floor: u64,
    last: Option<Receipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native) struct Receipt {
    pub sequence: u64,
    pub digest: [u8; 32],
    pub parent: SourceEnd,
    pub cut: SourceEnd,
    pub xid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(in crate::native) enum Table {
    Customers,
    Orders,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
pub(in crate::native) enum Mutation {
    Insert {
        table: Table,
        id: i64,
        #[serde(default)]
        region: Option<String>,
        #[serde(default)]
        customer_id: Option<i64>,
        #[serde(default)]
        amount: Option<i64>,
    },
    Update {
        table: Table,
        id: i64,
        #[serde(default)]
        region: Option<String>,
        #[serde(default)]
        customer_id: Option<i64>,
        #[serde(default)]
        amount: Option<i64>,
    },
    Delete {
        table: Table,
        id: i64,
    },
}

#[derive(Clone)]
pub(in crate::native) struct Prepared {
    generation: u64,
    bytes: usize,
    receipt: Receipt,
    changes: Vec<Change>,
}

pub(in crate::native) enum Check {
    Reject(&'static str),
    Replay(Receipt),
    Apply(Prepared),
}

pub(in crate::native) enum Applied {
    Commit(WriteBatch, Receipt),
}

fn image(mutation: &Mutation) -> Result<([u8; 9], Option<Row>), &'static str> {
    match mutation {
        Mutation::Insert {
            table,
            id,
            region,
            customer_id,
            amount,
        }
        | Mutation::Update {
            table,
            id,
            region,
            customer_id,
            amount,
        } => {
            let row = match table {
                Table::Customers
                    if region.is_some() && customer_id.is_none() && amount.is_none() =>
                {
                    Row::C(*id, region.as_ref().ok_or("missing region")?.clone())
                }
                Table::Orders if region.is_none() && customer_id.is_some() && amount.is_some() => {
                    Row::O(
                        *id,
                        customer_id.ok_or("missing customer")?,
                        amount.ok_or("missing amount")?,
                    )
                }
                _ => return Err("invalid direct row"),
            };
            row.validate().map_err(|_| "invalid direct row")?;
            Ok((row.key(), Some(row)))
        }
        Mutation::Delete { table, id } => {
            let mut key = [match table {
                Table::Customers => b'C',
                Table::Orders => b'O',
            }; 9];
            key[1..].copy_from_slice(&id.to_be_bytes());
            Ok((key, None))
        }
    }
}

// Four 16 KiB passes cover checking and copying 32 bounded images,
// canonical encoding and hashing. Scratch fits the 1 MiB codec reservation.
pub(in crate::native) const RECEIPT_WORK: usize = 4 * (16 << 10);

fn receipt_digest(changes: &[Change]) -> Outcome<[u8; 32]> {
    let mutations = changes
        .iter()
        .map(|change| {
            if change.note.is_some() {
                return Err("invalid direct receipt".into());
            }
            for row in change.old.iter().chain(&change.new) {
                row.validate()?;
            }
            let mutation = match (&change.old, &change.new) {
                (None, Some(Row::C(id, region))) => Mutation::Insert {
                    table: Table::Customers,
                    id: *id,
                    region: Some(region.clone()),
                    customer_id: None,
                    amount: None,
                },
                (Some(Row::C(old_id, _)), Some(Row::C(id, region))) if old_id == id => {
                    Mutation::Update {
                        table: Table::Customers,
                        id: *id,
                        region: Some(region.clone()),
                        customer_id: None,
                        amount: None,
                    }
                }
                (Some(Row::C(id, _)), None) => Mutation::Delete {
                    table: Table::Customers,
                    id: *id,
                },
                (None, Some(Row::O(id, customer_id, amount))) => Mutation::Insert {
                    table: Table::Orders,
                    id: *id,
                    region: None,
                    customer_id: Some(*customer_id),
                    amount: Some(*amount),
                },
                (Some(Row::O(old_id, _, _)), Some(Row::O(id, customer_id, amount)))
                    if old_id == id =>
                {
                    Mutation::Update {
                        table: Table::Orders,
                        id: *id,
                        region: None,
                        customer_id: Some(*customer_id),
                        amount: Some(*amount),
                    }
                }
                (Some(Row::O(id, _, _)), None) => Mutation::Delete {
                    table: Table::Orders,
                    id: *id,
                },
                _ => return Err("invalid direct receipt".into()),
            };
            Ok(mutation)
        })
        .collect::<Outcome<Vec<_>>>()?;
    mutation_digest(&mutations)
}

pub(in crate::native) fn mutation_digest(mutations: &[Mutation]) -> Outcome<[u8; 32]> {
    let canonical = serde_json::to_vec(mutations)?;
    if canonical.len() > 16 * 1024 {
        return Err("direct transaction capacity".into());
    }
    Ok(digest::digest(&digest::SHA256, &canonical)
        .as_ref()
        .try_into()?)
}

fn normalize(
    images: &BTreeMap<[u8; 9], Row>,
    mutations: &[Mutation],
) -> Result<Vec<Change>, &'static str> {
    if mutations.is_empty() || mutations.len() > super::MAX_TX_CHANGES {
        return Err("invalid direct transaction");
    }
    let mut staged = BTreeMap::<[u8; 9], Option<Row>>::new();
    let mut changes = Vec::with_capacity(mutations.len());
    for mutation in mutations {
        let (key, new) = image(mutation)?;
        let old = staged
            .get(&key)
            .cloned()
            .unwrap_or_else(|| images.get(&key).cloned());
        match mutation {
            Mutation::Insert { .. } if old.is_some() => return Err("duplicate key"),
            Mutation::Update { .. } if old.is_none() => return Err("missing key"),
            Mutation::Delete { .. } if old.is_none() => return Err("missing key"),
            _ => (),
        }
        staged.insert(key, new.clone());
        changes.push(Change {
            old,
            new,
            note: None,
        });
    }
    Ok(changes)
}

impl State {
    pub(in crate::native) fn init_direct(&mut self, installation: &str) -> Outcome<()> {
        if self.direct.is_some()
            || !self.delivering()
            || self.sequence.0 != 0
            || installation.is_empty()
            || installation.len() > 63
        {
            return Err("invalid direct installation".into());
        }
        self.binding = Some(super::replacement::Binding::direct(
            &self.source,
            installation,
            self.format()?,
        )?);
        self.direct = Some(Direct {
            installation: installation.to_owned(),
            generation: 1,
            generation_floor: 1,
            request_floor: 0,
            last: None,
        });
        Ok(())
    }

    pub(in crate::native) fn direct_mode(&self) -> bool {
        self.direct.is_some()
    }

    pub(in crate::native) fn direct_installation(&self) -> Option<&str> {
        self.direct.as_ref().map(|d| d.installation.as_str())
    }

    pub(in crate::native) fn direct_generation(&self) -> Outcome<u64> {
        Ok(self
            .direct
            .as_ref()
            .ok_or("missing direct installation")?
            .generation)
    }

    pub(in crate::native) fn direct_floor(&self) -> Outcome<u64> {
        Ok(self
            .direct
            .as_ref()
            .ok_or("missing direct installation")?
            .request_floor)
    }

    pub(in crate::native) fn direct_receipt(&self) -> Option<&Receipt> {
        self.direct.as_ref().and_then(|d| d.last.as_ref())
    }

    pub(in crate::native) fn check_direct(
        &self,
        generation: u64,
        sequence: u64,
        digest: [u8; 32],
        bytes: usize,
        mutations: &[Mutation],
    ) -> Outcome<Check> {
        let Some(direct) = &self.direct else {
            return Err("missing direct installation".into());
        };
        if generation != 1 || direct.generation != 1 {
            return Ok(Check::Reject("invalid generation"));
        }
        if bytes > 16 * 1024 {
            return Ok(Check::Reject("direct transaction capacity"));
        }
        if sequence == 0 {
            return Ok(Check::Reject("invalid request sequence"));
        }
        if let Some(last) = &direct.last
            && sequence == last.sequence
        {
            return Ok(if digest == last.digest {
                Check::Replay(last.clone())
            } else {
                Check::Reject("conflicting identity")
            });
        }
        if sequence <= direct.request_floor {
            return Ok(Check::Reject("RS_IDEMPOTENCY_EXPIRED"));
        }
        if direct.request_floor.checked_add(1) != Some(sequence) {
            return Ok(Check::Reject("invalid request sequence"));
        }
        let changes = match normalize(&self.images, mutations) {
            Ok(changes) => changes,
            Err(_) => return Ok(Check::Reject("invalid transaction")),
        };
        let parent = self.cut;
        let cut = SourceEnd(parent.0.checked_add(1).ok_or("direct cut exhausted")?);
        Ok(Check::Apply(Prepared {
            generation,
            bytes,
            receipt: Receipt {
                sequence,
                digest,
                parent,
                cut,
                xid: 1,
            },
            changes,
        }))
    }

    pub(in crate::native) fn apply_direct(
        &mut self,
        engine: &mut Engine<'_>,
        prepared: Prepared,
    ) -> Outcome<Applied> {
        let installation = {
            let direct = self.direct.as_mut().ok_or("missing direct installation")?;
            if direct.generation != prepared.generation
                || direct.request_floor.checked_add(1) != Some(prepared.receipt.sequence)
                || self.cut != prepared.receipt.parent
            {
                return Err("stale direct request".into());
            }
            direct.request_floor = prepared.receipt.sequence;
            direct.last = Some(prepared.receipt.clone());
            direct.installation.clone()
        };
        let tx = Tx {
            xid: prepared.receipt.xid,
            lsn: prepared.receipt.cut,
            bytes: prepared.bytes,
            changes: prepared.changes,
        };
        let batch = self.apply_inner(engine, &tx, None)?;
        self.validate_direct(&installation)?;
        Ok(Applied::Commit(batch, prepared.receipt))
    }

    pub(in crate::native) fn validate_direct(&self, installation: &str) -> Outcome<()> {
        let d = self.direct.as_ref().ok_or("missing direct installation")?;
        let source = crate::native::direct::source_identity(installation, self.format()?);
        if d.installation != installation
            || !(3..=56).contains(&installation.len())
            || installation.starts_with('-')
            || installation.ends_with('-')
            || !installation
                .bytes()
                .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
            || d.generation != 1
            || d.generation_floor != 1
            || d.request_floor.checked_add(1) != Some(self.sequence.0)
            || self.binding_source() != Some(source.as_str())
            || !self.source.is_empty() && self.source != source
            || self.application_query().is_none()
            || self.sequence.0 == 0
        {
            return Err("invalid direct binding".into());
        }
        match (&d.last, d.request_floor) {
            (None, 0)
                if self.sequence.0 == 1
                    && self.cut.0 == 1
                    && self.receipt.1 == 0
                    && self.receipt.2.is_empty() => {}
            (Some(last), floor)
                if floor == last.sequence
                    && last.sequence > 0
                    && last.sequence.checked_add(1) == Some(last.cut.0)
                    && last.parent.0.checked_add(1) == Some(last.cut.0)
                    && last.cut.0 == self.sequence.0
                    && last.cut == self.cut
                    && last.xid == 1
                    && last.xid == self.receipt.1
                    && last.digest == receipt_digest(&self.receipt.2)?
                    && !self.receipt.2.is_empty() => {}
            _ => return Err("invalid direct receipt".into()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_floor_replays_only_the_latest_exact_request() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut state = State::new_overlap("direct-ms140:test:1".into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Left);
        state.init_delivery("test")?;
        state.init_direct("test")?;
        state.cut = SourceEnd(1);
        state.sequence.0 = 1;
        state.receipt = (SourceEnd(1), 0, Vec::new());
        state.validate_direct("test")?;
        let owner = crate::native::recovery_tail::owner_value(
            "ms140-v2/direct-test",
            2,
            crate::native::recovery_tail::Continuation::Normal,
            0,
        );
        state.restore_binding(Some(owner.as_bytes()))?;
        let mutation = Mutation::Insert {
            table: Table::Customers,
            id: 1,
            region: Some("North".into()),
            customer_id: None,
            amount: None,
        };
        let digest: [u8; 32] = ring::digest::digest(
            &ring::digest::SHA256,
            &serde_json::to_vec(std::slice::from_ref(&mutation))?,
        )
        .as_ref()
        .try_into()?;
        let prepared =
            match state.check_direct(1, 1, digest, 128, std::slice::from_ref(&mutation))? {
                Check::Apply(prepared) => prepared,
                _ => panic!("first direct request must be admitted"),
            };
        assert_eq!(prepared.receipt.parent, SourceEnd(1));
        assert_eq!(prepared.receipt.cut, SourceEnd(2));
        {
            let direct = state.direct.as_mut().ok_or("missing direct state")?;
            direct.request_floor = 1;
            direct.last = Some(prepared.receipt.clone());
        }
        assert!(matches!(
            state.check_direct(1, 1, digest, 128, std::slice::from_ref(&mutation))?,
            Check::Replay(_)
        ));
        assert!(matches!(
            state.check_direct(1, 1, [0; 32], 128, std::slice::from_ref(&mutation))?,
            Check::Reject("conflicting identity")
        ));
        assert!(matches!(
            state.check_direct(1, 3, digest, 128, std::slice::from_ref(&mutation))?,
            Check::Reject("invalid request sequence")
        ));
        assert!(matches!(
            state.check_direct(1, 0, digest, 128, std::slice::from_ref(&mutation))?,
            Check::Reject("invalid request sequence")
        ));
        {
            let direct = state.direct.as_mut().ok_or("missing direct state")?;
            direct.request_floor = 2;
            let mut previous = prepared.receipt.clone();
            previous.sequence = 2;
            previous.parent = SourceEnd(2);
            previous.cut = SourceEnd(3);
            direct.last = Some(previous);
        }
        assert!(matches!(
            state.check_direct(1, 1, digest, 128, std::slice::from_ref(&mutation))?,
            Check::Reject("RS_IDEMPOTENCY_EXPIRED")
        ));
        assert!(matches!(
            state.check_direct(1, 2, digest, 16 * 1024 + 1, std::slice::from_ref(&mutation))?,
            Check::Reject("direct transaction capacity")
        ));
        assert!(matches!(
            state.check_direct(2, 2, digest, 128, std::slice::from_ref(&mutation))?,
            Check::Reject("invalid generation")
        ));
        Ok(())
    }

    #[test]
    fn direct_apply_updates_shared_results_and_recovers_the_full_receipt() -> Outcome<()> {
        crate::native::subscription::test_key();
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: rock_engine::JoinCountEngine::new(&plan, crate::native::DELIVERY_LIMITS)
                .map_err(|_| "direct engine")?,
            filtered: Some(
                rock_engine::JoinCountEngine::new(&plan, crate::native::DELIVERY_LIMITS)
                    .map_err(|_| "direct filtered engine")?,
            ),
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new_overlap("direct-ms140:test:1".into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Left);
        state.init_delivery("test")?;
        state.init_direct("test")?;
        state.apply(
            &mut engine,
            &Tx {
                xid: 0,
                lsn: SourceEnd(1),
                bytes: 0,
                changes: vec![],
            },
        )?;
        let mutations = vec![
            Mutation::Insert {
                table: Table::Customers,
                id: 1,
                region: Some("North".into()),
                customer_id: None,
                amount: None,
            },
            Mutation::Insert {
                table: Table::Orders,
                id: 10,
                region: None,
                customer_id: Some(1),
                amount: Some(100),
            },
        ];
        let canonical = serde_json::to_vec(&mutations)?;
        let digest: [u8; 32] = ring::digest::digest(&ring::digest::SHA256, &canonical)
            .as_ref()
            .try_into()?;
        let prepared = match state.check_direct(1, 1, digest, canonical.len(), &mutations)? {
            Check::Apply(prepared) => prepared,
            _ => panic!("direct transaction must be admitted"),
        };
        let mut pin = crate::native::Pin::None;
        let before = state.read("sales");
        assert_eq!(pin.read(&state, "begin")["ok"], true);
        let r3_failed = state.r3_failed();
        let Applied::Commit(batch, receipt) = state.apply_direct(&mut engine, prepared)?;
        pin.after_publication(&state, r3_failed);
        assert_eq!(pin.read(&state, "sales"), before);
        assert!(!batch.is_empty());
        assert_eq!(receipt.parent, SourceEnd(1));
        assert_eq!(receipt.cut, SourceEnd(2));
        assert_eq!(state.read("sales")["rows"][0][0], "North");
        assert_eq!(state.direct_floor()?, 1);

        let encoded = state.encode_head()?;
        let (mut recovered, sizes): (State, [usize; 3]) = serde_json::from_slice(&encoded)?;
        recovered.verify_seal(sizes)?;
        recovered.source = "direct-ms140:test:1".into();
        let owner = crate::native::recovery_tail::owner_value(
            "ms140-v2/direct-test",
            2,
            crate::native::recovery_tail::Continuation::Normal,
            0,
        );
        recovered.restore_binding(Some(owner.as_bytes()))?;
        recovered.validate_boundary()?;
        recovered.validate_direct("test")?;
        recovered.validate_recovered_head(sizes)?;
        Ok(())
    }

    #[test]
    fn direct_mutations_require_exact_typed_rows_and_existing_old_images()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut images = BTreeMap::new();
        let customer = Mutation::Insert {
            table: Table::Customers,
            id: 1,
            region: Some("North".into()),
            customer_id: None,
            amount: None,
        };
        let order = Mutation::Insert {
            table: Table::Orders,
            id: 10,
            region: None,
            customer_id: Some(1),
            amount: Some(100),
        };
        let inserted = normalize(&images, &[customer.clone(), order.clone()])?;
        assert_eq!(inserted.len(), 2);
        assert!(inserted.iter().all(|c| c.old.is_none()));
        for change in &inserted {
            images.insert(
                change.new.as_ref().unwrap().key(),
                change.new.clone().unwrap(),
            );
        }
        let update = Mutation::Update {
            table: Table::Orders,
            id: 10,
            region: None,
            customer_id: Some(1),
            amount: Some(250),
        };
        let changes = normalize(&images, std::slice::from_ref(&update))?;
        assert_eq!(changes[0].old, Some(Row::O(10, 1, 100)));
        assert_eq!(changes[0].new, Some(Row::O(10, 1, 250)));
        let delete = Mutation::Delete {
            table: Table::Orders,
            id: 10,
        };
        assert_eq!(
            normalize(&images, &[delete])?[0].old,
            Some(Row::O(10, 1, 100))
        );
        assert!(
            normalize(
                &images,
                &[Mutation::Delete {
                    table: Table::Orders,
                    id: 99
                }]
            )
            .is_err()
        );
        assert!(
            normalize(
                &images,
                &[Mutation::Insert {
                    table: Table::Customers,
                    id: 1,
                    region: Some("West".into()),
                    customer_id: None,
                    amount: None,
                }]
            )
            .is_err()
        );
        Ok(())
    }

    fn direct_state_with_receipt() -> Outcome<State> {
        let mutations = vec![
            Mutation::Insert {
                table: Table::Customers,
                id: 1,
                region: Some("North".into()),
                customer_id: None,
                amount: None,
            },
            Mutation::Insert {
                table: Table::Orders,
                id: 10,
                region: None,
                customer_id: Some(1),
                amount: Some(100),
            },
            Mutation::Update {
                table: Table::Orders,
                id: 10,
                region: None,
                customer_id: Some(1),
                amount: Some(250),
            },
            Mutation::Delete {
                table: Table::Orders,
                id: 10,
            },
        ];
        let changes = normalize(&BTreeMap::new(), &mutations)?;
        let canonical = serde_json::to_vec(&mutations)?;
        let digest: [u8; 32] = ring::digest::digest(&ring::digest::SHA256, &canonical)
            .as_ref()
            .try_into()?;
        let mut state = State::new_overlap("direct-ms140:test:1".into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Left);
        state.init_delivery("test")?;
        state.init_direct("test")?;
        state.cut = SourceEnd(2);
        state.sequence.0 = 2;
        state.receipt = (SourceEnd(2), 1, changes);
        let direct = state.direct.as_mut().ok_or("missing direct installation")?;
        direct.request_floor = 1;
        direct.last = Some(Receipt {
            sequence: 1,
            digest,
            parent: SourceEnd(1),
            cut: SourceEnd(2),
            xid: 1,
        });
        Ok(state)
    }

    fn validate_sealed_direct(state: State) -> Outcome<()> {
        let encoded = state.encode_head()?;
        let (mut recovered, sizes): (State, [usize; 3]) = serde_json::from_slice(&encoded)?;
        recovered.verify_seal(sizes)?;
        recovered.validate_direct("test")?;
        recovered.validate_boundary()?;
        Ok(())
    }

    #[test]
    fn direct_recovery_binds_generation_sequence_and_canonical_receipt() -> Outcome<()> {
        crate::native::subscription::test_key();
        validate_sealed_direct(direct_state_with_receipt()?)?;

        let mut wrong = direct_state_with_receipt()?;
        wrong.receipt.1 = 7;
        wrong.direct.as_mut().unwrap().last.as_mut().unwrap().xid = 7;
        assert!(validate_sealed_direct(wrong).is_err());

        let mut wrong = direct_state_with_receipt()?;
        let direct = wrong.direct.as_mut().ok_or("missing direct installation")?;
        direct.generation = 2;
        direct.generation_floor = 2;
        assert!(validate_sealed_direct(wrong).is_err());

        let mut wrong = direct_state_with_receipt()?;
        wrong.sequence.0 = 3;
        assert!(validate_sealed_direct(wrong).is_err());

        let mut wrong = direct_state_with_receipt()?;
        let direct = wrong.direct.as_mut().ok_or("missing direct installation")?;
        let last = direct.last.as_mut().ok_or("missing direct receipt")?;
        last.sequence = 2;
        direct.request_floor = 2;
        wrong.sequence.0 = 3;
        assert!(validate_sealed_direct(wrong).is_err());

        let mut wrong = direct_state_with_receipt()?;
        wrong
            .direct
            .as_mut()
            .and_then(|direct| direct.last.as_mut())
            .ok_or("missing direct receipt")?
            .digest[0] ^= 1;
        assert!(validate_sealed_direct(wrong).is_err());
        Ok(())
    }
}
