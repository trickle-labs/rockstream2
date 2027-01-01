mod pending;
mod prefix;

use super::*;
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
    UploadPart, local::LocalFileSystem, memory::InMemory,
};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_meta::{
    CatalogViewBinding, ClientGeneration, ClientId, DurableLimits, Fence, InputIdentity,
    InputTransaction, Limits, Outcome, PkChange, PrimaryKey, QuarantineCode, ReadPinId,
    RelationSchema, Scope, Sequence, ViewId, publication_id, snapshot_key,
};
use rock_sql::{Relation, bind_join};
#[cfg(target_os = "linux")]
use slatedb::admin::AdminBuilder;
#[cfg(target_os = "linux")]
use slatedb::config::{FlushOptions, FlushType};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::{Path as FsPath, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const SQL: &str = include_str!("../../../fixtures/w1g/query.sql");
const COUNT_SQL: &str = "SELECT c.region, COUNT(*) AS order_count\nFROM customers c JOIN orders o ON c.customer_id = o.customer_id\nGROUP BY c.region;";
const TRANSACTIONS: &str = include_str!("../../../fixtures/w1g/transactions.csv");
const CUSTOMERS: RelationId = RelationId(1);
const ORDERS: RelationId = RelationId(2);
const CLIENT: ClientId = ClientId(44);
const GENERATION: ClientGeneration = ClientGeneration(1);
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
static NEXT_READY_MARKER: AtomicU64 = AtomicU64::new(0);

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

struct FixtureCut {
    input: InputTransaction,
    customers: BTreeMap<i64, Row>,
    orders: BTreeMap<i64, Row>,
}

fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    }
}

fn plans() -> (rock_algebra::Plan, [RelationSchema; 2]) {
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let decimal = DecimalType::new(18, 2).unwrap();
    let orders = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(decimal)),
    ])
    .unwrap();
    let customer_key = Schema::new(vec![field(1, "customer_id", LogicalType::BigInt)]).unwrap();
    let order_key = Schema::new(vec![field(1, "order_id", LogicalType::BigInt)]).unwrap();
    let relations = [
        Relation {
            id: CUSTOMERS,
            name: "customers",
            schema: &customers,
        },
        Relation {
            id: ORDERS,
            name: "orders",
            schema: &orders,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    (
        plan,
        [
            RelationSchema {
                relation: CUSTOMERS,
                version: 1,
                key: customer_key,
                image: customers,
            },
            RelationSchema {
                relation: ORDERS,
                version: 1,
                key: order_key,
                image: orders,
            },
        ],
    )
}

#[cfg(target_os = "linux")]
fn p25_wide_input_plans() -> (rock_algebra::Plan, [RelationSchema; 2]) {
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let decimal = DecimalType::new(18, 2).unwrap();
    let orders = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(decimal)),
        field(4, "payload", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let customer_key = Schema::new(vec![field(1, "customer_id", LogicalType::BigInt)]).unwrap();
    let order_key = Schema::new(vec![field(1, "order_id", LogicalType::BigInt)]).unwrap();
    let plan = bind_join(
        SQL,
        &[
            Relation {
                id: CUSTOMERS,
                name: "customers",
                schema: &customers,
            },
            Relation {
                id: ORDERS,
                name: "orders",
                schema: &orders,
            },
        ],
    )
    .unwrap();
    (
        plan,
        [
            RelationSchema {
                relation: CUSTOMERS,
                version: 1,
                key: customer_key,
                image: customers,
            },
            RelationSchema {
                relation: ORDERS,
                version: 1,
                key: order_key,
                image: orders,
            },
        ],
    )
}

fn count_plan(schemas: &[RelationSchema; 2]) -> rock_algebra::Plan {
    fixture_plan(COUNT_SQL, schemas)
}

fn fixture_plan(sql: &str, schemas: &[RelationSchema; 2]) -> rock_algebra::Plan {
    bind_join(
        sql,
        &[
            Relation {
                id: CUSTOMERS,
                name: "customers",
                schema: &schemas[0].image,
            },
            Relation {
                id: ORDERS,
                name: "orders",
                schema: &schemas[1].image,
            },
        ],
    )
    .unwrap()
}

fn fixture(fence: Fence, schemas: &[RelationSchema; 2]) -> Vec<FixtureCut> {
    struct Operation {
        relation: RelationId,
        weight: i64,
        id: i64,
        row: Row,
    }
    let customers = &schemas[0].image;
    let orders = &schemas[1].image;
    let decimal = DecimalType::new(18, 2).unwrap();
    let mut operations: [Vec<Operation>; 4] = std::array::from_fn(|_| Vec::new());
    for line in TRANSACTIONS
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
    {
        let fields: Vec<_> = line.split(',').collect();
        let [epoch, table, weight, id, value, cents] = fields[..] else {
            panic!("invalid W1-G fixture row")
        };
        let relation = match table {
            "customer" => CUSTOMERS,
            "order" => ORDERS,
            _ => panic!("unexpected W1-G relation"),
        };
        let id: i64 = id.parse().unwrap();
        let row = if relation == CUSTOMERS {
            Row::new(
                customers,
                vec![Value::BigInt(id), Value::Text(value.to_owned())],
            )
            .unwrap()
        } else {
            Row::new(
                orders,
                vec![
                    Value::BigInt(id),
                    Value::BigInt(value.parse().unwrap()),
                    Value::Decimal(Decimal::new(decimal, cents.parse().unwrap()).unwrap()),
                ],
            )
            .unwrap()
        };
        operations[epoch.parse::<usize>().unwrap()].push(Operation {
            relation,
            weight: weight.parse().unwrap(),
            id,
            row,
        });
    }

    let mut customers_now = BTreeMap::new();
    let mut orders_now = BTreeMap::new();
    let mut cuts = Vec::new();
    for (epoch, batch) in operations.into_iter().enumerate() {
        let customers_before = customers_now.clone();
        let orders_before = orders_now.clone();
        for operation in batch {
            let table = if operation.relation == CUSTOMERS {
                &mut customers_now
            } else {
                &mut orders_now
            };
            match operation.weight {
                1 => assert!(table.insert(operation.id, operation.row).is_none()),
                -1 => assert_eq!(table.remove(&operation.id), Some(operation.row)),
                _ => panic!("invalid W1-G input weight"),
            }
        }
        let mut changes = Vec::new();
        changes.extend(pk_changes(
            CUSTOMERS,
            &schemas[0].key,
            &customers_before,
            &customers_now,
        ));
        changes.extend(pk_changes(
            ORDERS,
            &schemas[1].key,
            &orders_before,
            &orders_now,
        ));
        cuts.push(FixtureCut {
            input: InputTransaction {
                identity: InputIdentity {
                    client: CLIENT,
                    generation: GENERATION,
                    sequence: Sequence(epoch as u64),
                },
                fence,
                schemas: schemas.to_vec(),
                source_transaction: None,
                changes,
            },
            customers: customers_now.clone(),
            orders: orders_now.clone(),
        });
    }
    cuts
}

fn pk_changes(
    relation: RelationId,
    key_schema: &Schema,
    before: &BTreeMap<i64, Row>,
    after: &BTreeMap<i64, Row>,
) -> Vec<PkChange> {
    let ids: BTreeSet<_> = before.keys().chain(after.keys()).copied().collect();
    ids.into_iter()
        .filter_map(|id| {
            let old = before.get(&id).cloned();
            let new = after.get(&id).cloned();
            (old != new).then(|| {
                PkChange::new(
                    PrimaryKey::new(
                        relation,
                        Row::new(key_schema, vec![Value::BigInt(id)]).unwrap(),
                    ),
                    old,
                    new,
                )
            })
        })
        .collect()
}

fn unrelated_populated_groups(
    fence: Fence,
    schemas: &[RelationSchema; 2],
    count: usize,
) -> (InputTransaction, BTreeMap<i64, Row>, BTreeMap<i64, Row>) {
    let decimal = DecimalType::new(18, 2).unwrap();
    let customers: BTreeMap<_, _> = (0..count)
        .map(|index| {
            let index = i64::try_from(index).unwrap();
            let id = 10_000 + index;
            let row = Row::new(
                &schemas[0].image,
                vec![Value::BigInt(id), Value::Text(format!("unrelated-{index}"))],
            )
            .unwrap();
            (id, row)
        })
        .collect();
    let orders: BTreeMap<_, _> = (0..count)
        .map(|index| {
            let index = i64::try_from(index).unwrap();
            let id = 20_000 + index;
            let customer_id = 10_000 + index;
            let row = Row::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(id),
                    Value::BigInt(customer_id),
                    Value::Decimal(Decimal::new(decimal, 100 + i128::from(index)).unwrap()),
                ],
            )
            .unwrap();
            (id, row)
        })
        .collect();
    let mut changes = pk_changes(CUSTOMERS, &schemas[0].key, &BTreeMap::new(), &customers);
    changes.extend(pk_changes(
        ORDERS,
        &schemas[1].key,
        &BTreeMap::new(),
        &orders,
    ));
    (
        InputTransaction {
            identity: InputIdentity {
                client: CLIENT,
                generation: GENERATION,
                sequence: Sequence(1),
            },
            fence,
            schemas: schemas.to_vec(),
            source_transaction: None,
            changes,
        },
        customers,
        orders,
    )
}

#[test]
fn projected_output_delta_narrows_only_after_duplicate_rows_cancel() {
    let schema = Schema::new(vec![field(100, "value", LogicalType::BigInt)]).unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let (normalized, _) = canonical_result_delta(
        &[(row.clone(), i64::MAX), (row.clone(), 1), (row.clone(), -1)],
        3,
        4096,
    )
    .unwrap();
    assert_eq!(normalized, vec![(row.clone(), i64::MAX)]);
    let (normalized, _) = canonical_result_delta(
        &[(row.clone(), i64::MIN), (row.clone(), -1), (row.clone(), 1)],
        3,
        4096,
    )
    .unwrap();
    assert_eq!(normalized, vec![(row, i64::MIN)]);
}

#[test]
fn canonical_delta_rejects_vector_budget_before_allocation_and_retries() {
    let schema = Schema::new(vec![field(100, "value", LogicalType::BigInt)]).unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let input = vec![(row.clone(), 1); 1024];
    let rejected = allocation_counter::measure(|| {
        assert!(matches!(
            canonical_result_delta(&input, input.len(), 1),
            Err(RuntimeError::ResourceLimit)
        ));
    });
    assert_eq!(rejected.bytes_total, 0);

    let exact = size_of::<(Row, i64)>() + row.allocated_bytes().unwrap();
    assert!(matches!(
        canonical_result_delta(&input[..1], 1, exact - 1),
        Err(RuntimeError::ResourceLimit)
    ));
    let (retried, bytes) = canonical_result_delta(&input[..1], 1, exact).unwrap();
    assert_eq!(retried, vec![(row, 1)]);
    assert!(bytes <= exact);
}

#[test]
fn canonical_delta_checks_source_and_materialized_row_capacity() {
    let schema = Schema::new(vec![
        field(100, "text", LogicalType::BinaryUtf8V1),
        field(101, "numeric", LogicalType::Numeric),
    ])
    .unwrap();
    let mut text = String::with_capacity(4096);
    text.push('x');
    let numeric =
        rock_core::scaled_numeric::ScaledNumeric::try_from_limbs(&[1; 12], false, 0).unwrap();
    assert!(numeric.wide_coefficient().is_some());
    let mut values = Vec::with_capacity(8);
    values.push(Value::Text(text));
    values.push(Value::Numeric(numeric));
    let row = Row::new(&schema, values).unwrap();
    let source_bytes = row.allocated_bytes().unwrap();
    let exact = size_of::<(Row, i64)>() + source_bytes;
    let input = [(row, 1)];
    assert!(matches!(
        canonical_result_delta(&input, 1, exact - 1),
        Err(RuntimeError::ResourceLimit)
    ));
    let (copied, bytes) = canonical_result_delta(&input, 1, exact).unwrap();
    assert_eq!(copied, input);
    let copied_bytes = copied[0].0.allocated_bytes().unwrap();
    assert!(copied_bytes < source_bytes);
    assert_eq!(
        bytes,
        copied.capacity() * size_of::<(Row, i64)>() + copied_bytes
    );
}

#[test]
fn pinned_delta_merge_respects_exact_output_byte_budget() {
    let schema = Schema::new(vec![field(100, "value", LogicalType::BigInt)]).unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let exact_bytes = size_of::<(Row, i64)>() + row.allocated_bytes().unwrap();
    let merged = apply_result_delta(Vec::new(), vec![(row.clone(), 1)], 1, exact_bytes).unwrap();
    assert_eq!(merged, vec![(row.clone(), 1)]);
    assert!(matches!(
        apply_result_delta(Vec::new(), vec![(row, 1)], 1, exact_bytes - 1),
        Err(RuntimeError::ResourceLimit)
    ));
}

fn expected(
    customers: &BTreeMap<i64, Row>,
    orders: &BTreeMap<i64, Row>,
) -> BTreeMap<String, (i64, String)> {
    let customers = customers
        .iter()
        .map(|(id, row)| {
            let [Value::BigInt(_), Value::Text(region)] = row.values() else {
                panic!("bad customer image")
            };
            (*id, region.clone())
        })
        .collect();
    let orders = orders
        .iter()
        .map(|(id, row)| {
            let [
                Value::BigInt(_),
                Value::BigInt(customer),
                Value::Decimal(amount),
            ] = row.values()
            else {
                panic!("bad order image")
            };
            (
                *id,
                (*customer, i64::try_from(amount.coefficient()).unwrap()),
            )
        })
        .collect();
    w1g_oracle::evaluate(&customers, &orders)
        .into_iter()
        .map(|(region, (count, cents))| (region, (count, format_cents(cents))))
        .collect()
}

#[cfg(target_os = "linux")]
fn expected_with_unused_order_payload(
    customers: &BTreeMap<i64, Row>,
    orders: &BTreeMap<i64, Row>,
) -> BTreeMap<String, (i64, String)> {
    let customers = customers
        .iter()
        .map(|(id, row)| {
            let [Value::BigInt(_), Value::Text(region)] = row.values() else {
                panic!("bad customer image")
            };
            (*id, region.clone())
        })
        .collect();
    let orders = orders
        .iter()
        .map(|(id, row)| {
            let [
                Value::BigInt(_),
                Value::BigInt(customer),
                Value::Decimal(amount),
                ..,
            ] = row.values()
            else {
                panic!("bad wide order image")
            };
            (
                *id,
                (*customer, i64::try_from(amount.coefficient()).unwrap()),
            )
        })
        .collect();
    w1g_oracle::evaluate(&customers, &orders)
        .into_iter()
        .map(|(region, (count, cents))| (region, (count, format_cents(cents))))
        .collect()
}

fn expected_counts(
    customers: &BTreeMap<i64, Row>,
    orders: &BTreeMap<i64, Row>,
) -> BTreeMap<String, i64> {
    expected(customers, orders)
        .into_iter()
        .map(|(region, (count, _))| (region, count))
        .collect()
}

fn observed_counts(snapshot: &ResultSnapshot) -> BTreeMap<String, i64> {
    snapshot
        .rows
        .iter()
        .map(|(row, weight)| {
            assert_eq!(*weight, 1);
            let [Value::Text(region), Value::BigInt(count)] = row.values() else {
                panic!("unexpected count-only view row")
            };
            (region.clone(), *count)
        })
        .collect()
}

fn observed(snapshot: &ResultSnapshot) -> BTreeMap<String, (i64, String)> {
    snapshot
        .rows
        .iter()
        .map(|(row, weight)| {
            assert_eq!(*weight, 1);
            let [
                Value::Text(region),
                Value::BigInt(count),
                Value::Numeric(sum),
            ] = row.values()
            else {
                panic!("unexpected W1-G output schema")
            };
            assert_eq!(sum.scale(), 2);
            let cents = sum.try_coefficient().unwrap().to_string().parse().unwrap();
            (region.clone(), (*count, format_cents(cents)))
        })
        .collect()
}

fn format_cents(cents: i64) -> String {
    let magnitude = cents.unsigned_abs();
    format!(
        "{}{}.{:02}",
        if cents < 0 { "-" } else { "" },
        magnitude / 100,
        magnitude % 100
    )
}

fn runtime_limits() -> (DurableLimits, RuntimeLimits) {
    (
        DurableLimits {
            admission: Limits {
                max_clients: 4,
                max_outcomes: 32,
                max_sequence_span: 64,
                max_changes_per_transaction: 32,
                max_transaction_bytes: 64 * 1024,
                max_primary_key_images: 64,
                max_primary_key_bytes: 64 * 1024,
            },
            max_manifest_bytes: 64 * 1024,
            max_segment_bytes: 64 * 1024,
            max_input_segments: 4,
            max_attempts: 4,
            max_publication_groups: 8,
            max_group_members: 8,
            max_read_pins: 16,
            max_quarantine_retained_segments: 4,
        },
        RuntimeLimits {
            engine: EngineLimits {
                input_rows: 128,
                state_rows: 1000,
                output_rows: 128,
                bytes: 16_000_000,
                work: 150_000_000,
            },
            max_snapshot_bytes: 64 * 1024,
            max_plan_descriptor_bytes: 128 * 1024,
        },
    )
}

fn scaled_runtime_limits() -> (DurableLimits, RuntimeLimits) {
    let (mut durable, mut runtime) = runtime_limits();
    durable.admission.max_changes_per_transaction = 256;
    durable.admission.max_primary_key_images = 256;
    durable.admission.max_transaction_bytes = 512 * 1024;
    durable.admission.max_primary_key_bytes = 512 * 1024;
    durable.max_segment_bytes = 512 * 1024;
    runtime.engine.state_rows = 512;
    runtime.engine.input_rows = 256;
    runtime.engine.work = 100_000_000_000;
    (durable, runtime)
}

fn fence(owner_generation: u64) -> Fence {
    Fence {
        owner_generation,
        catalog_revision: 1,
        authorization_revision: 1,
    }
}

fn scope() -> Scope {
    Scope {
        run: [1; 16],
        tenant: [2; 16],
        database: [3; 16],
        domain: [4; 16],
        stream: [5; 16],
    }
}

const BAD_QUARANTINE_GROUP: PublicationGroupId = PublicationGroupId([1; 16]);
const COUPLED_QUARANTINE_GROUP: PublicationGroupId = PublicationGroupId([2; 16]);
const COUPLED_GOOD_VIEW: ViewId = ViewId([1; 16]);
const COUPLED_BAD_VIEW: ViewId = ViewId([2; 16]);

#[test]
fn compatible_source_batches_share_until_last_owner_or_cancellation() {
    let (_, schemas) = plans();
    let mut input = fixture(fence(1), &schemas).remove(0).input;
    let change = input
        .changes
        .iter_mut()
        .find(|change| change.key.relation == CUSTOMERS && change.after.is_some())
        .unwrap();
    let Some(Value::BigInt(id)) = change.after.as_ref().unwrap().values().first() else {
        panic!("expected customer id");
    };
    change.after = Some(
        Row::new(
            &schemas[0].image,
            vec![Value::BigInt(*id), Value::Text("x".repeat(65_536))],
        )
        .unwrap(),
    );
    let sources = (CUSTOMERS, ORDERS);
    let expected = source_changes(&input, &schemas, sources, 128).unwrap();
    let mut batches = Vec::new();
    assert!(matches!(
        shared_source_changes(&mut batches, &input, &schemas, sources, 0),
        Err(EngineError::InputLimit)
    ));
    assert!(batches.is_empty());
    let first = shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
    let second = shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
    assert!(matches!(
        shared_source_changes(&mut batches, &input, &schemas, sources, 0),
        Err(EngineError::InputLimit)
    ));
    assert_eq!(first, second);
    assert_eq!(batches[first].rows.as_ref(), Some(&expected));
    let different = shared_source_changes(&mut batches, &input, &schemas, sources, 129).unwrap();
    assert_eq!(first, different);
    let reversed =
        shared_source_changes(&mut batches, &input, &schemas, (ORDERS, CUSTOMERS), 128).unwrap();
    let reversed_rows = batches[reversed].rows.as_ref().unwrap();
    assert_eq!(reversed_rows.0, expected.1);
    assert_eq!(reversed_rows.1, expected.0);
    release_source_batch(&mut batches, first).unwrap();
    assert!(batches[first].rows.is_some());
    release_source_batch(&mut batches, second).unwrap();
    assert!(batches[first].rows.is_some());
    release_source_batch(&mut batches, different).unwrap();
    assert!(batches[different].rows.is_none());
    release_source_batch(&mut batches, reversed).unwrap();
    assert!(batches[reversed].rows.is_none());

    let canceled = allocation_counter::measure(|| {
        let mut batches = Vec::new();
        shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
        shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
        let mut future = Box::pin(async move {
            let _owned = batches;
            std::future::pending::<()>().await;
        });
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(future.as_mut(), &mut context).is_pending());
        drop(future);
    });
    assert_eq!(canceled.bytes_current, 0);

    let old = allocation_counter::measure(|| {
        let left = source_changes(&input, &schemas, sources, 128).unwrap();
        let right = source_changes(&input, &schemas, sources, 128).unwrap();
        std::hint::black_box((&left, &right));
    });
    let shared = allocation_counter::measure(|| {
        let mut batches = Vec::new();
        let left = shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
        let right = shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
        std::hint::black_box((&batches[left], &batches[right]));
    });
    let single_old = allocation_counter::measure(|| {
        let batch = source_changes(&input, &schemas, sources, 128).unwrap();
        std::hint::black_box(&batch);
    });
    let single_shared = allocation_counter::measure(|| {
        let mut batches = Vec::new();
        let index = shared_source_changes(&mut batches, &input, &schemas, sources, 128).unwrap();
        std::hint::black_box(&batches[index]);
    });
    eprintln!(
        "source batches old/shared peak: single={}/{}, two={}/{}",
        single_old.bytes_max, single_shared.bytes_max, old.bytes_max, shared.bytes_max
    );
    assert!(old.bytes_max >= shared.bytes_max + 65_536);
    assert_eq!(old.bytes_current, 0);
    assert_eq!(shared.bytes_current, 0);

    let small = fixture(fence(1), &schemas).remove(0).input;
    let small_old = allocation_counter::measure(|| {
        let left = source_changes(&small, &schemas, sources, 128).unwrap();
        let right = source_changes(&small, &schemas, sources, 128).unwrap();
        std::hint::black_box((&left, &right));
    });
    let small_shared = allocation_counter::measure(|| {
        let mut batches = Vec::new();
        let left = shared_source_changes(&mut batches, &small, &schemas, sources, 128).unwrap();
        let right = shared_source_changes(&mut batches, &small, &schemas, sources, 128).unwrap();
        std::hint::black_box((&batches[left], &batches[right]));
    });
    eprintln!(
        "small W1-G two-view old/shared peak: {}/{}",
        small_old.bytes_max, small_shared.bytes_max
    );
}

fn quarantine_views(
    plan: &rock_algebra::Plan,
    bad_limits: EngineLimits,
    good_limits: EngineLimits,
) -> [DurableViewPlan<'_>; 2] {
    [
        DurableViewPlan {
            group_id: BAD_QUARANTINE_GROUP,
            view_id: ViewId(BAD_QUARANTINE_GROUP.0),
            plan,
            engine_limits: bad_limits,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: PublicationGroupId(scope().stream),
            view_id: ViewId(scope().stream),
            plan,
            engine_limits: good_limits,
            catalog_binding: None,
        },
    ]
}

fn coupled_quarantine_views<'plan>(
    count_plan: &'plan rock_algebra::Plan,
    sum_plan: &'plan rock_algebra::Plan,
    bad_limits: EngineLimits,
    good_limits: EngineLimits,
) -> [DurableViewPlan<'plan>; 3] {
    [
        DurableViewPlan {
            group_id: COUPLED_QUARANTINE_GROUP,
            view_id: COUPLED_GOOD_VIEW,
            plan: count_plan,
            engine_limits: good_limits,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: COUPLED_QUARANTINE_GROUP,
            view_id: COUPLED_BAD_VIEW,
            plan: sum_plan,
            engine_limits: bad_limits,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: PublicationGroupId(scope().stream),
            view_id: ViewId(scope().stream),
            plan: count_plan,
            engine_limits: good_limits,
            catalog_binding: None,
        },
    ]
}

fn new_dir(label: &str) -> PathBuf {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "rockstream-issue448-{}-{nanos}-{id}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn local_store(path: &FsPath) -> Arc<dyn ObjectStore> {
    local_store_with_boundaries(path, None).store
}

fn write_ready_marker(path: &FsPath, contents: &str) {
    // The parent treats path existence as readiness; publish only after the complete marker is written.
    let name = path
        .file_name()
        .expect("ready marker file name")
        .to_string_lossy();
    let sequence = NEXT_READY_MARKER.fetch_add(1, Ordering::Relaxed);
    let temporary = path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), sequence));
    std::fs::write(&temporary, contents).unwrap();
    std::fs::rename(temporary, path).unwrap();
}

struct LocalStoreBoundaries {
    store: Arc<dyn ObjectStore>,
    block_input_put: Arc<AtomicBool>,
    input_put_started: Arc<tokio::sync::Notify>,
    block_root_put: Arc<AtomicBool>,
    block_root_before_put: Arc<AtomicBool>,
    #[cfg(target_os = "linux")]
    release_root_put: Arc<tokio::sync::Notify>,
    block_slate_write: Arc<AtomicBool>,
    #[cfg(target_os = "linux")]
    allocate_until_failure_on_slate_write: Arc<AtomicBool>,
    skip_root_puts: Arc<AtomicUsize>,
    #[cfg(target_os = "linux")]
    block_compaction_output: Arc<AtomicBool>,
    #[cfg(target_os = "linux")]
    compaction_output_started: Arc<tokio::sync::Notify>,
    #[cfg(target_os = "linux")]
    release_compaction_output: Arc<tokio::sync::Notify>,
    #[cfg(target_os = "linux")]
    compaction_output_writes: Arc<AtomicUsize>,
}

fn local_store_with_boundaries(path: &FsPath, ready_path: Option<PathBuf>) -> LocalStoreBoundaries {
    let block_input_put = Arc::new(AtomicBool::new(false));
    let input_put_started = Arc::new(tokio::sync::Notify::new());
    let block_root_put = Arc::new(AtomicBool::new(false));
    let block_root_before_put = Arc::new(AtomicBool::new(false));
    let release_root_put = Arc::new(tokio::sync::Notify::new());
    let block_slate_write = Arc::new(AtomicBool::new(false));
    let allocate_until_failure_on_slate_write = Arc::new(AtomicBool::new(false));
    let skip_root_puts = Arc::new(AtomicUsize::new(0));
    let block_compaction_output = Arc::new(AtomicBool::new(false));
    let compaction_output_started = Arc::new(tokio::sync::Notify::new());
    let release_compaction_output = Arc::new(tokio::sync::Notify::new());
    let compaction_output_writes = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(LocalConditionalStore {
        inner: Arc::new(LocalFileSystem::new_with_prefix(path).unwrap()),
        update_lock: tokio::sync::Mutex::new(()),
        block_input_put: block_input_put.clone(),
        input_put_started: input_put_started.clone(),
        block_root_put: block_root_put.clone(),
        block_root_before_put: block_root_before_put.clone(),
        release_root_put: release_root_put.clone(),
        block_slate_write: block_slate_write.clone(),
        allocate_until_failure_on_slate_write: allocate_until_failure_on_slate_write.clone(),
        skip_root_puts: skip_root_puts.clone(),
        block_compaction_output: block_compaction_output.clone(),
        compaction_output_started: compaction_output_started.clone(),
        release_compaction_output: release_compaction_output.clone(),
        compaction_output_writes: compaction_output_writes.clone(),
        ready_path,
    });
    LocalStoreBoundaries {
        store,
        block_input_put,
        input_put_started,
        block_root_put,
        block_root_before_put,
        #[cfg(target_os = "linux")]
        release_root_put,
        block_slate_write,
        #[cfg(target_os = "linux")]
        allocate_until_failure_on_slate_write,
        skip_root_puts,
        #[cfg(target_os = "linux")]
        block_compaction_output,
        #[cfg(target_os = "linux")]
        compaction_output_started,
        #[cfg(target_os = "linux")]
        release_compaction_output,
        #[cfg(target_os = "linux")]
        compaction_output_writes,
    }
}

async fn open_runtime<'a>(
    store: Arc<dyn ObjectStore>,
    owner_generation: u64,
    plan: &'a rock_algebra::Plan,
    schemas: [RelationSchema; 2],
) -> DurableJoinCount<'a> {
    let (durable_limits, limits) = runtime_limits();
    DurableJoinCount::open(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas,
        plan,
    )
    .await
    .unwrap()
}

async fn populated_pinned_read_case(
    unrelated_count: usize,
) -> (PinnedResult, BTreeMap<String, (i64, String)>) {
    let (plan, schemas) = plans();
    let (mut durable_limits, mut limits) = runtime_limits();
    durable_limits.admission.max_changes_per_transaction = 256;
    durable_limits.admission.max_primary_key_images = 256;
    durable_limits.admission.max_transaction_bytes = 512 * 1024;
    durable_limits.admission.max_primary_key_bytes = 512 * 1024;
    durable_limits.max_segment_bytes = 512 * 1024;
    limits.engine.state_rows = 512;
    limits.engine.input_rows = 256;
    limits.engine.work = 100_000_000_000;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = DurableJoinCount::open(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let history = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(seed) = runtime.accept(history[0].input.clone()).await.unwrap()
    else {
        panic!("W1-G seed was rejected")
    };
    runtime.wait_for_publication(seed).await.unwrap();

    let (background, background_customers, background_orders) =
        unrelated_populated_groups(fence(1), &schemas, unrelated_count);
    let AcceptResult::Accepted(populate) = runtime.accept(background).await.unwrap() else {
        panic!("unrelated populated groups were rejected")
    };
    runtime.wait_for_publication(populate).await.unwrap();

    let mut fixed_input = history[1].input.clone();
    fixed_input.identity.sequence = Sequence(2);
    let AcceptResult::Accepted(fixed) = runtime.accept(fixed_input).await.unwrap() else {
        panic!("fixed-delta input was rejected")
    };
    runtime.wait_for_publication(fixed).await.unwrap();

    let mut customers = history[1].customers.clone();
    customers.extend(background_customers);
    let mut orders = history[1].orders.clone();
    orders.extend(background_orders);
    drop(runtime);

    let recovered = DurableJoinCount::open(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &plan,
    )
    .await
    .unwrap();
    let pinned = recovered.pin_cut(Epoch(3)).unwrap();
    drop(recovered);
    (pinned, expected(&customers, &orders))
}

struct SynchronousRelease {
    allocation: Option<Box<[u8]>>,
    released: Arc<AtomicBool>,
    owner: std::thread::ThreadId,
}

impl Drop for SynchronousRelease {
    fn drop(&mut self) {
        assert_eq!(std::thread::current().id(), self.owner);
        drop(self.allocation.take());
        self.released.store(true, Ordering::Release);
    }
}

#[test]
fn pinned_read_allocation_ladder_matches_exact_cut() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut measurements = Vec::new();
    for unrelated_count in [1usize, 10, 100] {
        let (pinned, expected_result) =
            executor.block_on(populated_pinned_read_case(unrelated_count));
        let mut actual = None;
        let allocation = allocation_counter::measure(|| {
            actual = Some(executor.block_on(pinned.read()).unwrap());
        });
        assert_eq!(observed(actual.as_ref().unwrap()), expected_result);
        measurements.push(allocation);
        eprintln!("pinned-read populated-groups={unrelated_count}: allocation={allocation:?}");
    }
    assert!(
        measurements
            .iter()
            .all(|allocation| allocation.bytes_total > 0)
    );
    assert!(
        measurements
            .iter()
            .all(|allocation| allocation.bytes_max > 0)
    );
    assert!(measurements[2].count_total <= measurements[1].count_total * 20);
    assert!(measurements[2].bytes_total <= measurements[1].bytes_total * 20);
    assert!(measurements[2].bytes_max <= measurements[1].bytes_max * 20);

    const PREEXISTING_BYTES: usize = 1 << 20;
    let (pinned, expected_result) = executor.block_on(populated_pinned_read_case(1));
    let released = Arc::new(AtomicBool::new(false));
    let preexisting = SynchronousRelease {
        allocation: Some(vec![0_u8; PREEXISTING_BYTES].into_boxed_slice()),
        released: Arc::clone(&released),
        owner: std::thread::current().id(),
    };
    let gate = Arc::new(std::sync::Barrier::new(2));
    let worker_gate = Arc::clone(&gate);
    let worker = std::thread::spawn(move || worker_gate.wait());
    let mut actual = None;
    let allocation = allocation_counter::measure(|| {
        actual = Some(executor.block_on(pinned.read()).unwrap());
        gate.wait();
        drop(preexisting);
    });
    worker.join().unwrap();
    assert!(released.load(Ordering::Acquire));
    assert!(allocation.bytes_total > 0);
    assert!(allocation.bytes_total < PREEXISTING_BYTES as u64);
    assert!(allocation.bytes_current <= 0);
    assert!(allocation.bytes_max > 0);
    eprintln!("pinned-read synchronized preexisting-release control: allocation={allocation:?}");
    drop(pinned);
    drop(executor);
    assert_eq!(observed(actual.as_ref().unwrap()), expected_result);
}

#[tokio::test]
async fn write_token_is_versioned_roundtrippable_and_receipt_checked() {
    let (plan, schemas) = plans();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cuts = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(token) = runtime.accept(cuts[0].input.clone()).await.unwrap() else {
        panic!("W1-G input was rejected")
    };

    let encoded = token.to_hex();
    let decoded = WriteToken::from_hex(&encoded).unwrap();
    assert_eq!(decoded, token);
    drop(runtime);

    let mut runtime = open_runtime(store, 2, &plan, schemas).await;
    let reconnected_token = WriteToken::from_hex(&encoded).unwrap();
    assert_eq!(reconnected_token, decoded);
    let pinned = runtime
        .wait_for_publication(reconnected_token)
        .await
        .unwrap();
    drop(pinned);

    let mut tampered = encoded.clone();
    let replacement = if tampered.as_bytes()[250] == b'0' {
        "1"
    } else {
        "0"
    };
    tampered.replace_range(250..251, replacement);
    assert!(matches!(
        WriteToken::from_hex(&tampered).and_then(|token| runtime.validate_write_token(token)),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_digest = decoded;
    changed_digest.digest.0[0] ^= 1;
    assert!(matches!(
        runtime.validate_write_token(changed_digest),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_position = decoded;
    changed_position.position = Epoch(decoded.position.0 + 1);
    assert!(matches!(
        runtime.validate_write_token(changed_position),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_scope = decoded;
    changed_scope.scope.stream[0] ^= 1;
    assert!(matches!(
        runtime.validate_write_token(changed_scope),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_client = decoded;
    changed_client.identity.client = rock_meta::ClientId(45);
    assert!(matches!(
        runtime.validate_write_token(changed_client),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_generation = decoded;
    changed_generation.identity.generation = rock_meta::ClientGeneration(2);
    assert!(matches!(
        runtime.validate_write_token(changed_generation),
        Err(RuntimeError::WrongToken)
    ));

    let mut changed_sequence = decoded;
    changed_sequence.identity.sequence = Sequence(decoded.identity.sequence.0 + 1);
    assert!(matches!(
        runtime.validate_write_token(changed_sequence),
        Err(RuntimeError::WrongToken)
    ));

    runtime
        .admission
        .advance_replay_floor(
            CLIENT,
            GENERATION,
            Sequence(decoded.identity.sequence.0 + 1),
        )
        .await
        .unwrap();
    assert!(matches!(
        runtime.validate_write_token(decoded),
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::Admission(rock_meta::Error::Expired))
    ));

    assert!(matches!(
        WriteToken::from_hex("not-a-token"),
        Err(RuntimeError::WrongToken)
    ));
    assert!(matches!(
        WriteToken::from_hex(&"0".repeat(WRITE_TOKEN_BYTES * 2 + 1)),
        Err(RuntimeError::WrongToken)
    ));
    let mut unknown_version = encoded;
    unknown_version.replace_range(8..10, "02");
    assert!(matches!(
        WriteToken::from_hex(&unknown_version),
        Err(RuntimeError::WrongToken)
    ));
}

#[tokio::test]
async fn takeover_preserves_old_publications_and_isolates_new_staging() {
    let (plan, schemas) = plans();
    let root = new_dir("takeover");
    let store = local_store(&root);
    let mut first_owner = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    first_owner
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cuts = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(first) = first_owner.accept(cuts[0].input.clone()).await.unwrap()
    else {
        panic!("first W1-G input unexpectedly rejected")
    };
    let first_result = first_owner.wait_for_publication(first).await.unwrap();
    let first_publication = first_result.publication().clone();
    drop(first_result);
    drop(first_owner);

    let mut next_owner = open_runtime(store.clone(), 2, &plan, schemas.clone()).await;
    let recovered = next_owner.pin_cut(Epoch(1)).unwrap();
    assert_eq!(recovered.publication().owner_generation, 1);
    assert_eq!(
        recovered.publication().snapshot_key,
        first_publication.snapshot_key
    );
    assert_eq!(
        observed(&recovered.read().await.unwrap()),
        expected(&cuts[0].customers, &cuts[0].orders)
    );

    let (durable_limits, limits) = runtime_limits();
    assert!(matches!(
        DurableJoinCount::open(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &plan,
        )
        .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Fenced)
    ));

    let next_cuts = fixture(fence(2), &schemas);
    let AcceptResult::Accepted(second) =
        next_owner.accept(next_cuts[1].input.clone()).await.unwrap()
    else {
        panic!("second W1-G input unexpectedly rejected")
    };
    let second_result = next_owner.wait_for_publication(second).await.unwrap();
    assert_eq!(second_result.publication().owner_generation, 2);
    assert_ne!(
        second_result.publication().snapshot_key,
        first_publication.snapshot_key
    );
    assert_eq!(
        observed(&second_result.read().await.unwrap()),
        expected(&next_cuts[1].customers, &next_cuts[1].orders)
    );
    drop(next_owner);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn slate_database_path_is_stable_and_scoped() {
    let root = object_store::path::Path::from("metadata/root");
    assert_eq!(slate_db_path(scope(), &root), slate_db_path(scope(), &root));
    assert_ne!(
        slate_db_path(scope(), &root),
        slate_db_path(scope(), &object_store::path::Path::from("metadata/other"))
    );
    let mut other_scope = scope();
    other_scope.stream[0] += 1;
    assert_ne!(
        slate_db_path(scope(), &root),
        slate_db_path(other_scope, &root)
    );
}

#[tokio::test]
async fn snapshot_batch_releases_serialization_before_write() {
    const LEN: usize = 256 * 1024;
    const CAPACITY: usize = LEN * 2;
    let mut batch = None;
    let released = allocation_counter::measure(|| {
        let mut bytes = Vec::with_capacity(CAPACITY);
        bytes.resize(LEN, 0x5a);
        batch = Some(snapshot_write_batch("snapshot", bytes));
    });
    assert!(released.bytes_max >= (CAPACITY + LEN) as u64);
    assert!(released.bytes_current >= LEN as i64);
    assert!(released.bytes_current < CAPACITY as i64);

    let mut old_batch = None;
    let mut held_bytes = None;
    let retained = allocation_counter::measure(|| {
        let mut bytes = Vec::with_capacity(CAPACITY);
        bytes.resize(LEN, 0x5a);
        let mut batch = WriteBatch::new();
        batch.put("snapshot", bytes.as_slice());
        held_bytes = Some(bytes);
        old_batch = Some(batch);
    });
    assert!(retained.bytes_current >= (CAPACITY + LEN) as i64);
    drop((held_bytes, old_batch));
    let dropped = allocation_counter::measure(|| {
        let mut bytes = Vec::with_capacity(CAPACITY);
        bytes.resize(LEN, 0x5a);
        drop(snapshot_write_batch("snapshot", bytes));
    });
    assert_eq!(dropped.bytes_current, 0);

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::builder(object_store::path::Path::from("batch-transfer"), store)
        .build()
        .await
        .unwrap();
    db.write(batch.take().unwrap())
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    assert_eq!(
        db.get("snapshot").await.unwrap().unwrap().as_ref(),
        vec![0x5a; LEN]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn writer_epoch_probe_limit_fails_closed_and_raised_bound_recovers() {
    let root = object_store::path::Path::from("metadata/root");
    let path = slate_db_path(scope(), &root);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for expected_epoch in 0..=4 {
        Db::builder(path.clone(), store.clone())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected_epoch))
            .build()
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    assert!(matches!(
        open_fenced_db(path.clone(), store.clone(), 1, 4, 1_048_576).await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Fenced)
    ));
    let (db, slate_epoch) = open_fenced_db(path, store, 1, 5, 1_048_576).await.unwrap();
    assert_eq!(slate_epoch, 6);
    db.close().await.unwrap();
}

#[tokio::test]
async fn durable_read_pins_release_and_are_fenced_on_owner_recovery() {
    let (plan, schemas) = plans();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    let group_id = PublicationGroupId(scope().stream);
    let view_id = ViewId(scope().stream);
    let pin_id = ReadPinId([9; 16]);
    let (pinned, upper) = runtime
        .pin_view_latest_durably(group_id, view_id, pin_id)
        .await
        .unwrap();
    assert_eq!(upper, Epoch(0));
    assert_eq!(runtime.read_pin_count(), 1);
    assert!(pinned.read().await.unwrap().rows.is_empty());
    drop(pinned);
    runtime.release_read_pin(pin_id).await.unwrap();
    runtime.release_read_pin(pin_id).await.unwrap();
    assert_eq!(runtime.read_pin_count(), 0);

    let abandoned_pin = ReadPinId([10; 16]);
    let (pinned, _) = runtime
        .pin_view_latest_durably(group_id, view_id, abandoned_pin)
        .await
        .unwrap();
    drop(pinned);
    assert_eq!(runtime.read_pin_count(), 1);
    drop(runtime);

    let successor = open_runtime(store, 2, &plan, schemas).await;
    assert_eq!(successor.read_pin_count(), 0);
}

fn scalar_count_plan(schemas: &[RelationSchema; 2]) -> Plan {
    fixture_plan(
        "SELECT COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id",
        schemas,
    )
}

#[tokio::test]
async fn rejects_missing_scalar_zero_in_legacy_snapshot() {
    let (_, schemas) = plans();
    let plan = scalar_count_plan(&schemas);
    let store = Arc::new(InMemory::new());
    let input = fixture(fence(1), &schemas).remove(0).input;
    // The old snapshot has no rows, even though COUNT(*) must have one.
    seed_descriptorless_root(store.clone(), &plan, input).await;
    let (durable_limits, limits) = runtime_limits();
    let result = DurableJoinCount::open(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &plan,
    )
    .await;
    assert!(matches!(result, Err(RuntimeError::Corrupt)));
}

#[tokio::test]
async fn backfill_still_checks_scalar_genesis() {
    let (_, schemas) = plans();
    let plan = scalar_count_plan(&schemas);
    let store = Arc::new(InMemory::new());
    let input = fixture(fence(1), &schemas).remove(0).input;
    seed_descriptorless_root(store.clone(), &plan, input).await;

    let (mut durable, limits) = runtime_limits();
    durable.max_quarantine_retained_segments = 1;
    let root = object_store::path::Path::from("metadata/root");
    let mut admission =
        DurableAdmission::open(store.clone(), root.clone(), scope(), fence(2), durable)
            .await
            .unwrap();
    let group = PublicationGroupId(scope().stream);
    let parent = admission.publications()[0].id;
    admission
        .quarantine_group(
            group,
            2,
            Some(parent),
            1,
            Epoch(0),
            QuarantineCode::ResourceLimit,
            quarantine_digest(&EngineError::StateLimit),
        )
        .await
        .unwrap();
    assert!(
        matches!(admission.group_status(group), Some(GroupStatus::Quarantined(q))
        if q.replay_state == rock_meta::ReplayState::BackfillRequired)
    );
    drop(admission);

    let result = DurableJoinCount::open(
        store,
        root,
        scope(),
        fence(3),
        durable,
        limits,
        schemas,
        &plan,
    )
    .await;
    assert!(matches!(result, Err(RuntimeError::Corrupt)));
}

#[tokio::test]
async fn backfill_preserves_valid_scalar_zero_after_quarantine() {
    let (_, schemas) = plans();
    let plan = scalar_count_plan(&schemas);
    let store = Arc::new(InMemory::new());
    let (mut durable, mut limits) = runtime_limits();
    durable.max_quarantine_retained_segments = 1;
    limits.engine.state_rows = 1;
    let open = |generation| {
        DurableJoinCount::open(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(generation),
            durable,
            limits,
            schemas.clone(),
            &plan,
        )
    };
    let mut runtime = open(1).await.unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let input = fixture(fence(1), &schemas).remove(0).input;
    assert!(matches!(
        runtime.accept(input).await.unwrap(),
        AcceptResult::Accepted(_)
    ));
    drop(runtime);

    let recovered = open(2).await.unwrap();
    assert_eq!(
        recovered.status().quarantine.unwrap().replay_state,
        rock_meta::ReplayState::BackfillRequired
    );
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    let snapshot = recovered.pin_cut(Epoch(0)).unwrap().read().await.unwrap();
    assert_eq!(snapshot.rows, [(zero, 1)]);
}

#[tokio::test]
async fn scalar_count_current_and_pinned_cuts_survive_drain_and_reopen() {
    let (_, schemas) = plans();
    let plan = scalar_count_plan(&schemas);
    let store = Arc::new(InMemory::new());
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let check = |rows: &[(Row, i64)], n| {
        assert_eq!(rows.len(), 1, "expected scalar {n}");
        assert_eq!(rows[0].1, 1);
        assert_eq!(rows[0].0.values(), &[Value::BigInt(n)]);
    };
    let initial = runtime.pin_cut(Epoch(0)).unwrap();
    check(&initial.read().await.unwrap().rows, 0);
    check(&runtime.current_results().unwrap(), 0);
    let mut cuts = fixture(fence(1), &schemas);
    // Drain at cut three to leave the fourth segment for continuation.
    cuts[2].input.changes = pk_changes(ORDERS, &schemas[1].key, &cuts[1].orders, &BTreeMap::new());
    for (cut, count) in cuts.into_iter().zip([3, 3, 0]) {
        let AcceptResult::Accepted(token) = runtime.accept(cut.input).await.unwrap() else {
            panic!("rejected fixture")
        };
        let pinned = runtime.wait_for_publication(token).await.unwrap();
        check(&pinned.read().await.unwrap().rows, count);
        check(&runtime.current_results().unwrap(), count);
    }
    check(&initial.read().await.unwrap().rows, 0);
    drop(initial);
    drop(runtime);
    let mut next = open_runtime(store, 2, &plan, schemas.clone()).await;
    let drained = next.pin_cut(Epoch(3)).unwrap();
    check(&drained.read().await.unwrap().rows, 0);
    check(&next.current_results().unwrap(), 0);
    let mut input = fixture(fence(2), &schemas).remove(0).input;
    input.identity.sequence = Sequence(3);
    input.changes.retain(|change| change.key.relation == ORDERS);
    let AcceptResult::Accepted(token) = next.accept(input).await.unwrap() else {
        panic!("rejected continuation")
    };
    let pinned = next.wait_for_publication(token).await.unwrap();
    check(&pinned.read().await.unwrap().rows, 3);
    check(&next.current_results().unwrap(), 3);
    check(&drained.read().await.unwrap().rows, 0);
}

#[tokio::test]
async fn full_w1g_history_is_published_pinned_and_matches_independent_oracle() {
    let (plan, schemas) = plans();
    let root = new_dir("complete");
    let store = local_store(&root);
    let mut runtime = open_runtime(store, 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let empty = runtime.pin_cut(Epoch(0)).unwrap().read().await.unwrap();
    assert!(empty.rows.is_empty());
    let cuts = fixture(fence(1), &schemas);
    let mut bad = cuts[0].input.clone();
    bad.schemas[0].version += 1;
    assert!(matches!(
        runtime.accept(bad).await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    assert_eq!(runtime.status().accepted_upper, Epoch(0));
    for (index, cut) in cuts.iter().enumerate() {
        let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
            panic!("W1-G fixture input unexpectedly rejected")
        };
        assert_eq!(token.position, Epoch(index as u64));
        let pinned = runtime.wait_for_publication(token).await.unwrap();
        assert_eq!(pinned.publication().upper, Epoch(index as u64 + 1));
        assert_eq!(
            observed(&pinned.read().await.unwrap()),
            expected(&cut.customers, &cut.orders),
            "cut {}",
            index + 1
        );
    }
    assert_eq!(runtime.status().accepted_upper, Epoch(4));
    assert_eq!(runtime.status().computed_upper, Epoch(4));
    assert_eq!(runtime.status().published_upper, Epoch(4));
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn durable_reader_selects_each_head_inline_without_the_mutation_lock() {
    let (plan, schemas) = plans();
    let root = new_dir("inline-serving-root");
    let store = local_store(&root);
    let runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    let group_id = PublicationGroupId(scope().stream);
    let view_id = ViewId(scope().stream);
    let reader = runtime.reader_for_view(group_id, view_id).unwrap();
    let runtime = tokio::sync::Mutex::new(runtime);
    runtime
        .lock()
        .await
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let initial = reader.pin_latest().await.unwrap();
    assert_eq!(initial.publication().upper, Epoch(0));
    assert!(initial.read().await.unwrap().rows.is_empty());
    let initial_revision = initial.selected_root_revision();

    let cuts = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(first_token) = runtime
        .lock()
        .await
        .accept(cuts[0].input.clone())
        .await
        .unwrap()
    else {
        panic!("first fixture input unexpectedly rejected")
    };
    runtime
        .lock()
        .await
        .wait_for_publication(first_token)
        .await
        .unwrap();
    let first = reader.pin_latest().await.unwrap();
    assert_eq!(first.publication().upper, Epoch(1));
    assert!(first.selected_root_revision() > initial_revision);
    assert_eq!(
        observed(&first.read().await.unwrap()),
        expected(&cuts[0].customers, &cuts[0].orders)
    );

    let AcceptResult::Accepted(second_token) = runtime
        .lock()
        .await
        .accept(cuts[1].input.clone())
        .await
        .unwrap()
    else {
        panic!("second fixture input unexpectedly rejected")
    };
    runtime
        .lock()
        .await
        .wait_for_publication(second_token)
        .await
        .unwrap();
    let mutation_guard = runtime.lock().await;
    let latest = reader.pin_latest().await.unwrap();
    assert_eq!(latest.publication().upper, Epoch(2));
    assert!(latest.selected_root_revision() > first.selected_root_revision());
    assert_eq!(
        observed(&latest.read().await.unwrap()),
        expected(&cuts[1].customers, &cuts[1].orders)
    );
    assert_eq!(
        observed(&first.read().await.unwrap()),
        expected(&cuts[0].customers, &cuts[0].orders)
    );
    let pinned_cut = reader.pin_cut(Epoch(1)).await.unwrap();
    assert_eq!(pinned_cut.publication().upper, Epoch(1));
    assert_eq!(
        observed(&pinned_cut.read().await.unwrap()),
        expected(&cuts[0].customers, &cuts[0].orders)
    );
    drop(mutation_guard);
    drop(latest);
    drop(pinned_cut);
    drop(first);
    drop(initial);
    drop(runtime);
    let (durable_limits, _) = runtime_limits();
    let next_owner = DurableAdmission::open(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
    )
    .await
    .unwrap();
    drop(next_owner);
    assert!(matches!(
        reader.pin_latest().await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Fenced)
    ));
    drop(reader);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn resource_failure_quarantines_one_group_and_healthy_sibling_recovers() {
    let (plan, schemas) = plans();
    let root = new_dir("durable-quarantine-sibling");
    let store = local_store(&root);
    let (mut durable_limits, mut constrained) = runtime_limits();
    durable_limits.max_input_segments = 5;
    constrained.engine.state_rows = 1;
    let bad_group = BAD_QUARANTINE_GROUP;
    let good_group = PublicationGroupId(scope().stream);
    let schema_id = rock_meta::SchemaId([91; 16]);
    let root_path = object_store::path::Path::from("metadata/root");
    let (mut catalog_owner, _) = DurableAdmission::open_with_replay(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
        Some(&schemas),
    )
    .await
    .unwrap();
    catalog_owner
        .create_catalog_schema(schema_id, "analytics", 1, 1)
        .await
        .unwrap();
    drop(catalog_owner);
    let views =
        quarantine_views(&plan, constrained.engine, runtime_limits().1.engine).map(|view| {
            DurableViewPlan {
                group_id: view.group_id,
                view_id: view.view_id,
                plan: view.plan,
                engine_limits: view.engine_limits,
                catalog_binding: Some(CatalogViewBinding {
                    schema_id,
                    schema_name: "analytics".to_owned(),
                    view_name: if view.group_id == bad_group {
                        "bad_count".to_owned()
                    } else {
                        "good_count".to_owned()
                    },
                    view_id: view.view_id,
                }),
            }
        });
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(2),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cut = fixture(fence(2), &schemas).remove(0);
    let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    assert_eq!(token.position, Epoch(0));
    let quarantine = runtime.status_for(bad_group).unwrap().quarantine.unwrap();
    assert_eq!(quarantine.failed_epoch, Epoch(0));
    assert_eq!(quarantine.code, QuarantineCode::ResourceLimit);
    assert!(matches!(
        runtime.wait_for_group_publication(bad_group, token).await,
        Err(RuntimeError::ViewQuarantined {
            published_upper: Epoch(0),
            ..
        })
    ));
    let good = runtime
        .wait_for_group_publication(good_group, token)
        .await
        .unwrap();
    assert_eq!(
        observed(&good.read().await.unwrap()),
        expected(&cut.customers, &cut.orders)
    );
    assert_eq!(runtime.status().accepted_upper, Epoch(1));
    drop(runtime);

    let (reconstructed, recovered_schemas) = DurableJoinCount::reconstruct_views(
        store.clone(),
        root_path.clone(),
        scope(),
        durable_limits,
        constrained,
    )
    .await
    .unwrap();
    assert_eq!(recovered_schemas, schemas);
    assert_eq!(reconstructed.len(), 2);
    assert!(reconstructed.iter().all(|view| {
        view.catalog_binding
            .as_ref()
            .is_some_and(|binding| binding.schema_id == schema_id)
    }));
    let recovered_views = reconstructed
        .iter()
        .map(|view| DurableViewPlan {
            group_id: view.group_id,
            view_id: view.view_id,
            plan: &view.plan,
            engine_limits: if view.group_id == bad_group {
                constrained.engine
            } else {
                runtime_limits().1.engine
            },
            catalog_binding: view.catalog_binding.clone(),
        })
        .collect::<Vec<_>>();
    let mut recovered = DurableJoinCount::open_views(
        store.clone(),
        root_path,
        scope(),
        fence(3),
        durable_limits,
        constrained,
        recovered_schemas,
        &recovered_views,
    )
    .await
    .unwrap();
    assert_eq!(recovered.status().accepted_upper, Epoch(1));
    assert_eq!(
        recovered.status_for(bad_group).unwrap().computed_upper,
        Epoch(0)
    );
    assert_eq!(
        recovered.status_for(bad_group).unwrap().published_upper,
        Epoch(0)
    );
    assert_eq!(
        recovered.status_for(bad_group).unwrap().quarantine.unwrap(),
        quarantine
    );
    assert!(
        observed(
            &recovered
                .pin_group_cut(bad_group, Epoch(0))
                .unwrap()
                .read()
                .await
                .unwrap()
        )
        .is_empty()
    );
    let quarantined_reader = recovered
        .reader_for_view(bad_group, ViewId(bad_group.0))
        .unwrap();
    let quarantined_latest = quarantined_reader.pin_latest().await.unwrap();
    assert_eq!(quarantined_latest.publication().upper, Epoch(0));
    assert!(observed(&quarantined_latest.read().await.unwrap()).is_empty());
    drop(quarantined_latest);
    drop(quarantined_reader);
    assert_eq!(
        observed(
            &recovered
                .pin_group_cut(good_group, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&cut.customers, &cut.orders)
    );

    let duplicate = recovered.accept(cut.input.clone()).await.unwrap();
    assert_eq!(duplicate, AcceptResult::Accepted(token));
    assert_eq!(
        recovered.status_for(bad_group).unwrap().quarantine,
        Some(quarantine)
    );

    let mut next_cut = fixture(fence(3), &schemas).remove(1);
    next_cut.input.fence = fence(3);
    let AcceptResult::Accepted(next_token) = recovered.accept(next_cut.input).await.unwrap() else {
        panic!("healthy sibling rejected a later transaction")
    };
    let next = recovered
        .wait_for_group_publication(good_group, next_token)
        .await
        .unwrap();
    assert_eq!(
        observed(&next.read().await.unwrap()),
        expected(&next_cut.customers, &next_cut.orders)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn canceled_input_staging_retries_and_publishes_both_groups() {
    let (plan, schemas) = plans();
    let root = new_dir("shared-batch-cancel");
    let boundaries = local_store_with_boundaries(&root, None);
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    let mut runtime = DurableJoinCount::open_views(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    boundaries.block_input_put.store(true, Ordering::Release);
    let mut pending = Box::pin(runtime.accept(cut.input.clone()));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            () = boundaries.input_put_started.notified() => {}
            result = &mut pending => panic!("input staging did not block: {result:?}"),
        }
    })
    .await
    .unwrap();
    drop(pending);
    assert_eq!(runtime.status().accepted_upper, Epoch(0));

    let AcceptResult::Accepted(token) = runtime.accept(cut.input).await.unwrap() else {
        panic!("retry rejected");
    };
    for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
        let result = runtime
            .wait_for_group_publication(group, token)
            .await
            .unwrap();
        assert_eq!(
            observed(&result.read().await.unwrap()),
            expected(&cut.customers, &cut.orders)
        );
    }
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn canceled_accept_after_root_commit_recovers_both_groups() {
    let (plan, schemas) = plans();
    let root = new_dir("shared-batch-post-cas-cancel");
    let ready = root.join("root-committed");
    let boundaries = local_store_with_boundaries(&root, Some(ready.clone()));
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    let root_path = object_store::path::Path::from("metadata/root");
    let mut runtime = DurableJoinCount::open_views(
        boundaries.store.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    let identity = cut.input.identity;
    boundaries.block_root_put.store(true, Ordering::Release);
    let mut pending = Box::pin(runtime.accept(cut.input.clone()));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            tokio::select! {
                result = &mut pending => panic!("accept returned before the committed response was blocked: {result:?}"),
                () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                    if ready.exists() { break; }
                }
            }
        }
    }).await.unwrap();
    assert_eq!(std::fs::read_to_string(&ready).unwrap(), "metadata/root");
    drop(pending);
    drop(runtime);

    let mut recovered = DurableJoinCount::open_views(
        boundaries.store.clone(),
        root_path,
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &views,
    )
    .await
    .unwrap();
    assert_eq!(recovered.status().accepted_upper, Epoch(1));
    let token = recovered
        .write_token_for_identity(identity)
        .unwrap()
        .unwrap();
    assert_eq!(
        recovered.accept(cut.input).await.unwrap(),
        AcceptResult::Accepted(token)
    );
    for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
        let result = recovered
            .wait_for_group_publication(group, token)
            .await
            .unwrap();
        assert_eq!(
            observed(&result.read().await.unwrap()),
            expected(&cut.customers, &cut.orders)
        );
    }
    assert_eq!(recovered.status().accepted_upper, Epoch(1));
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn shared_batches_reduce_accept_staging_overlap() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    for spare in [true, false] {
        for view_count in [1, 2] {
            let root = new_dir("shared-batch-live");
            let boundaries = local_store_with_boundaries(&root, None);
            let mut runtime = executor.block_on(async {
                let mut runtime = DurableJoinCount::open_views(
                    boundaries.store.clone(),
                    object_store::path::Path::from("metadata/root"),
                    scope(),
                    fence(1),
                    durable_limits,
                    limits,
                    schemas.clone(),
                    &views[views.len() - view_count..],
                )
                .await
                .unwrap();
                runtime
                    .register_generation(CLIENT, GENERATION)
                    .await
                    .unwrap();
                runtime
            });
            let make_input = || {
                let mut input = fixture(fence(1), &schemas).remove(0).input;
                let change = input
                    .changes
                    .iter_mut()
                    .find(|change| change.key.relation == CUSTOMERS && change.after.is_some())
                    .unwrap();
                let Some(Value::BigInt(id)) = change.after.as_ref().unwrap().values().first()
                else {
                    panic!("expected customer id");
                };
                let mut text = String::with_capacity(if spare { 32_768 } else { 16_384 });
                text.push_str(&"x".repeat(16_384));
                let capacity = text.capacity();
                change.after = Some(
                    Row::new(
                        &schemas[0].image,
                        vec![Value::BigInt(*id), Value::Text(text)],
                    )
                    .unwrap(),
                );
                (input, capacity)
            };
            let (baseline_input, baseline_capacity) = make_input();
            let (candidate_input, candidate_capacity) = make_input();
            assert_eq!(baseline_capacity, candidate_capacity);
            if spare {
                assert!(baseline_capacity >= 32_768);
            }

            let baseline = allocation_counter::measure(|| {
                executor.block_on(async {
                    assert!(
                        runtime
                            .admission
                            .check_replay(&baseline_input)
                            .unwrap()
                            .is_none()
                    );
                    validate_input_domain(&baseline_input, &schemas).unwrap();
                    let mut active = Vec::new();
                    active.try_reserve_exact(runtime.views.len()).unwrap();
                    active.extend(runtime.views.keys().copied());
                    let mut old_batches = BTreeMap::new();
                    for group_id in &active {
                        let mut member_changes = BTreeMap::new();
                        for (&view_id, view) in &runtime.views[group_id].views {
                            member_changes.insert(
                                view_id,
                                source_changes(
                                    &baseline_input,
                                    &schemas,
                                    view.sources,
                                    view.engine_limits.input_rows,
                                ),
                            );
                        }
                        old_batches.insert(*group_id, member_changes);
                    }
                    assert!(
                        old_batches
                            .values()
                            .all(|members| members.values().all(Result::is_ok))
                    );
                    boundaries.block_input_put.store(true, Ordering::Release);
                    let mut pending =
                        Box::pin(runtime.admission.accept_with_receipt(baseline_input));
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    () = boundaries.input_put_started.notified() => {}
                    result = &mut pending => panic!("baseline staging did not block: {result:?}"),
                }
            })
            .await
            .unwrap();
                    std::hint::black_box(&old_batches);
                    drop(pending);
                });
            });
            let candidate = allocation_counter::measure(|| {
                executor.block_on(async {
                    boundaries.block_input_put.store(true, Ordering::Release);
                    let mut pending = Box::pin(runtime.accept(candidate_input));
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::select! {
                    () = boundaries.input_put_started.notified() => {}
                    result = &mut pending => panic!("candidate staging did not block: {result:?}"),
                }
            })
            .await
            .unwrap();
                    drop(pending);
                });
            });
            eprintln!(
                "{view_count}-view accept staging caller-thread peak old/new (spare={spare}): {}/{}",
                baseline.bytes_max, candidate.bytes_max,
            );
            if view_count == 2 {
                assert!(baseline.bytes_max >= candidate.bytes_max + 8_192);
            } else {
                assert!(candidate.bytes_max <= baseline.bytes_max + 4_096);
            }
            assert_eq!(runtime.status().accepted_upper, Epoch(0));
            drop(runtime);
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}

#[tokio::test]
async fn opposite_source_orientations_publish_and_recover() {
    let (forward, schemas) = plans();
    let reverse = bind_join(
        "SELECT c.region, COUNT(*) AS order_count, SUM(o.amount) AS revenue FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region;",
        &[
            Relation { id: CUSTOMERS, name: "customers", schema: &schemas[0].image },
            Relation { id: ORDERS, name: "orders", schema: &schemas[1].image },
        ],
    ).unwrap();
    let (durable_limits, limits) = runtime_limits();
    let mut views = quarantine_views(&forward, limits.engine, limits.engine);
    views[1].plan = &reverse;
    let root = new_dir("opposite-source-orientations");
    let store = local_store(&root);
    let path = object_store::path::Path::from("metadata/root");
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        path.clone(),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    assert_eq!(
        runtime.views[&BAD_QUARANTINE_GROUP]
            .views
            .values()
            .next()
            .unwrap()
            .sources,
        (CUSTOMERS, ORDERS)
    );
    assert_eq!(
        runtime.views[&PublicationGroupId(scope().stream)]
            .views
            .values()
            .next()
            .unwrap()
            .sources,
        (ORDERS, CUSTOMERS)
    );
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cuts = fixture(fence(1), &schemas);
    for cut in &cuts[..2] {
        let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
            panic!("valid input rejected")
        };
        for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
            let publication = runtime
                .wait_for_group_publication(group, token)
                .await
                .unwrap();
            assert_eq!(
                observed(&publication.read().await.unwrap()),
                expected(&cut.customers, &cut.orders)
            );
        }
    }
    drop(runtime);
    let recovered = DurableJoinCount::open_views(
        store,
        path,
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &views,
    )
    .await
    .unwrap();
    for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
        let publication = recovered.pin_group_cut(group, Epoch(2)).unwrap();
        assert_eq!(
            observed(&publication.read().await.unwrap()),
            expected(&cuts[1].customers, &cuts[1].orders)
        );
    }
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn shared_source_batch_preserves_each_groups_input_limit() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let default_group = PublicationGroupId(scope().stream);
    for bad_first in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut bad_limits = limits.engine;
        bad_limits.input_rows = 1;
        let (first, second) = if bad_first {
            (bad_limits, limits.engine)
        } else {
            (limits.engine, bad_limits)
        };
        let views = quarantine_views(&plan, first, second);
        let mut runtime = DurableJoinCount::open_views(
            store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &views,
        )
        .await
        .unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let cut = fixture(fence(1), &schemas).remove(0);
        let AcceptResult::Accepted(token) = runtime.accept(cut.input).await.unwrap() else {
            panic!("valid input rejected");
        };
        let (bad, good) = if bad_first {
            (BAD_QUARANTINE_GROUP, default_group)
        } else {
            (default_group, BAD_QUARANTINE_GROUP)
        };
        assert_eq!(
            runtime.status_for(bad).unwrap().quarantine.unwrap().code,
            QuarantineCode::ResourceLimit
        );
        let result = runtime
            .wait_for_group_publication(good, token)
            .await
            .unwrap();
        assert_eq!(
            observed(&result.read().await.unwrap()),
            expected(&cut.customers, &cut.orders)
        );
    }
}

#[tokio::test]
async fn staged_record_enforces_remaining_encoding_budget() {
    let (sum_plan, schemas) = plans();
    let count_plan = count_plan(&schemas);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (durable_limits, limits) = runtime_limits();
    let views = coupled_quarantine_views(&count_plan, &sum_plan, limits.engine, limits.engine);
    let mut runtime = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(token) = runtime.accept(cut.input).await.unwrap() else {
        panic!("W1-G input rejected");
    };
    runtime.wait_for_publication(token).await.unwrap();
    runtime
        .wait_for_view_publication(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, token)
        .await
        .unwrap();
    let mut early_rejections = Vec::new();
    for group_id in [PublicationGroupId(scope().stream), COUPLED_QUARANTINE_GROUP] {
        let group = &runtime.views[&group_id];
        let (expected, _, materialized) =
            stage_group_record(group, limits.max_snapshot_bytes, runtime.max_group_members)
                .unwrap();
        eprintln!(
            "stage group members={} materialized={} serialized={}",
            group.views.len(),
            materialized,
            expected.len()
        );
        assert!(materialized + 1 >= expected.len());
        let rejected = allocation_counter::measure(|| {
            assert!(matches!(
                stage_group_record(group, materialized + 1, runtime.max_group_members),
                Err(RuntimeError::ResourceLimit)
            ));
        });
        let complete = allocation_counter::measure(|| {
            std::hint::black_box(
                stage_group_record(group, limits.max_snapshot_bytes, runtime.max_group_members)
                    .unwrap(),
            );
        });
        eprintln!(
            "encoding allocation rejected={} complete={}",
            rejected.bytes_total, complete.bytes_total
        );
        early_rejections
            .push(rejected.bytes_total < complete.bytes_total - complete.bytes_total / 4);
        let exact = materialized + expected.len();
        let (retried, _, _) = stage_group_record(group, exact, runtime.max_group_members).unwrap();
        assert_eq!(retried, expected);
        assert!(matches!(
            stage_group_record(group, exact - 1, runtime.max_group_members),
            Err(RuntimeError::ResourceLimit)
        ));
        let (after, _, _) = stage_group_record(group, exact, runtime.max_group_members).unwrap();
        assert_eq!(after, expected);
    }
    assert_eq!(early_rejections, [true, true]);
}

#[tokio::test]
async fn explicit_only_group_opens_publishes_and_reconstructs_without_legacy_group() {
    let (sum_plan, schemas) = plans();
    let count_plan = count_plan(&schemas);
    let root = new_dir("explicit-only-group");
    let store = local_store(&root);
    let (durable_limits, limits) = runtime_limits();
    let views = coupled_quarantine_views(&count_plan, &sum_plan, limits.engine, limits.engine);
    let explicit = &views[..2];
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        explicit,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    let count = runtime
        .wait_for_view_publication(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, token)
        .await
        .unwrap();
    assert_eq!(
        observed_counts(&count.read().await.unwrap()),
        expected_counts(&cut.customers, &cut.orders)
    );
    assert_eq!(
        runtime
            .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_BAD_VIEW, Epoch(1))
            .unwrap()
            .publication()
            .upper,
        Epoch(1)
    );
    drop(runtime);

    let (reconstructed, reconstructed_schemas) = DurableJoinCount::reconstruct_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(reconstructed.len(), 2);
    assert_eq!(reconstructed_schemas, schemas);
    let recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        explicit,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered
            .status_for(COUPLED_QUARANTINE_GROUP)
            .unwrap()
            .published_upper,
        Epoch(1)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn explicit_only_reopen_rejects_an_omitted_configured_legacy_group() {
    let (sum_plan, schemas) = plans();
    let count_plan = count_plan(&schemas);
    let root = new_dir("omitted-legacy-group");
    let store = local_store(&root);
    let (durable_limits, limits) = runtime_limits();
    let views = coupled_quarantine_views(&count_plan, &sum_plan, limits.engine, limits.engine);
    drop(
        DurableJoinCount::open(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &sum_plan,
        )
        .await
        .unwrap(),
    );
    assert!(matches!(
        DurableJoinCount::open_views(
            store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            limits,
            schemas,
            &views[..2],
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn named_default_open_persists_plan_and_catalog_in_one_group_commit() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let root_path = object_store::path::Path::from("metadata/named-default-atomic");
    let schema_id = rock_meta::SchemaId([70; 16]);
    let mut admission = DurableAdmission::open(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
    )
    .await
    .unwrap();
    admission
        .create_catalog_schema(schema_id, "analytics", 1, 1)
        .await
        .unwrap();
    let before_open = admission.revision();
    drop(admission);

    let views = [DurableViewPlan {
        group_id: PublicationGroupId(scope().stream),
        view_id: ViewId(scope().stream),
        plan: &plan,
        engine_limits: limits.engine,
        catalog_binding: Some(CatalogViewBinding {
            schema_id,
            schema_name: "analytics".to_owned(),
            view_name: "orders".to_owned(),
            view_id: ViewId(scope().stream),
        }),
    }];
    let runtime = DurableJoinCount::open_views(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &views,
    )
    .await
    .unwrap();
    // Owner advance, group registration, epoch recording, and empty-cut publication.
    assert_eq!(runtime.admission.revision(), before_open + 5);
    let catalog = DurableAdmission::read_catalog(store, root_path, scope(), durable_limits)
        .await
        .unwrap();
    assert_eq!(catalog.views.len(), 1);
    assert_eq!(catalog.views[0].view_id, ViewId(scope().stream));
    drop(runtime);
}

#[tokio::test]
async fn named_catalog_reopens_plans_and_keeps_group_lifecycle_atomic() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let root = new_dir("named-catalog-reopen");
    let store = local_store(&root);
    let root_path = object_store::path::Path::from("metadata/root");
    let schema_id = rock_meta::SchemaId([71; 16]);
    let default_group = PublicationGroupId(scope().stream);
    let default_view = ViewId(scope().stream);
    let sibling_group = PublicationGroupId([72; 16]);
    let sibling_view = ViewId([73; 16]);
    let sibling_view_2 = ViewId([74; 16]);
    let unnamed = [
        DurableViewPlan {
            group_id: default_group,
            view_id: default_view,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: sibling_group,
            view_id: sibling_view,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: sibling_group,
            view_id: sibling_view_2,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
    ];
    let mut first_owner = DurableJoinCount::open_views(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &unnamed,
    )
    .await
    .unwrap();
    first_owner
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    first_owner
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    let default_binding = CatalogViewBinding {
        schema_id,
        schema_name: "analytics".to_owned(),
        view_name: "default_count".to_owned(),
        view_id: default_view,
    };
    let oversized_bindings = vec![default_binding.clone(); durable_limits.max_group_members + 1];
    let revision_before_oversized = first_owner.admission.revision();
    assert!(matches!(
        first_owner
            .create_catalog_views(default_group, &oversized_bindings)
            .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::ResourceLimit)
    ));
    assert_eq!(first_owner.admission.revision(), revision_before_oversized);
    first_owner
        .create_catalog_views(default_group, std::slice::from_ref(&default_binding))
        .await
        .unwrap();
    assert!(matches!(
        first_owner
            .create_catalog_views(
                sibling_group,
                &[CatalogViewBinding {
                    schema_id,
                    schema_name: "analytics".to_owned(),
                    view_name: "sibling_count".to_owned(),
                    view_id: sibling_view,
                }],
            )
            .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Conflict)
    ));
    first_owner
        .create_catalog_views(
            sibling_group,
            &[
                CatalogViewBinding {
                    schema_id,
                    schema_name: "analytics".to_owned(),
                    view_name: "sibling_count".to_owned(),
                    view_id: sibling_view,
                },
                CatalogViewBinding {
                    schema_id,
                    schema_name: "analytics".to_owned(),
                    view_name: "sibling_count_copy".to_owned(),
                    view_id: sibling_view_2,
                },
            ],
        )
        .await
        .unwrap();
    let first = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(first_token) = first_owner.accept(first.input).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    first_owner
        .wait_for_view_publication(default_group, default_view, first_token)
        .await
        .unwrap();
    first_owner
        .wait_for_view_publication(sibling_group, sibling_view, first_token)
        .await
        .unwrap();
    drop(first_owner);

    let (reconstructed, reconstructed_schemas) = DurableJoinCount::reconstruct_views(
        store.clone(),
        root_path.clone(),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(reconstructed_schemas, schemas);
    assert_eq!(reconstructed.len(), 3);
    assert!(reconstructed.iter().all(|view| {
        view.catalog_binding.as_ref().is_some_and(|binding| {
            binding.schema_id == schema_id && binding.schema_name == "analytics"
        })
    }));
    let catalog =
        DurableAdmission::read_catalog(store.clone(), root_path.clone(), scope(), durable_limits)
            .await
            .unwrap();
    assert_eq!(catalog.schemas.len(), 1);
    assert_eq!(catalog.schemas[0].id, schema_id);
    assert_eq!(catalog.views.len(), 3);
    assert!(catalog.views.iter().all(|view| !view.dropped));

    let mut reopened = DurableJoinCount::open_reconstructed_views(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas.clone(),
        &reconstructed,
    )
    .await
    .unwrap();
    let pinned = reopened
        .pin_view_cut(default_group, default_view, Epoch(1))
        .unwrap();
    reopened
        .drop_publication_group(default_group)
        .await
        .unwrap();
    assert!(matches!(
        reopened.pin_view_cut(default_group, default_view, Epoch(1)),
        Err(RuntimeError::ViewDropped)
    ));
    let revision = reopened.admission.revision();
    reopened
        .create_catalog_views(
            default_group,
            &[CatalogViewBinding {
                schema_id,
                schema_name: "analytics".to_owned(),
                view_name: "default_count".to_owned(),
                view_id: default_view,
            }],
        )
        .await
        .unwrap();
    assert_eq!(reopened.admission.revision(), revision);
    assert_eq!(
        observed(&pinned.read().await.unwrap()),
        expected(
            &fixture(fence(1), &schemas)[0].customers,
            &fixture(fence(1), &schemas)[0].orders
        )
    );

    let mut second = fixture(fence(2), &schemas).remove(1);
    second.input.fence = fence(2);
    let AcceptResult::Accepted(second_token) = reopened.accept(second.input).await.unwrap() else {
        panic!("sibling progress input was rejected")
    };
    let sibling_result = reopened
        .wait_for_view_publication(sibling_group, sibling_view, second_token)
        .await
        .unwrap();
    assert_eq!(
        observed(&sibling_result.read().await.unwrap()),
        expected(&second.customers, &second.orders)
    );
    reopened
        .drop_publication_group(sibling_group)
        .await
        .unwrap();
    reopened.drop_catalog_schema(schema_id).await.unwrap();
    let retired_catalog =
        DurableAdmission::read_catalog(store.clone(), root_path.clone(), scope(), durable_limits)
            .await
            .unwrap();
    assert!(retired_catalog.schemas[0].dropped);
    assert!(retired_catalog.views.iter().all(|view| view.dropped));
    let revision = reopened.admission.revision();
    reopened
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    assert_eq!(reopened.admission.revision(), revision);
    assert!(matches!(
        reopened.create_catalog_schema(rock_meta::SchemaId([75; 16]), "analytics").await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Conflict)
    ));
    drop(reopened);

    let retired = DurableJoinCount::open_views(
        store,
        root_path,
        scope(),
        fence(3),
        durable_limits,
        limits,
        schemas,
        &[],
    )
    .await
    .unwrap();
    assert!(retired.status_for(default_group).unwrap().dropped);
    drop(retired);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn dropped_groups_keep_acquired_pins_and_recover_as_tombstones() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let root_path = object_store::path::Path::from("metadata/root");
    let default_group = PublicationGroupId(scope().stream);
    let default_view = ViewId(scope().stream);
    let sibling_group = PublicationGroupId([211; 16]);
    let sibling_view = ViewId([212; 16]);
    let sibling_view_2 = ViewId([213; 16]);
    let views = [
        DurableViewPlan {
            group_id: default_group,
            view_id: default_view,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: sibling_group,
            view_id: sibling_view,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: sibling_group,
            view_id: sibling_view_2,
            plan: &plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        },
    ];
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: false,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let store_ref: Arc<dyn ObjectStore> = store.clone();
    let mut runtime = DurableJoinCount::open_views(
        store_ref.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let mut cuts = fixture(fence(1), &schemas);
    let first_cut = cuts.remove(0);
    let AcceptResult::Accepted(first_token) = runtime.accept(first_cut.input).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    let acquired_before_drop = runtime
        .wait_for_view_publication(default_group, default_view, first_token)
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .admission
            .drop_publication_group(default_group, 0, 1, None)
            .await,
        Err(DurableError::Fenced)
    ));
    let head = runtime
        .admission
        .group_publications(default_group)
        .last()
        .unwrap()
        .id;
    assert!(matches!(
        runtime
            .admission
            .drop_publication_group(default_group, 1, 1, None)
            .await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        runtime
            .admission
            .drop_publication_group(default_group, 1, 2, Some(head))
            .await,
        Err(DurableError::Conflict)
    ));
    store.armed.store(true, Ordering::Release);
    runtime.drop_publication_group(default_group).await.unwrap();
    assert!(!store.armed.load(Ordering::Acquire));
    assert!(runtime.status_for(default_group).unwrap().dropped);
    assert_eq!(
        runtime.admission.group_replay_floor(default_group).unwrap(),
        Some(Epoch(0))
    );
    assert!(matches!(
        runtime.pin_view_cut(default_group, default_view, Epoch(1)),
        Err(RuntimeError::ViewDropped)
    ));
    assert_eq!(
        observed(&acquired_before_drop.read().await.unwrap()),
        expected(&first_cut.customers, &first_cut.orders)
    );
    drop(acquired_before_drop);
    drop(runtime);

    let mut restarted = DurableJoinCount::open_views(
        store_ref.clone(),
        root_path.clone(),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas.clone(),
        &views[1..],
    )
    .await
    .unwrap();
    assert!(restarted.status_for(default_group).unwrap().dropped);
    let recovered_sibling = restarted
        .pin_view_cut(sibling_group, sibling_view, Epoch(1))
        .unwrap();
    assert_eq!(
        observed(&recovered_sibling.read().await.unwrap()),
        expected(&first_cut.customers, &first_cut.orders)
    );
    let recovered_sibling_2 = restarted
        .pin_view_cut(sibling_group, sibling_view_2, Epoch(1))
        .unwrap();
    assert_eq!(
        observed(&recovered_sibling_2.read().await.unwrap()),
        expected(&first_cut.customers, &first_cut.orders)
    );
    let mut second_cut = cuts.remove(0);
    second_cut.input.fence = fence(2);
    let AcceptResult::Accepted(second_token) = restarted.accept(second_cut.input).await.unwrap()
    else {
        panic!("post-restart W1-G input was rejected")
    };
    let sibling = restarted
        .wait_for_view_publication(sibling_group, sibling_view, second_token)
        .await
        .unwrap();
    let retired_reader = restarted
        .reader_for_view(sibling_group, sibling_view)
        .unwrap();
    assert_eq!(
        observed(&sibling.read().await.unwrap()),
        expected(&second_cut.customers, &second_cut.orders)
    );
    assert_eq!(
        observed(
            &restarted
                .pin_view_cut(sibling_group, sibling_view_2, Epoch(2))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&second_cut.customers, &second_cut.orders)
    );
    restarted
        .drop_publication_group(sibling_group)
        .await
        .unwrap();
    assert!(matches!(
        restarted.pin_view_cut(sibling_group, sibling_view_2, Epoch(2)),
        Err(RuntimeError::ViewDropped)
    ));
    assert!(matches!(
        retired_reader.pin_latest().await,
        Err(RuntimeError::ViewDropped)
    ));
    drop(sibling);
    drop(recovered_sibling);
    drop(recovered_sibling_2);
    drop(restarted);

    let (reconstructed, reconstructed_schemas) = DurableJoinCount::reconstruct_views(
        store_ref.clone(),
        root_path.clone(),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert!(reconstructed.is_empty());
    assert_eq!(reconstructed_schemas, schemas);
    let reused_view = [DurableViewPlan {
        group_id: PublicationGroupId([214; 16]),
        view_id: default_view,
        plan: &plan,
        engine_limits: limits.engine,
        catalog_binding: None,
    }];
    assert!(matches!(
        DurableJoinCount::open_views(
            store_ref.clone(),
            root_path.clone(),
            scope(),
            fence(3),
            durable_limits,
            limits,
            schemas.clone(),
            &reused_view,
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    let mut recovered = DurableJoinCount::open_views(
        store_ref,
        root_path,
        scope(),
        fence(3),
        durable_limits,
        limits,
        schemas,
        &[],
    )
    .await
    .unwrap();
    assert!(recovered.status().dropped);
    assert_eq!(recovered.status().accepted_upper, Epoch(2));
    assert!(recovered.status_for(sibling_group).unwrap().dropped);
    assert!(matches!(
        recovered.pin_cut(Epoch(1)),
        Err(RuntimeError::ViewDropped)
    ));
    assert!(matches!(
        recovered.publish_pending().await,
        Err(RuntimeError::ViewDropped)
    ));
    recovered
        .drop_publication_group(default_group)
        .await
        .unwrap();
    drop(recovered);
}

#[tokio::test]
async fn coupled_member_failure_keeps_nonempty_group_cut_and_sibling_recovers() {
    let (sum_plan, schemas) = plans();
    let count_plan = count_plan(&schemas);
    let root = new_dir("durable-coupled-quarantine");
    let store = local_store(&root);
    let (durable_limits, limits) = runtime_limits();
    let mut bad_limits = limits.engine;
    bad_limits.output_rows = 2;
    let views = coupled_quarantine_views(&count_plan, &sum_plan, bad_limits, limits.engine);
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let cuts = fixture(fence(1), &schemas);
    let first = &cuts[0];
    let quarantined_reader = runtime
        .reader_for_view(COUPLED_QUARANTINE_GROUP, COUPLED_BAD_VIEW)
        .unwrap();
    let AcceptResult::Accepted(first_token) = runtime.accept(first.input.clone()).await.unwrap()
    else {
        panic!("accepted W1-G input was rejected")
    };
    let first_count = runtime
        .wait_for_view_publication(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, first_token)
        .await
        .unwrap();
    assert_eq!(
        observed_counts(&first_count.read().await.unwrap()),
        expected_counts(&first.customers, &first.orders)
    );
    assert_eq!(
        observed(
            &runtime
                .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_BAD_VIEW, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&first.customers, &first.orders)
    );
    let first_sibling = runtime
        .wait_for_view_publication(
            PublicationGroupId(scope().stream),
            ViewId(scope().stream),
            first_token,
        )
        .await
        .unwrap();
    assert_eq!(
        observed_counts(&first_sibling.read().await.unwrap()),
        expected_counts(&first.customers, &first.orders)
    );

    let second = &cuts[1];
    let new_customer = Row::new(
        &schemas[0].image,
        vec![Value::BigInt(3), Value::Text("East".into())],
    )
    .unwrap();
    let customer_add = BTreeMap::from([(3, new_customer)]);
    let decimal = DecimalType::new(18, 2).unwrap();
    let order_add = BTreeMap::from([
        (
            201,
            Row::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(201),
                    Value::BigInt(3),
                    Value::Decimal(Decimal::new(decimal, 100).unwrap()),
                ],
            )
            .unwrap(),
        ),
        (
            202,
            Row::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(202),
                    Value::BigInt(3),
                    Value::Decimal(Decimal::new(decimal, 200).unwrap()),
                ],
            )
            .unwrap(),
        ),
    ]);
    let mut next_input = second.input.clone();
    next_input.changes.extend(pk_changes(
        CUSTOMERS,
        &schemas[0].key,
        &BTreeMap::new(),
        &customer_add,
    ));
    next_input.changes.extend(pk_changes(
        ORDERS,
        &schemas[1].key,
        &BTreeMap::new(),
        &order_add,
    ));
    let mut next_customers = second.customers.clone();
    next_customers.extend(customer_add);
    let mut next_orders = second.orders.clone();
    next_orders.extend(order_add);
    let AcceptResult::Accepted(token) = runtime.accept(next_input).await.unwrap() else {
        panic!("accepted grouped input was rejected")
    };
    let quarantine = runtime
        .status_for(COUPLED_QUARANTINE_GROUP)
        .unwrap()
        .quarantine
        .unwrap();
    assert_eq!(quarantine.failed_epoch, Epoch(1));
    assert_eq!(quarantine.code, QuarantineCode::ResourceLimit);
    assert_eq!(
        runtime
            .status_for(COUPLED_QUARANTINE_GROUP)
            .unwrap()
            .published_upper,
        Epoch(1)
    );
    assert!(matches!(
        runtime
            .wait_for_view_publication(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, token)
            .await,
        Err(RuntimeError::ViewQuarantined {
            published_upper: Epoch(1),
            ..
        })
    ));
    assert_eq!(
        observed(
            &quarantined_reader
                .pin_latest()
                .await
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&first.customers, &first.orders)
    );

    assert_eq!(
        observed_counts(
            &runtime
                .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected_counts(&first.customers, &first.orders)
    );
    assert_eq!(
        observed(
            &runtime
                .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_BAD_VIEW, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&first.customers, &first.orders)
    );
    let sibling = runtime
        .wait_for_view_publication(
            PublicationGroupId(scope().stream),
            ViewId(scope().stream),
            token,
        )
        .await
        .unwrap();
    assert_eq!(
        observed_counts(&sibling.read().await.unwrap()),
        expected_counts(&next_customers, &next_orders)
    );
    drop(runtime);

    let recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &views,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered
            .status_for(COUPLED_QUARANTINE_GROUP)
            .unwrap()
            .quarantine,
        Some(quarantine)
    );
    assert_eq!(
        recovered
            .status_for(COUPLED_QUARANTINE_GROUP)
            .unwrap()
            .published_upper,
        Epoch(1)
    );
    assert_eq!(
        observed_counts(
            &recovered
                .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_GOOD_VIEW, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected_counts(&first.customers, &first.orders)
    );
    assert_eq!(
        observed(
            &recovered
                .pin_view_cut(COUPLED_QUARANTINE_GROUP, COUPLED_BAD_VIEW, Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&first.customers, &first.orders)
    );
    assert_eq!(
        observed_counts(
            &recovered
                .pin_view_cut(
                    PublicationGroupId(scope().stream),
                    ViewId(scope().stream),
                    Epoch(2),
                )
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected_counts(&next_customers, &next_orders)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn quarantine_replay_quota_expires_on_accepted_segment_boundary() {
    let (plan, schemas) = plans();
    let root = new_dir("quarantine-replay-quota");
    let store = local_store(&root);
    let (mut durable_limits, mut constrained) = runtime_limits();
    durable_limits.max_quarantine_retained_segments = 2;
    constrained.engine.state_rows = 1;
    let views = quarantine_views(&plan, constrained.engine, runtime_limits().1.engine);
    let bad_group = BAD_QUARANTINE_GROUP;
    let good_group = PublicationGroupId(scope().stream);
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let first = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(failed_token) = runtime.accept(first.input).await.unwrap() else {
        panic!("accepted W1-G input was rejected")
    };
    let initial = runtime.status_for(bad_group).unwrap().quarantine.unwrap();
    assert_eq!(initial.failed_epoch, Epoch(0));
    assert_eq!(initial.retained_until, Epoch(2));
    assert_eq!(
        initial.replay_state,
        rock_meta::ReplayState::IncrementalRetained
    );
    assert_eq!(
        runtime.admission.group_replay_floor(bad_group).unwrap(),
        Some(Epoch(0))
    );
    runtime
        .wait_for_group_publication(good_group, failed_token)
        .await
        .unwrap();

    let empty_input = |sequence| InputTransaction {
        identity: InputIdentity {
            client: CLIENT,
            generation: GENERATION,
            sequence: Sequence(sequence),
        },
        fence: fence(1),
        schemas: schemas.to_vec(),
        source_transaction: None,
        changes: Vec::new(),
    };
    let AcceptResult::Accepted(at_quota) = runtime.accept(empty_input(1)).await.unwrap() else {
        panic!("input at the replay quota boundary was rejected")
    };
    runtime
        .wait_for_group_publication(good_group, at_quota)
        .await
        .unwrap();
    assert_eq!(
        runtime
            .status_for(bad_group)
            .unwrap()
            .quarantine
            .unwrap()
            .replay_state,
        rock_meta::ReplayState::BackfillRequired
    );
    assert_eq!(
        runtime.admission.group_replay_floor(bad_group).unwrap(),
        None
    );

    let AcceptResult::Accepted(past_quota) = runtime.accept(empty_input(2)).await.unwrap() else {
        panic!("input beyond the replay quota was rejected")
    };
    runtime
        .wait_for_group_publication(good_group, past_quota)
        .await
        .unwrap();
    assert_eq!(
        runtime
            .status_for(bad_group)
            .unwrap()
            .quarantine
            .unwrap()
            .replay_state,
        rock_meta::ReplayState::BackfillRequired
    );
    assert_eq!(
        runtime.admission.group_replay_floor(bad_group).unwrap(),
        None
    );
    assert_eq!(
        runtime.status_for(good_group).unwrap().published_upper,
        Epoch(3)
    );
    assert!(matches!(
        runtime
            .wait_for_group_publication(bad_group, failed_token)
            .await,
        Err(RuntimeError::ViewQuarantined {
            published_upper: Epoch(0),
            ..
        })
    ));
    drop(runtime);

    let recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        constrained,
        schemas,
        &views,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered
            .status_for(bad_group)
            .unwrap()
            .quarantine
            .unwrap()
            .replay_state,
        rock_meta::ReplayState::BackfillRequired
    );
    assert_eq!(
        recovered.admission.group_replay_floor(bad_group).unwrap(),
        None
    );
    assert_eq!(
        recovered.status_for(bad_group).unwrap().published_upper,
        Epoch(0)
    );
    assert_eq!(
        recovered.status_for(good_group).unwrap().published_upper,
        Epoch(3)
    );
    assert!(
        observed(
            &recovered
                .pin_group_cut(bad_group, Epoch(0))
                .unwrap()
                .read()
                .await
                .unwrap()
        )
        .is_empty()
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn dropped_quarantine_releases_replay_floor_at_retention_boundary() {
    let (plan, schemas) = plans();
    let root = new_dir("dropped-quarantine-expiry");
    let store = local_store(&root);
    let (mut durable_limits, mut constrained) = runtime_limits();
    durable_limits.max_quarantine_retained_segments = 2;
    constrained.engine.state_rows = 1;
    let views = quarantine_views(&plan, constrained.engine, runtime_limits().1.engine);
    let bad_group = BAD_QUARANTINE_GROUP;
    let good_group = PublicationGroupId(scope().stream);
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let first = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(first_token) = runtime.accept(first.input).await.unwrap() else {
        panic!("accepted W1-G input was rejected")
    };
    runtime
        .wait_for_group_publication(good_group, first_token)
        .await
        .unwrap();
    runtime.drop_publication_group(bad_group).await.unwrap();
    assert_eq!(
        runtime.admission.group_replay_floor(bad_group).unwrap(),
        Some(Epoch(0))
    );

    let next = InputTransaction {
        identity: InputIdentity {
            client: CLIENT,
            generation: GENERATION,
            sequence: Sequence(1),
        },
        fence: fence(1),
        schemas: schemas.to_vec(),
        source_transaction: None,
        changes: Vec::new(),
    };
    let AcceptResult::Accepted(next_token) = runtime.accept(next).await.unwrap() else {
        panic!("input at the replay quota boundary was rejected")
    };
    runtime
        .wait_for_group_publication(good_group, next_token)
        .await
        .unwrap();
    assert!(runtime.status_for(bad_group).unwrap().dropped);
    assert_eq!(
        runtime.admission.group_replay_floor(bad_group).unwrap(),
        None
    );
    drop(runtime);

    let recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        constrained,
        schemas,
        &views[1..],
    )
    .await
    .unwrap();
    assert!(recovered.status_for(bad_group).unwrap().dropped);
    assert_eq!(
        recovered.admission.group_replay_floor(bad_group).unwrap(),
        None
    );
    assert_eq!(
        observed(
            &recovered
                .pin_group_cut(good_group, Epoch(2))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&first.customers, &first.orders)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn publication_group_plans_reconstruct_from_descriptors() {
    let (plan, schemas) = plans();
    let root = new_dir("group-plan-reconstruction");
    let store = local_store(&root);
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    let initial = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    drop(initial);

    let (reconstructed, reconstructed_schemas) = DurableJoinCount::reconstruct_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(reconstructed_schemas, schemas);
    assert_eq!(reconstructed.len(), 2);
    assert_eq!(
        reconstructed
            .iter()
            .map(|view| (view.group_id, view.view_id))
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            (BAD_QUARANTINE_GROUP, ViewId(BAD_QUARANTINE_GROUP.0)),
            (PublicationGroupId(scope().stream), ViewId(scope().stream),),
        ])
    );
    assert!(reconstructed.iter().all(|view| view.plan == plan));
    let reconstructed_views: Vec<_> = reconstructed
        .iter()
        .map(|view| DurableViewPlan {
            group_id: view.group_id,
            view_id: view.view_id,
            plan: &view.plan,
            engine_limits: limits.engine,
            catalog_binding: view.catalog_binding.clone(),
        })
        .collect();
    let reopened = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        reconstructed_schemas,
        &reconstructed_views,
    )
    .await
    .unwrap();
    assert_eq!(reopened.status().published_upper, Epoch(0));
    for view in reconstructed_views {
        assert_eq!(
            reopened.status_for(view.group_id).unwrap().published_upper,
            Epoch(0)
        );
    }
    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn covered_quarantine_wait_uses_published_upper_before_failure_epoch() {
    let (plan, schemas) = plans();
    let root = new_dir("quarantine-wait-boundary");
    let store = local_store(&root);
    let (mut durable_limits, mut limits) = runtime_limits();
    durable_limits.max_input_segments = 64;
    durable_limits.max_manifest_bytes = 256 * 1024;
    durable_limits.admission.max_outcomes = 64;
    limits.engine.state_rows = 1;
    let bad_group = BAD_QUARANTINE_GROUP;
    let good_group = PublicationGroupId(scope().stream);
    let views = quarantine_views(&plan, limits.engine, runtime_limits().1.engine);
    let input = |sequence| InputTransaction {
        identity: InputIdentity {
            client: CLIENT,
            generation: GENERATION,
            sequence: Sequence(sequence),
        },
        fence: fence(1),
        schemas: schemas.to_vec(),
        source_transaction: None,
        changes: Vec::new(),
    };
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let mut covered = None;
    for sequence in 0..43u64 {
        let AcceptResult::Accepted(token) = runtime.accept(input(sequence)).await.unwrap() else {
            panic!("empty transaction was rejected")
        };
        runtime
            .wait_for_group_publication(bad_group, token)
            .await
            .unwrap();
        runtime
            .wait_for_group_publication(good_group, token)
            .await
            .unwrap();
        if sequence == 42 {
            covered = Some(token);
        }
    }
    assert_eq!(
        runtime.status_for(bad_group).unwrap().published_upper,
        Epoch(43)
    );

    let mut uncovered = Vec::new();
    for sequence in 43..46u64 {
        let receipt = runtime
            .admission
            .accept_with_receipt(input(sequence))
            .await
            .unwrap();
        assert_eq!(
            receipt.outcome,
            Outcome::Accepted {
                position: Epoch(sequence)
            }
        );
        uncovered.push(WriteToken {
            scope: scope(),
            identity: receipt.identity,
            position: Epoch(sequence),
            digest: receipt.digest,
        });
    }
    let parent = runtime
        .admission
        .group_publications(bad_group)
        .last()
        .map(|publication| publication.id);
    runtime
        .admission
        .quarantine_group(
            bad_group,
            fence(1).owner_generation,
            parent,
            1,
            Epoch(45),
            QuarantineCode::ResourceLimit,
            [9; 32],
        )
        .await
        .unwrap();
    drop(runtime);

    let mut recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas,
        &views,
    )
    .await
    .unwrap();
    assert_eq!(recovered.status().accepted_upper, Epoch(46));
    assert_eq!(
        recovered.status_for(bad_group).unwrap().published_upper,
        Epoch(43)
    );
    assert_eq!(
        recovered.status_for(good_group).unwrap().published_upper,
        Epoch(46)
    );

    let covered = recovered
        .wait_for_group_publication(bad_group, covered.unwrap())
        .await
        .unwrap();
    assert_eq!(covered.publication().upper, Epoch(43));
    assert!(observed(&covered.read().await.unwrap()).is_empty());
    for &token in &uncovered {
        let Err(RuntimeError::ViewQuarantined {
            published_upper,
            quarantine,
        }) = recovered.wait_for_group_publication(bad_group, token).await
        else {
            panic!("wait beyond the quarantined head did not fail immediately")
        };
        assert_eq!(published_upper, Epoch(43));
        assert_eq!(quarantine.failed_epoch, Epoch(45));
    }
    let sibling = recovered
        .wait_for_group_publication(good_group, *uncovered.last().unwrap())
        .await
        .unwrap();
    assert_eq!(sibling.publication().upper, Epoch(46));
    assert!(observed(&sibling.read().await.unwrap()).is_empty());
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn publication_serialization_resource_failure_quarantines_group_durably() {
    let (plan, schemas) = plans();
    let root = new_dir("publication-stage-quarantine");
    let store = local_store(&root);
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    runtime.limits.max_snapshot_bytes = 1;
    let genesis_error = runtime
        .stage_and_publish(BAD_QUARANTINE_GROUP, Epoch(0))
        .await
        .unwrap_err();
    assert!(is_publication_resource_limit(&genesis_error));
    assert!(
        runtime
            .status_for(BAD_QUARANTINE_GROUP)
            .unwrap()
            .quarantine
            .is_none()
    );
    runtime.limits.max_snapshot_bytes = limits.max_snapshot_bytes;
    let cut = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    let sibling = runtime
        .wait_for_group_publication(PublicationGroupId(scope().stream), token)
        .await
        .unwrap();
    assert_eq!(
        observed(&sibling.read().await.unwrap()),
        expected(&cut.customers, &cut.orders)
    );
    runtime.limits.max_snapshot_bytes = 1;
    let Err(RuntimeError::ViewQuarantined {
        published_upper: Epoch(0),
        quarantine,
    }) = runtime
        .wait_for_group_publication(BAD_QUARANTINE_GROUP, token)
        .await
    else {
        panic!("publication-stage resource failure did not quarantine")
    };
    assert_eq!(quarantine.failed_epoch, Epoch(0));
    assert_eq!(quarantine.code, QuarantineCode::ResourceLimit);
    assert_eq!(
        runtime.status_for(BAD_QUARANTINE_GROUP).unwrap().quarantine,
        Some(quarantine)
    );
    drop(runtime);

    let recovered = DurableJoinCount::open_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered
            .status_for(BAD_QUARANTINE_GROUP)
            .unwrap()
            .quarantine,
        Some(quarantine)
    );
    assert_eq!(
        recovered
            .status_for(PublicationGroupId(scope().stream))
            .unwrap()
            .published_upper,
        Epoch(1)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn wrapped_metadata_resource_limit_is_publication_resource_exhaustion() {
    assert!(is_publication_resource_limit(&RuntimeError::ResourceLimit));
    assert!(is_publication_resource_limit(&RuntimeError::Metadata(
        Box::new(rock_meta::DurableError::ResourceLimit)
    )));
    assert!(!is_publication_resource_limit(&RuntimeError::Metadata(
        Box::new(rock_meta::DurableError::OutcomeUnknown)
    )));
}

#[tokio::test]
async fn lost_catalog_create_and_drop_responses_resolve_from_the_root() {
    let (plan, schemas) = plans();
    let (durable_limits, _) = runtime_limits();
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: false,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    let schema_id = rock_meta::SchemaId([81; 16]);
    store.armed.store(true, Ordering::Release);
    runtime
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    assert!(!store.armed.load(Ordering::Acquire));
    let store_ref: Arc<dyn ObjectStore> = store.clone();
    let root_path = object_store::path::Path::from("metadata/root");
    let catalog = DurableAdmission::read_catalog(
        store_ref.clone(),
        root_path.clone(),
        scope(),
        durable_limits,
    )
    .await
    .unwrap();
    assert_eq!(catalog.schemas[0].id, schema_id);

    let revision = runtime.admission.revision();
    runtime
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    assert_eq!(runtime.admission.revision(), revision);
    assert!(matches!(
        runtime
            .admission
            .create_catalog_schema(rock_meta::SchemaId([82; 16]), "analytics", 1, 1)
            .await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        runtime
            .admission
            .create_catalog_schema(rock_meta::SchemaId([82; 16]), "reporting", 0, 1)
            .await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        runtime
            .admission
            .create_catalog_schema(rock_meta::SchemaId([82; 16]), "reporting", 1, 2)
            .await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(runtime.admission.revision(), revision);

    store.armed.store(true, Ordering::Release);
    runtime.drop_catalog_schema(schema_id).await.unwrap();
    assert!(!store.armed.load(Ordering::Acquire));
    let catalog = DurableAdmission::read_catalog(store_ref, root_path, scope(), durable_limits)
        .await
        .unwrap();
    assert!(catalog.schemas[0].dropped);
    runtime
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    assert_eq!(runtime.admission.revision(), revision + 1);
    assert!(matches!(
        runtime
            .admission
            .create_catalog_schema(rock_meta::SchemaId([83; 16]), "analytics", 1, 1)
            .await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(runtime.admission.revision(), revision + 1);
    drop(runtime);
}

#[tokio::test]
async fn lost_schema_create_retry_resolves_after_a_later_drop() {
    let (plan, schemas) = plans();
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: true,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let schema_id = rock_meta::SchemaId([83; 16]);
    let mut original = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    store.armed.store(true, Ordering::Release);
    assert!(matches!(
        original.create_catalog_schema(schema_id, "analytics").await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::OutcomeUnknown)
    ));
    drop(original);

    let mut current = open_runtime(store, 2, &plan, schemas).await;
    current.drop_catalog_schema(schema_id).await.unwrap();
    let revision = current.admission.revision();
    current
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    assert_eq!(current.admission.revision(), revision);
    assert!(matches!(
        current
            .create_catalog_schema(rock_meta::SchemaId([84; 16]), "analytics")
            .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Conflict)
    ));
    drop(current);
}

#[tokio::test]
async fn source_cursor_fails_closed_after_ambiguous_source_admission() {
    let (plan, schemas) = plans();
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: true,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let source = ClientId(0x5352_4303);
    let incarnation = ClientGeneration(1);
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(source, incarnation)
        .await
        .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    store.armed.store(true, Ordering::Release);

    assert!(matches!(
        runtime
            .accept_source_transaction(
                rock_meta::SourceTransactionIdentity {
                    source,
                    incarnation,
                    commit_position: rock_meta::SourcePosition(100),
                },
                cut.input.schemas,
                cut.input.changes,
            )
            .await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::OutcomeUnknown)
    ));
    assert!(matches!(
        runtime
            .latest_source_transaction(source, incarnation)
            .await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::OutcomeUnknown)
    ));
}

#[tokio::test]
async fn lost_view_create_retry_resolves_after_group_retirement() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: true,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let schema_id = rock_meta::SchemaId([85; 16]);
    let group_id = PublicationGroupId(scope().stream);
    let view_id = ViewId(scope().stream);
    let binding = CatalogViewBinding {
        schema_id,
        schema_name: "analytics".to_owned(),
        view_name: "orders".to_owned(),
        view_id,
    };
    let mut original = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    original
        .create_catalog_schema(schema_id, "analytics")
        .await
        .unwrap();
    store.armed.store(true, Ordering::Release);
    assert!(matches!(
        original
            .create_catalog_views(group_id, std::slice::from_ref(&binding))
            .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::OutcomeUnknown)
    ));
    drop(original);

    let (reconstructed, input_schemas) = DurableJoinCount::reconstruct_views(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(reconstructed.len(), 1);
    assert_eq!(reconstructed[0].catalog_binding.as_ref(), Some(&binding));
    let mut current = DurableJoinCount::open_reconstructed_views(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        limits,
        input_schemas,
        &reconstructed,
    )
    .await
    .unwrap();
    current.drop_publication_group(group_id).await.unwrap();
    let revision = current.admission.revision();
    current
        .create_catalog_views(group_id, std::slice::from_ref(&binding))
        .await
        .unwrap();
    assert_eq!(current.admission.revision(), revision);
    let mut renamed = binding;
    renamed.view_name = "orders_again".to_owned();
    assert!(matches!(
        current
            .create_catalog_views(group_id, &[renamed])
            .await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::GroupDropped)
    ));
    drop(current);
}

#[tokio::test]
async fn lost_quarantine_response_resolves_after_sibling_publication() {
    let (plan, schemas) = plans();
    let root = new_dir("quarantine-response-loss");
    let (durable_limits, mut constrained) = runtime_limits();
    constrained.engine.state_rows = 1;
    let views = quarantine_views(&plan, constrained.engine, runtime_limits().1.engine);
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: true,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let store_ref: Arc<dyn ObjectStore> = store.clone();
    let mut runtime = DurableJoinCount::open_views(
        store_ref.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let cut = fixture(fence(1), &schemas).remove(0);
    store.skip_root_puts.store(1, Ordering::Release);
    store.armed.store(true, Ordering::Release);
    assert!(matches!(
        runtime.accept(cut.input.clone()).await,
        Err(RuntimeError::AcceptedButUncomputed(error))
            if matches!(error.1, EngineError::StateLimit)
    ));
    assert!(!store.armed.load(Ordering::Acquire));
    drop(runtime);

    let mut recovered = DurableJoinCount::open_views(
        store_ref,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    let AcceptResult::Accepted(token) = recovered.accept(cut.input).await.unwrap() else {
        panic!("accepted identity replay was rejected")
    };
    assert_eq!(token.position, Epoch(0));
    assert_eq!(recovered.status().published_upper, Epoch(1));
    let bad_parent = recovered
        .admission
        .group_publications(BAD_QUARANTINE_GROUP)
        .last()
        .map(|publication| publication.id);
    recovered
        .admission
        .quarantine_group(
            BAD_QUARANTINE_GROUP,
            2,
            bad_parent,
            1,
            Epoch(0),
            QuarantineCode::ResourceLimit,
            quarantine_digest(&EngineError::StateLimit),
        )
        .await
        .unwrap();
    assert!(
        recovered
            .status_for(BAD_QUARANTINE_GROUP)
            .unwrap()
            .quarantine
            .is_some()
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_after_group_quarantine_recovers_without_poison_replay() {
    let root = new_dir("group-quarantine-sigkill");
    assert_eq!(
        sigkill_child_at(&root, "group-quarantined"),
        "group-quarantined"
    );

    let (plan, schemas) = plans();
    let (mut durable_limits, mut constrained) = runtime_limits();
    durable_limits.max_input_segments = 5;
    constrained.engine.state_rows = 1;
    let views = quarantine_views(&plan, constrained.engine, runtime_limits().1.engine);
    let mut recovered = DurableJoinCount::open_views(
        local_store(&root),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(2),
        durable_limits,
        constrained,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    let cut = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(token) = recovered.accept(cut.input.clone()).await.unwrap() else {
        panic!("durably accepted input replay was rejected")
    };
    assert_eq!(token.position, Epoch(0));
    assert_eq!(
        recovered
            .status_for(BAD_QUARANTINE_GROUP)
            .unwrap()
            .quarantine,
        Some(Quarantine {
            failed_epoch: Epoch(0),
            retained_until: Epoch(4),
            code: QuarantineCode::ResourceLimit,
            diagnostic_digest: quarantine_digest(&EngineError::StateLimit),
            replay_state: rock_meta::ReplayState::IncrementalRetained,
        })
    );
    assert_eq!(recovered.status().published_upper, Epoch(1));
    assert_eq!(
        observed(
            &recovered
                .pin_group_cut(PublicationGroupId(scope().stream), Epoch(1))
                .unwrap()
                .read()
                .await
                .unwrap()
        ),
        expected(&cut.customers, &cut.orders)
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn persisted_plan_descriptor_matches_cold_recovery_and_rejects_incompatible_versions() {
    let (plan, schemas) = plans();
    assert!(matches!(
        plan_descriptor(&plan, &schemas, 1),
        Err(RuntimeError::ResourceLimit)
    ));
    let (durable_limits, limits) = runtime_limits();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let runtime = DurableJoinCount::open(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    let descriptor = runtime.admission.plan_descriptor().unwrap().to_vec();
    assert!(descriptor.starts_with(RUNTIME_PLAN_DESCRIPTOR_VERSION));
    drop(runtime);

    let (reconstructed_plan, reconstructed_schemas) = DurableJoinCount::reconstruct_plan(
        store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        durable_limits,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(reconstructed_plan, plan);
    let mut expected_schemas = schemas.clone();
    expected_schemas.sort_by_key(|schema| schema.relation);
    assert_eq!(reconstructed_schemas, expected_schemas);

    let incompatible_right = Schema::new(vec![
        field(3, "order_id", LogicalType::BigInt),
        field(4, "customer_id", LogicalType::BigInt),
        field(5, "amount", LogicalType::BigInt),
    ])
    .unwrap();
    let incompatible = Plan::count(
        Plan::inner_join(
            Plan::source(RelationId(99), schemas[0].image.clone()),
            Plan::source(RelationId(100), incompatible_right.clone()),
            vec![(FieldId(1), FieldId(4))],
        )
        .unwrap(),
        vec![FieldId(2)],
        None,
        FieldId(6),
        "order_count".into(),
    )
    .unwrap();
    let incompatible_schemas = [
        RelationSchema {
            relation: RelationId(99),
            version: 1,
            key: schemas[0].key.clone(),
            image: schemas[0].image.clone(),
        },
        RelationSchema {
            relation: RelationId(100),
            version: 1,
            key: Schema::new(vec![field(3, "order_id", LogicalType::BigInt)]).unwrap(),
            image: incompatible_right,
        },
    ];
    assert!(matches!(
        DurableJoinCount::open(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            limits,
            incompatible_schemas,
            &incompatible,
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    let recovered = DurableJoinCount::open(
        store,
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(3),
        durable_limits,
        limits,
        reconstructed_schemas,
        &reconstructed_plan,
    )
    .await
    .unwrap();
    assert_eq!(
        recovered.admission.plan_descriptor(),
        Some(descriptor.as_slice())
    );
    assert_eq!(recovered.status().published_upper, Epoch(0));

    let other_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (mut admission, _) = DurableAdmission::open_with_replay(
        other_store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        None,
    )
    .await
    .unwrap();
    let unsupported = b"rockstream-plan-descriptor-v99\0unknown".to_vec();
    let unsupported_digest: [u8; 32] = Sha256::digest(&unsupported).into();
    admission
        .bind_plan_descriptor(
            unsupported,
            limits.max_plan_descriptor_bytes,
            1,
            unsupported_digest,
        )
        .await
        .unwrap();
    drop(admission);
    assert!(matches!(
        DurableJoinCount::reconstruct_plan(
            other_store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            durable_limits,
            limits,
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    assert!(matches!(
        DurableJoinCount::open(
            other_store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            limits,
            schemas,
            &plan,
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
}

#[tokio::test]
async fn wrong_legacy_catalog_does_not_bind_descriptor_before_replay() {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let root_path = object_store::path::Path::from("metadata/root");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cut = fixture(fence(1), &schemas).remove(0);
    seed_descriptorless_root(store.clone(), &plan, cut.input.clone()).await;

    let mut wrong_schemas = schemas.clone();
    wrong_schemas[0].version += 1;
    wrong_schemas[0].key =
        Schema::new(vec![field(2, "region", LogicalType::BinaryUtf8V1)]).unwrap();
    assert!(matches!(
        DurableJoinCount::open(
            store.clone(),
            root_path.clone(),
            scope(),
            fence(2),
            durable_limits,
            limits,
            wrong_schemas,
            &plan,
        )
        .await,
        Err(RuntimeError::IncompatiblePlan)
    ));
    assert_eq!(
        DurableAdmission::read_plan_descriptor(
            store.clone(),
            root_path.clone(),
            scope(),
            durable_limits,
        )
        .await
        .unwrap(),
        None
    );

    let recovered = DurableJoinCount::open(
        store.clone(),
        root_path,
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    assert_eq!(recovered.status().published_upper, Epoch(1));
    let expected_descriptor =
        plan_descriptor(&plan, &schemas, limits.max_plan_descriptor_bytes).unwrap();
    assert_eq!(
        recovered.admission.plan_descriptor(),
        Some(expected_descriptor.as_slice())
    );
    assert_eq!(
        observed(&recovered.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
        expected(&cut.customers, &cut.orders)
    );
}

async fn seed_descriptorless_root(
    store: Arc<dyn ObjectStore>,
    plan: &Plan,
    input: InputTransaction,
) {
    let (durable_limits, limits) = runtime_limits();
    let root_path = object_store::path::Path::from("metadata/root");
    let scope = scope();
    let fence = fence(1);
    let (mut admission, replay) = DurableAdmission::open_with_replay(
        store.clone(),
        root_path.clone(),
        scope,
        fence,
        durable_limits,
        None,
    )
    .await
    .unwrap();
    assert!(replay.is_empty());
    admission
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let (db, slate_epoch) = open_fenced_db(
        slate_db_path(scope, &root_path),
        store,
        admission.slate_epoch(),
        durable_limits.max_attempts,
        limits.max_snapshot_bytes,
    )
    .await
    .unwrap();
    admission
        .record_slate_epoch(fence.owner_generation, slate_epoch)
        .await
        .unwrap();

    let bytes = encode_result_snapshot(plan.schema(), &[], limits.max_snapshot_bytes).unwrap();
    let plan_fingerprint = plan_digest(plan, limits.max_plan_descriptor_bytes).unwrap();
    let schema_digest = Sha256::digest(&bytes).into();
    let snapshot_digest = Sha256::digest(&bytes).into();
    let publication = Publication {
        id: publication_id(
            scope,
            fence.owner_generation,
            Epoch(0),
            None,
            plan_fingerprint,
            schema_digest,
            snapshot_digest,
        ),
        parent: None,
        upper: Epoch(0),
        owner_generation: fence.owner_generation,
        staging_owner_generation: fence.owner_generation,
        plan_revision: 1,
        plan_digest: plan_fingerprint,
        schema_revision: 1,
        schema_digest,
        snapshot_key: snapshot_key(
            scope,
            fence.owner_generation,
            Epoch(0),
            plan_fingerprint,
            schema_digest,
            snapshot_digest,
        ),
        snapshot_bytes: bytes.len(),
        snapshot_digest,
    };
    let (reserved_key, _) = admission.reserve_publication(&publication).await.unwrap();
    let mut batch = WriteBatch::new();
    batch.put(reserved_key.as_str(), bytes.as_slice());
    db.write(batch)
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    admission.publish_cut(&db, None, publication).await.unwrap();
    assert_eq!(
        admission.accept(input).await.unwrap(),
        Outcome::Accepted { position: Epoch(0) }
    );
}

#[cfg(unix)]
fn spawn_child(root: &FsPath, mode: &str) -> ChildGuard {
    ChildGuard(
        Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("tests::sigkill_child")
            .arg("--nocapture")
            .env("ROCKSTREAM_ISSUE448_CHILD", mode)
            .env("ROCKSTREAM_ISSUE448_ROOT", root)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

#[cfg(unix)]
fn wait_child_ready(child: &mut ChildGuard, root: &FsPath, mode: &str) -> String {
    let ready_path = root.join("ready");
    let mut ready = false;
    for _ in 0..3000 {
        if ready_path.exists() {
            ready = true;
            break;
        }
        if child.0.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    if !ready {
        panic!("child did not reach crash boundary: {mode}");
    }
    std::fs::read_to_string(ready_path).unwrap()
}

#[cfg(unix)]
fn sigkill_child_at(root: &FsPath, mode: &str) -> String {
    let mut child = spawn_child(root, mode);
    let boundary = wait_child_ready(&mut child, root, mode);
    assert!(
        Command::new("kill")
            .arg("-KILL")
            .arg(child.0.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let status = child.0.wait().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(9));
    boundary
}

#[cfg(unix)]
async fn wait_child_exit(child: &mut ChildGuard) -> std::process::ExitStatus {
    for _ in 0..3000 {
        if let Some(status) = child.0.try_wait().unwrap() {
            return status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("child did not exit after drain signal");
}

#[cfg(unix)]
#[tokio::test]
async fn supervisor_waits_for_pinned_predecessor_before_replacement_serves() {
    let root = new_dir("confirmed-handoff");
    let mut child = spawn_child(&root, "pinned-result-held");
    assert_eq!(
        wait_child_ready(&mut child, &root, "pinned-result-held"),
        "pinned-result-held"
    );
    assert!(child.0.try_wait().unwrap().is_none());
    assert!(!root.join("successor-ready").exists());

    std::fs::write(root.join("release"), "drain").unwrap();
    assert!(wait_child_exit(&mut child).await.success());

    let (plan, schemas) = plans();
    let cuts = fixture(fence(1), &schemas);
    assert_eq!(
        std::fs::read_to_string(root.join("pinned-response")).unwrap(),
        format!("{:?}", expected(&cuts[0].customers, &cuts[0].orders))
    );
    let successor = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        open_runtime(local_store(&root), 2, &plan, schemas.clone()),
    )
    .await
    .expect("successor open timed out");
    assert_eq!(successor.status().published_upper, Epoch(1));
    let pinned = successor.pin_cut(Epoch(1)).unwrap();
    let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pinned.read())
        .await
        .expect("successor pinned read timed out")
        .unwrap();
    assert_eq!(
        observed(&snapshot),
        expected(&cuts[0].customers, &cuts[0].orders)
    );
    std::fs::write(root.join("successor-ready"), "served").unwrap();
    drop(successor);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn raw_runtime_open_and_read_are_an_overlap_negative_control() {
    let root = new_dir("overlap-negative-control");
    let mut child = spawn_child(&root, "pinned-result-held");
    assert_eq!(
        wait_child_ready(&mut child, &root, "pinned-result-held"),
        "pinned-result-held"
    );
    assert!(child.0.try_wait().unwrap().is_none());
    assert!(!root.join("pinned-response").exists());

    let (plan, schemas) = plans();
    let cuts = fixture(fence(1), &schemas);
    // This bypasses the required process-lifetime gate and must remain a negative control.
    let successor = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        open_runtime(local_store(&root), 2, &plan, schemas.clone()),
    )
    .await
    .expect("ungated successor open timed out");
    assert!(child.0.try_wait().unwrap().is_none());
    let pinned = successor.pin_cut(Epoch(1)).unwrap();
    let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pinned.read())
        .await
        .expect("ungated successor pinned read timed out")
        .unwrap();
    assert_eq!(
        observed(&snapshot),
        expected(&cuts[0].customers, &cuts[0].orders)
    );
    assert!(child.0.try_wait().unwrap().is_none());
    std::fs::write(root.join("successor-ready"), "served-too-early").unwrap();
    std::fs::write(root.join("release"), "finish-held-response").unwrap();
    assert!(wait_child_exit(&mut child).await.success());
    assert_eq!(
        std::fs::read_to_string(root.join("pinned-response")).unwrap(),
        format!("{:?}", expected(&cuts[0].customers, &cuts[0].orders))
    );
    assert!(root.join("successor-ready").exists());
    assert_eq!(successor.status().published_upper, Epoch(1));
    drop(successor);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_at_accept_stage_or_after_publish_recovers_exact_w1g_cut() {
    for mode in [
        "accepted",
        "staged",
        "stage-inflight",
        "published",
        "publish-inflight",
        "writer-acquired",
    ] {
        let root = new_dir(mode);
        sigkill_child_at(&root, mode);

        let (plan, schemas) = plans();
        let store = local_store(&root);
        let mut runtime = open_runtime(store, 2, &plan, schemas.clone()).await;
        if mode == "writer-acquired" {
            runtime
                .register_generation(CLIENT, GENERATION)
                .await
                .unwrap();
        }
        let recovered = fixture(
            fence(if mode == "writer-acquired" { 2 } else { 1 }),
            &schemas,
        );
        let AcceptResult::Accepted(token) =
            runtime.accept(recovered[0].input.clone()).await.unwrap()
        else {
            panic!("replayed W1-G input was rejected")
        };
        assert_eq!(token.position, Epoch(0));
        let result = runtime.wait_for_publication(token).await.unwrap();
        assert_eq!(result.publication().upper, Epoch(1));
        assert_eq!(
            observed(&result.read().await.unwrap()),
            expected(&recovered[0].customers, &recovered[0].orders)
        );
        assert_eq!(runtime.status().published_upper, Epoch(1));
        drop(runtime);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_after_shared_batch_accept_commit_recovers_both_groups() {
    let root = new_dir("shared-batch-post-accept-cas");
    assert_eq!(
        sigkill_child_at(&root, "shared-accept-inflight"),
        "metadata/root"
    );

    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let views = quarantine_views(&plan, limits.engine, limits.engine);
    let store = local_store(&root);
    let path = object_store::path::Path::from("metadata/root");
    let mut recovered = DurableJoinCount::open_views(
        store.clone(),
        path.clone(),
        scope(),
        fence(2),
        durable_limits,
        limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    assert_eq!(recovered.status().accepted_upper, Epoch(1));
    let cuts = fixture(fence(1), &schemas);
    let identity = cuts[0].input.identity;
    let token = recovered
        .write_token_for_identity(identity)
        .unwrap()
        .unwrap();
    assert_eq!(token.position, Epoch(0));
    assert_eq!(
        recovered.accept(cuts[0].input.clone()).await.unwrap(),
        AcceptResult::Accepted(token)
    );
    assert_eq!(recovered.status().accepted_upper, Epoch(1));
    let expected_first = expected(&cuts[0].customers, &cuts[0].orders);
    assert!(!expected_first.is_empty());
    for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
        let result = recovered
            .wait_for_group_publication(group, token)
            .await
            .unwrap();
        assert_eq!(result.publication().upper, Epoch(1));
        assert_eq!(observed(&result.read().await.unwrap()), expected_first);
    }

    assert!(matches!(
        DurableJoinCount::open_views(store, path, scope(), fence(1), durable_limits, limits, schemas.clone(), &views).await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Fenced)
    ));
    let next = fixture(fence(2), &schemas).remove(1);
    let AcceptResult::Accepted(next_token) = recovered.accept(next.input).await.unwrap() else {
        panic!("successor rejected next W1-G transaction");
    };
    assert_eq!(next_token.position, Epoch(1));
    for group in [BAD_QUARANTINE_GROUP, PublicationGroupId(scope().stream)] {
        let result = recovered
            .wait_for_group_publication(group, next_token)
            .await
            .unwrap();
        assert_eq!(result.publication().upper, Epoch(2));
        assert_eq!(
            observed(&result.read().await.unwrap()),
            expected(&next.customers, &next.orders)
        );
    }
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_before_or_after_group_retirement_commit_recovers_exact_status() {
    let (plan, schemas) = plans();
    let group_id = PublicationGroupId(scope().stream);
    for (mode, expected_boundary, dropped) in [
        ("drop-precommit", "before:metadata/root", false),
        ("drop-postcommit", "metadata/root", true),
    ] {
        let root = new_dir(mode);
        drop(open_runtime(local_store(&root), 1, &plan, schemas.clone()).await);
        assert_eq!(sigkill_child_at(&root, mode), expected_boundary);

        if dropped {
            let recovered = DurableJoinCount::open_views(
                local_store(&root),
                object_store::path::Path::from("metadata/root"),
                scope(),
                fence(3),
                runtime_limits().0,
                runtime_limits().1,
                schemas.clone(),
                &[],
            )
            .await
            .unwrap();
            assert!(recovered.status_for(group_id).unwrap().dropped);
        } else {
            let mut recovered = open_runtime(local_store(&root), 3, &plan, schemas.clone()).await;
            assert!(!recovered.status_for(group_id).unwrap().dropped);
            recovered.drop_publication_group(group_id).await.unwrap();
            assert!(recovered.status_for(group_id).unwrap().dropped);
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_viewless_acceptance_recovers_pk_state_and_retry() {
    let root = new_dir("zero-view-accepted");
    assert_eq!(
        sigkill_child_at(&root, "zero-view-accepted"),
        "zero-view-accepted"
    );

    let (durable_limits, _) = runtime_limits();
    let (_, schemas) = plans();
    let cuts = fixture(fence(1), &schemas);
    let store: Arc<dyn ObjectStore> = local_store(&root);
    let root_path = object_store::path::Path::from("metadata/root");
    let (mut admission, replay) = DurableAdmission::open_with_replay(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(2),
        durable_limits,
        Some(&schemas),
    )
    .await
    .unwrap();
    assert!(
        DurableAdmission::read_group_plan_descriptors(
            store.clone(),
            root_path.clone(),
            scope(),
            durable_limits,
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].position, Epoch(0));
    assert_eq!(replay[0].input, cuts[0].input);
    assert_eq!(admission.input_head(), Epoch(1));
    assert_eq!(admission.fence(), fence(2));

    let customer_ids: BTreeSet<_> = cuts
        .iter()
        .flat_map(|cut| cut.customers.keys().copied())
        .collect();
    let order_ids: BTreeSet<_> = cuts
        .iter()
        .flat_map(|cut| cut.orders.keys().copied())
        .collect();
    let assert_image = |admission: &DurableAdmission, cut: &FixtureCut| {
        for (relation, key_schema, ids, rows) in [
            (CUSTOMERS, &schemas[0].key, &customer_ids, &cut.customers),
            (ORDERS, &schemas[1].key, &order_ids, &cut.orders),
        ] {
            for &id in ids {
                let key = PrimaryKey::new(
                    relation,
                    Row::new(key_schema, vec![Value::BigInt(id)]).unwrap(),
                );
                assert_eq!(admission.image(&key), rows.get(&id));
            }
        }
    };
    assert_image(&admission, &cuts[0]);

    let retried = admission
        .accept_with_receipt(cuts[0].input.clone())
        .await
        .unwrap();
    assert_eq!(
        format!("{retried:?}"),
        std::fs::read_to_string(root.join("accepted-receipt")).unwrap()
    );
    assert_eq!(admission.input_head(), Epoch(1));

    let stale = DurableAdmission::open_with_replay(
        store.clone(),
        root_path.clone(),
        scope(),
        fence(1),
        durable_limits,
        Some(&schemas),
    )
    .await;
    assert!(matches!(stale, Err(DurableError::Fenced)));

    let mut conflicting = cuts[0].input.clone();
    conflicting.schemas[0].version += 1;
    assert!(matches!(
        admission.accept(conflicting).await,
        Err(DurableError::Admission(rock_meta::Error::IdentityConflict))
    ));
    assert_eq!(admission.input_head(), Epoch(1));

    let mut next = cuts[1].input.clone();
    next.fence = fence(2);
    let next_receipt = admission.accept_with_receipt(next.clone()).await.unwrap();
    assert_eq!(
        next_receipt.outcome,
        Outcome::Accepted { position: Epoch(1) }
    );
    assert_eq!(admission.input_head(), Epoch(2));
    assert_image(&admission, &cuts[1]);
    assert_eq!(
        admission.accept_with_receipt(next).await.unwrap(),
        next_receipt
    );
    assert_eq!(admission.input_head(), Epoch(2));

    drop(admission);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn viewless_recovery_rejects_missing_or_corrupt_accepted_segment() {
    for corrupt in [false, true] {
        let label = if corrupt {
            "zero-view-corrupt-segment"
        } else {
            "zero-view-missing-segment"
        };
        let root = new_dir(label);
        assert_eq!(
            sigkill_child_at(&root, "zero-view-accepted"),
            "zero-view-accepted"
        );
        let store = local_store(&root);
        let prefix = object_store::path::Path::from("metadata/root/attempts");
        let segments = store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(segments.len(), 1);
        if corrupt {
            store
                .put(&segments[0].location, vec![0].into())
                .await
                .unwrap();
        } else {
            store.delete(&segments[0].location).await.unwrap();
        }

        let (durable_limits, _) = runtime_limits();
        let (_, schemas) = plans();
        let error = match DurableAdmission::open_with_replay(
            store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            Some(&schemas),
        )
        .await
        {
            Err(error) => error,
            Ok(_) => panic!("damaged accepted input recovered as an empty log"),
        };
        if corrupt {
            assert!(matches!(error, DurableError::Corrupt));
        } else {
            assert!(matches!(error, DurableError::Storage(_)));
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_after_scaled_publish_cas_response_loss_recovers_and_advances() {
    for unrelated_count in [1usize, 10, 100] {
        let mode = format!("scaled-publish-inflight-{unrelated_count}");
        let root = new_dir(&mode);
        assert_eq!(sigkill_child_at(&root, &mode), "metadata/root");
        let accepted_token = std::fs::read_to_string(root.join("accepted-token")).unwrap();

        let (plan, schemas) = plans();
        let (durable_limits, limits) = scaled_runtime_limits();
        let store: Arc<dyn ObjectStore> = local_store(&root);
        let (recovered_plan, recovered_schemas) = DurableJoinCount::reconstruct_plan(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            durable_limits,
            limits,
        )
        .await
        .unwrap();
        assert_eq!(recovered_plan, plan);
        let mut recovered = DurableJoinCount::open(
            store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            limits,
            recovered_schemas,
            &recovered_plan,
        )
        .await
        .unwrap();
        assert_eq!(recovered.status().accepted_upper, Epoch(3));
        assert_eq!(recovered.status().computed_upper, Epoch(3));
        assert_eq!(recovered.status().published_upper, Epoch(3));

        let history = fixture(fence(1), &schemas);
        let (_, background_customers, background_orders) =
            unrelated_populated_groups(fence(1), &schemas, unrelated_count);
        let mut populated_customers = history[0].customers.clone();
        populated_customers.extend(background_customers.clone());
        let mut populated_orders = history[0].orders.clone();
        populated_orders.extend(background_orders.clone());
        let mut updated_customers = history[1].customers.clone();
        updated_customers.extend(background_customers.clone());
        let mut updated_orders = history[1].orders.clone();
        updated_orders.extend(background_orders.clone());
        for (upper, expected_cut) in [
            (Epoch(0), BTreeMap::new()),
            (
                Epoch(1),
                expected(&history[0].customers, &history[0].orders),
            ),
            (Epoch(2), expected(&populated_customers, &populated_orders)),
            (Epoch(3), expected(&updated_customers, &updated_orders)),
        ] {
            assert_eq!(
                observed(&recovered.pin_cut(upper).unwrap().read().await.unwrap()),
                expected_cut,
                "recovered cut {upper:?} at {unrelated_count}x"
            );
        }

        let mut fixed_input = history[1].input.clone();
        fixed_input.identity.sequence = Sequence(2);
        let AcceptResult::Accepted(replayed) = recovered.accept(fixed_input).await.unwrap() else {
            panic!("durably accepted retry did not return its stable token")
        };
        assert_eq!(format!("{replayed:?}"), accepted_token);
        let resolved = recovered.wait_for_publication(replayed).await.unwrap();
        assert_eq!(
            observed(&resolved.read().await.unwrap()),
            expected(&updated_customers, &updated_orders)
        );

        assert!(matches!(
            DurableJoinCount::open(
                store.clone(),
                object_store::path::Path::from("metadata/root"),
                scope(),
                fence(1),
                durable_limits,
                limits,
                schemas.clone(),
                &plan,
            )
            .await,
            Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Fenced)
        ));

        let mut next_input = history[2].input.clone();
        next_input.identity.sequence = Sequence(3);
        next_input.fence = fence(2);
        let mut final_customers = history[2].customers.clone();
        final_customers.extend(background_customers);
        let mut final_orders = history[2].orders.clone();
        final_orders.extend(background_orders);
        let AcceptResult::Accepted(next) = recovered.accept(next_input).await.unwrap() else {
            panic!("owner takeover could not advance the root")
        };
        recovered.wait_for_publication(next).await.unwrap();
        assert_eq!(recovered.status().published_upper, Epoch(4));
        assert_eq!(
            observed(&recovered.pin_cut(Epoch(4)).unwrap().read().await.unwrap()),
            expected(&final_customers, &final_orders)
        );
        drop(recovered);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn accepted_then_dropped_root_response_resolves_after_later_root_advance() {
    let (plan, schemas) = plans();
    let inner = Arc::new(InMemory::new());
    let store = Arc::new(DropRootResponseStore {
        inner,
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: false,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let wrapped: Arc<dyn ObjectStore> = store.clone();
    let mut runtime = open_runtime(wrapped, 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let cuts = fixture(fence(1), &schemas);
    store.armed.store(true, Ordering::Release);
    let AcceptResult::Accepted(first) = runtime.accept(cuts[0].input.clone()).await.unwrap() else {
        panic!("first W1-G input unexpectedly rejected")
    };
    assert!(!store.armed.load(Ordering::Acquire));
    let first_result = runtime.wait_for_publication(first).await.unwrap();
    assert_eq!(
        observed(&first_result.read().await.unwrap()),
        expected(&cuts[0].customers, &cuts[0].orders)
    );
    let AcceptResult::Accepted(second) = runtime.accept(cuts[1].input.clone()).await.unwrap()
    else {
        panic!("second W1-G input unexpectedly rejected")
    };
    runtime.wait_for_publication(second).await.unwrap();
    assert_eq!(runtime.status().published_upper, Epoch(2));

    let AcceptResult::Accepted(replayed) = runtime.accept(cuts[0].input.clone()).await.unwrap()
    else {
        panic!("accepted identity replay was rejected")
    };
    assert_eq!(replayed, first);
    let latest = runtime.pin_cut(Epoch(2)).unwrap().read().await.unwrap();
    assert_eq!(
        observed(&latest),
        expected(&cuts[1].customers, &cuts[1].orders)
    );
}

#[tokio::test]
async fn lost_publication_response_resolves_after_reopen_and_later_root_advance() {
    let (plan, schemas) = plans();
    let inner = Arc::new(InMemory::new());
    let store = Arc::new(DropRootResponseStore {
        inner,
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: true,
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let wrapped: Arc<dyn ObjectStore> = store.clone();
    let mut old_owner = open_runtime(wrapped, 1, &plan, schemas.clone()).await;
    old_owner
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let old_cuts = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(first) = old_owner.accept(old_cuts[0].input.clone()).await.unwrap()
    else {
        panic!("first W1-G input unexpectedly rejected")
    };
    store.skip_root_puts.store(1, Ordering::Release);
    store.armed.store(true, Ordering::Release);
    assert!(matches!(
        old_owner.wait_for_publication(first).await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::OutcomeUnknown)
    ));
    drop(old_owner);

    let mut new_owner = open_runtime(store.clone(), 2, &plan, schemas.clone()).await;
    assert_eq!(new_owner.status().published_upper, Epoch(1));
    let first_result = new_owner.pin_cut(Epoch(1)).unwrap().read().await.unwrap();
    assert_eq!(
        observed(&first_result),
        expected(&old_cuts[0].customers, &old_cuts[0].orders)
    );

    let new_cuts = fixture(fence(2), &schemas);
    let AcceptResult::Accepted(second) = new_owner.accept(new_cuts[1].input.clone()).await.unwrap()
    else {
        panic!("second W1-G input unexpectedly rejected")
    };
    new_owner.wait_for_publication(second).await.unwrap();
    assert_eq!(new_owner.status().published_upper, Epoch(2));
    let replay = new_owner.accept(old_cuts[0].input.clone()).await.unwrap();
    assert_eq!(replay, AcceptResult::Accepted(first));
    assert_eq!(
        observed(&new_owner.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
        expected(&old_cuts[0].customers, &old_cuts[0].orders)
    );
    assert_eq!(
        observed(&new_owner.pin_cut(Epoch(2)).unwrap().read().await.unwrap()),
        expected(&new_cuts[1].customers, &new_cuts[1].orders)
    );
}

#[tokio::test]
async fn accept_to_publish_latency_is_process_local_and_reappears_after_new_work() {
    let (plan, schemas) = plans();
    let root = new_dir("accept-to-publish-latency");
    let store = local_store(&root);
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    let group_id = PublicationGroupId(scope().stream);
    assert_eq!(
        runtime.last_accept_to_publish_micros_for_group(group_id),
        None
    );
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let first = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(first_token) = runtime.accept(first.input).await.unwrap() else {
        panic!("W1-G seed was rejected")
    };
    assert_eq!(
        runtime.last_accept_to_publish_micros_for_group(group_id),
        None
    );
    drop(runtime.wait_for_publication(first_token).await.unwrap());
    assert!(
        runtime
            .last_accept_to_publish_micros_for_group(group_id)
            .is_some()
    );

    let mut second = fixture(fence(1), &schemas).remove(1).input;
    second.identity.sequence = Sequence(2);
    let AcceptResult::Accepted(second_token) = runtime.accept(second).await.unwrap() else {
        panic!("W1-G update was rejected")
    };
    assert!(
        runtime
            .last_accept_to_publish_micros_for_group(group_id)
            .is_some(),
        "the previous completed measurement remains visible while new work is pending"
    );
    drop(runtime);

    let mut replayed = open_runtime(store.clone(), 2, &plan, schemas.clone()).await;
    assert_eq!(
        replayed.last_accept_to_publish_micros_for_group(group_id),
        None,
        "a process-local monotonic timestamp must not be invented during recovery"
    );
    replayed
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    drop(replayed.wait_for_publication(second_token).await.unwrap());
    assert_eq!(
        replayed.last_accept_to_publish_micros_for_group(group_id),
        None,
        "a recovered pending publication has no in-process acceptance timestamp"
    );

    let mut third = fixture(fence(2), &schemas).remove(2).input;
    third.identity.sequence = Sequence(3);
    let AcceptResult::Accepted(third_token) = replayed.accept(third).await.unwrap() else {
        panic!("later W1-G update was rejected")
    };
    drop(replayed.wait_for_publication(third_token).await.unwrap());
    assert!(
        replayed
            .last_accept_to_publish_micros_for_group(group_id)
            .is_some()
    );
    drop(replayed);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn ranged_get_metrics_separate_object_size_from_streamed_bytes() {
    let inner = Arc::new(InMemory::new());
    let location = object_store::path::Path::from("g2/db/ranged-object");
    inner
        .put(&location, b"abcdef".to_vec().into())
        .await
        .unwrap();
    let metrics = Arc::new(StoreMetrics::default());
    let store = DropRootResponseStore {
        inner,
        root: "metadata/root".to_owned(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: false,
        fail_next_root_read: AtomicBool::new(false),
        metrics: metrics.clone(),
    };

    let result = store
        .get_opts(
            &location,
            GetOptions::new().with_range(Some(GetRange::Bounded(2..4))),
        )
        .await
        .unwrap();
    assert_eq!(result.meta.size, 6);
    assert_eq!(result.range, 2..4);
    assert_eq!(result.bytes().await.unwrap().as_ref(), b"cd");

    let slate = metrics.snapshot().slate;
    assert_eq!(slate.gets, 1);
    assert_eq!(slate.get_object_bytes, 6);
    assert_eq!(slate.get_body_bytes, 2);
}

#[tokio::test]
async fn durable_fixed_delta_io_is_separate_from_population_rebuild_and_oracle() {
    let mut target_io = Vec::new();
    let mut cold_input_bytes = Vec::new();
    let mut fixed_engine_work = Vec::new();
    let mut stage_measurements = Vec::new();
    for unrelated_count in [1usize, 10, 100] {
        let (plan, schemas) = plans();
        let (durable_limits, limits) = scaled_runtime_limits();
        let root = new_dir(&format!("fixed-delta-{unrelated_count}"));
        let metrics = Arc::new(StoreMetrics::default());
        let store = Arc::new(DropRootResponseStore {
            inner: Arc::new(InMemory::new()),
            root: "metadata/root".to_owned(),
            armed: AtomicBool::new(false),
            skip_root_puts: AtomicUsize::new(0),
            fail_reconcile_read: true,
            fail_next_root_read: AtomicBool::new(false),
            metrics: metrics.clone(),
        });
        let store_ref: Arc<dyn ObjectStore> = store.clone();
        let mut runtime = DurableJoinCount::open(
            store_ref.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &plan,
        )
        .await
        .unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();

        assert!(observed(&runtime.pin_cut(Epoch(0)).unwrap().read().await.unwrap()).is_empty());
        let history = fixture(fence(1), &schemas);
        let seed = history[0].input.clone();
        let AcceptResult::Accepted(seed_token) = runtime.accept(seed).await.unwrap() else {
            panic!("W1-G seed was rejected")
        };
        runtime.wait_for_publication(seed_token).await.unwrap();
        assert_eq!(
            observed(&runtime.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
            expected(&history[0].customers, &history[0].orders)
        );
        let (background, background_customers, background_orders) =
            unrelated_populated_groups(fence(1), &schemas, unrelated_count);
        let mut customers = history[0].customers.clone();
        customers.extend(background_customers.clone());
        let mut orders = history[0].orders.clone();
        orders.extend(background_orders.clone());
        let AcceptResult::Accepted(background_token) = runtime.accept(background).await.unwrap()
        else {
            panic!("unrelated populated groups were rejected")
        };
        runtime
            .wait_for_publication(background_token)
            .await
            .unwrap();
        let expected_after_population = expected(&customers, &orders);
        assert_eq!(
            observed(&runtime.pin_cut(Epoch(2)).unwrap().read().await.unwrap()),
            expected_after_population
        );
        let mut fixed_input = history[1].input.clone();
        fixed_input.identity.sequence = Sequence(2);
        assert_eq!(fixed_input.changes.len(), 4);
        let mut expected_customers = history[1].customers.clone();
        expected_customers.extend(background_customers.clone());
        let mut expected_orders = history[1].orders.clone();
        expected_orders.extend(background_orders.clone());
        let expected_after_update = expected(&expected_customers, &expected_orders);

        metrics.reset();
        let AcceptResult::Accepted(fixed_token) = runtime.accept(fixed_input).await.unwrap() else {
            panic!("fixed-delta input was rejected")
        };
        let accepted_io = metrics.snapshot();
        let accepted_status = runtime.status();
        assert_eq!(accepted_status.accepted_upper, Epoch(3));
        assert_eq!(accepted_status.computed_upper, Epoch(3));
        assert_eq!(accepted_status.published_upper, Epoch(2));
        let deferred_publications =
            accepted_status.accepted_upper.0 - accepted_status.published_upper.0;
        assert_eq!(deferred_publications, 1);
        let fixed_work = runtime.last_apply_work();
        fixed_engine_work.push(fixed_work);

        store.skip_root_puts.store(1, Ordering::Release);
        store.armed.store(true, Ordering::Release);
        assert!(matches!(
            runtime.wait_for_publication(fixed_token).await,
            Err(RuntimeError::Metadata(error))
                if matches!(*error, DurableError::OutcomeUnknown)
        ));
        assert!(!store.armed.load(Ordering::Acquire));
        assert_eq!(runtime.status().published_upper, Epoch(2));
        let stage = runtime.last_stage_metrics;
        stage_measurements.push(stage);
        let operation_io = metrics.snapshot();
        let publication_io = operation_io.delta(accepted_io);
        assert_eq!(accepted_io.input.puts, 1);
        assert!(accepted_io.input.put_bytes > 0);
        assert!(publication_io.slate.puts > 0);
        assert!(operation_io.root.puts > 0);
        target_io.push(operation_io);

        let before_drain = metrics.snapshot();
        runtime.db.as_ref().unwrap().flush().await.unwrap();
        let flush_drain_io = metrics.snapshot().delta(before_drain);
        assert_eq!(flush_drain_io, StoreSnapshot::default());

        if unrelated_count == 100 {
            let left: Vec<_> = expected_customers
                .values()
                .cloned()
                .map(|row| (row, 1))
                .collect();
            let right: Vec<_> = expected_orders
                .values()
                .cloned()
                .map(|row| (row, 1))
                .collect();
            let mut whole_state = JoinCountEngine::new(&plan, limits.engine).unwrap();
            whole_state.apply(Epoch(0), &left, &right).unwrap();
            let expected_full = ResultSnapshot {
                schema: plan.schema().clone(),
                rows: whole_state.current_results().unwrap(),
            };
            assert_eq!(observed(&expected_full), expected_after_update);
            let whole_state_bytes = encode_result_snapshot(
                plan.schema(),
                &expected_full.rows,
                limits.max_snapshot_bytes,
            )
            .unwrap();
            let whole_state_work = whole_state.last_work();
            assert!(whole_state_work > fixed_work);
            assert!(whole_state_bytes.len() > 1024);

            let mut bounded = limits.engine;
            bounded.work = fixed_work;
            let mut negative_control = JoinCountEngine::new(&plan, bounded).unwrap();
            assert!(matches!(
                negative_control.apply(Epoch(0), &left, &right),
                Err(EngineError::WorkLimit)
            ));
            eprintln!(
                "whole-state negative control: correct rebuild work={whole_state_work}, fixed-delta bound={fixed_work}, full snapshot bytes={}, rebuild rejected",
                whole_state_bytes.len()
            );
        }

        drop(runtime);
        metrics.reset();
        let mut recovered = DurableJoinCount::open(
            store_ref,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(2),
            durable_limits,
            limits,
            schemas.clone(),
            &plan,
        )
        .await
        .unwrap();
        assert_eq!(recovered.status().published_upper, Epoch(3));
        let cold = metrics.snapshot();
        assert!(cold.slate.get_body_bytes > 0);
        cold_input_bytes.push(cold.input.get_object_bytes);
        for (upper, expected_result) in [
            (Epoch(0), BTreeMap::new()),
            (
                Epoch(1),
                expected(&history[0].customers, &history[0].orders),
            ),
            (Epoch(2), expected_after_population),
            (Epoch(3), expected_after_update),
        ] {
            assert_eq!(
                observed(&recovered.pin_cut(upper).unwrap().read().await.unwrap()),
                expected_result
            );
        }
        let mut next_input = history[2].input.clone();
        next_input.identity.sequence = Sequence(3);
        next_input.fence = fence(2);
        let mut expected_customers_after_next = history[2].customers.clone();
        expected_customers_after_next.extend(background_customers);
        let mut expected_orders_after_next = history[2].orders.clone();
        expected_orders_after_next.extend(background_orders);
        let expected_after_next =
            expected(&expected_customers_after_next, &expected_orders_after_next);
        let AcceptResult::Accepted(next_token) = recovered.accept(next_input).await.unwrap() else {
            panic!("post-takeover fixed input was rejected")
        };
        recovered.wait_for_publication(next_token).await.unwrap();
        assert_eq!(recovered.status().published_upper, Epoch(4));
        assert_eq!(
            observed(&recovered.pin_cut(Epoch(4)).unwrap().read().await.unwrap()),
            expected_after_next
        );
        std::fs::remove_dir_all(root).unwrap();
        eprintln!(
            "fixed-delta populated-groups={unrelated_count}: engine work={fixed_work}; publication stage={stage:?}; input segment={} bytes; target IO={operation_io:?}; bounded post-publication flush IO={flush_drain_io:?}; deferred publications={deferred_publications}; cold-rebuild={cold:?}; exact independent cuts checked",
            accepted_io.input.put_bytes,
        );
    }
    assert!(stage_measurements[0].materialized_rows > 0);
    assert!(stage_measurements[0].allocation_count > 0);
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.materialized_rows == stage_measurements[0].materialized_rows)
    );
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.materialized_bytes == stage_measurements[0].materialized_bytes)
    );
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.serialized_bytes == stage_measurements[0].serialized_bytes)
    );
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.allocated_bytes == stage_measurements[0].allocated_bytes)
    );
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.allocation_count == stage_measurements[0].allocation_count)
    );
    assert!(
        stage_measurements
            .iter()
            .all(|stage| stage.peak_allocation_bytes == stage_measurements[0].peak_allocation_bytes)
    );
    assert_eq!(target_io[0], target_io[1]);
    assert_eq!(target_io[1], target_io[2]);
    assert!(cold_input_bytes[0] < cold_input_bytes[1]);
    assert!(cold_input_bytes[1] < cold_input_bytes[2]);
    let probe_steps = |rows: usize| (usize::BITS - rows.leading_zeros()) as usize * 22;
    let work_ceiling = |work_at_one_row: usize, max_rows: usize| {
        work_at_one_row
            .saturating_mul(probe_steps(max_rows))
            .div_ceil(probe_steps(1))
    };
    assert!(fixed_engine_work[1] <= work_ceiling(fixed_engine_work[0], 10));
    assert!(fixed_engine_work[2] <= work_ceiling(fixed_engine_work[0], 100));
    eprintln!("fixed-delta engine work ladder: {fixed_engine_work:?}");
}

#[test]
fn sigkill_child() {
    let Ok(mode) = std::env::var("ROCKSTREAM_ISSUE448_CHILD") else {
        return;
    };
    // Match the local executable's one-worker, one-blocking-thread profile.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(sigkill_child_mode(mode));
}

async fn sigkill_child_mode(mode: String) {
    let root = PathBuf::from(std::env::var_os("ROCKSTREAM_ISSUE448_ROOT").unwrap());
    let (plan, schemas) = plans();
    if mode == "shared-accept-inflight" {
        let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
        let (durable_limits, limits) = runtime_limits();
        let views = quarantine_views(&plan, limits.engine, limits.engine);
        let mut runtime = DurableJoinCount::open_views(
            boundaries.store.clone(),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &views,
        )
        .await
        .unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let cut = fixture(fence(1), &schemas).remove(0);
        boundaries.block_root_put.store(true, Ordering::Release);
        runtime.accept(cut.input).await.unwrap();
        panic!("child returned after the successful root CAS boundary");
    }
    if mode == "zero-view-accepted" {
        let (durable_limits, _) = runtime_limits();
        let mut admission = DurableAdmission::open(
            local_store(&root),
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
        )
        .await
        .unwrap();
        admission
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let first = fixture(fence(1), &schemas).remove(0);
        let receipt = admission.accept_with_receipt(first.input).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Accepted { position: Epoch(0) });
        std::fs::write(root.join("accepted-receipt"), format!("{receipt:?}")).unwrap();
        std::fs::write(root.join("ready.tmp"), mode).unwrap();
        std::fs::rename(root.join("ready.tmp"), root.join("ready")).unwrap();
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        }
    }
    if mode == "pinned-result-held" {
        let mut runtime = open_runtime(local_store(&root), 1, &plan, schemas.clone()).await;
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let first = fixture(fence(1), &schemas).remove(0);
        let AcceptResult::Accepted(token) = runtime.accept(first.input).await.unwrap() else {
            panic!("W1-G input was rejected")
        };
        drop(runtime.wait_for_publication(token).await.unwrap());
        let pinned = runtime.pin_cut(Epoch(1)).unwrap();
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pinned.read())
            .await
            .expect("predecessor pinned read timed out")
            .unwrap();
        let response = format!("{:?}", observed(&snapshot));
        let ready_temp = root.join("ready.tmp");
        std::fs::write(&ready_temp, mode).unwrap();
        std::fs::rename(ready_temp, root.join("ready")).unwrap();
        while !root.join("release").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        std::fs::write(root.join("pinned-response"), response).unwrap();
        drop(pinned);
        drop(runtime);
        return;
    }
    if mode == "p25-profile-write" || mode == "p25-allocator-write" {
        #[cfg(target_os = "linux")]
        {
            let owner_generation = std::env::var("ROCKSTREAM_P25_OWNER")
                .unwrap()
                .parse()
                .unwrap();
            let epoch_index = std::env::var("ROCKSTREAM_P25_EPOCH_INDEX")
                .unwrap()
                .parse()
                .unwrap();
            p25_write_child(
                root,
                owner_generation,
                epoch_index,
                mode == "p25-allocator-write",
            )
            .await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 allocator fault requires Linux");
    }
    if mode == "p25-partial-sst-profile" {
        #[cfg(target_os = "linux")]
        {
            let owner_generation = std::env::var("ROCKSTREAM_P25_OWNER")
                .unwrap()
                .parse()
                .unwrap();
            let epoch_index = std::env::var("ROCKSTREAM_P25_EPOCH_INDEX")
                .unwrap()
                .parse()
                .unwrap();
            p25_partial_sst_profile_child(root, owner_generation, epoch_index).await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 recovery profile requires Linux");
    }
    if mode == "p25-overload" {
        #[cfg(target_os = "linux")]
        {
            let owner_generation = std::env::var("ROCKSTREAM_P25_OWNER")
                .unwrap()
                .parse()
                .unwrap();
            p25_overload_child(root, owner_generation).await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 bounded overload requires Linux");
    }
    if mode == "p25-cancel-write" {
        #[cfg(target_os = "linux")]
        {
            let owner_generation = std::env::var("ROCKSTREAM_P25_OWNER")
                .unwrap()
                .parse()
                .unwrap();
            p25_cancel_child(root, owner_generation).await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 constrained cancellation requires Linux");
    }
    if mode == "p25-recover"
        || mode == "p25-cancel-recover"
        || mode == "p25-recover-diagnostic"
        || mode == "p25-recover-open-control"
    {
        #[cfg(target_os = "linux")]
        {
            let owner_generation = std::env::var("ROCKSTREAM_P25_OWNER")
                .unwrap()
                .parse()
                .unwrap();
            let epoch_index = std::env::var("ROCKSTREAM_P25_EPOCH_INDEX")
                .unwrap()
                .parse()
                .unwrap();
            p25_recover_child(
                root,
                owner_generation,
                epoch_index,
                mode != "p25-cancel-recover",
                mode != "p25-recover-open-control",
                mode == "p25-recover-diagnostic" || mode == "p25-recover-open-control",
            )
            .await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 constrained recovery requires Linux");
    }
    if mode == "p25-hot-key-fanout" {
        #[cfg(target_os = "linux")]
        {
            p25_hot_key_fanout_child(root).await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 hot-key profile requires Linux");
    }
    if mode == "p25-compaction-pressure" || mode == "p25-compaction-pressure-wide-input" {
        #[cfg(target_os = "linux")]
        {
            p25_compaction_pressure_child(root, mode == "p25-compaction-pressure-wide-input").await;
            return;
        }
        #[cfg(not(target_os = "linux"))]
        panic!("P2.5 compaction pressure requires Linux");
    }
    if mode == "group-quarantined" {
        let (mut durable_limits, mut constrained) = runtime_limits();
        durable_limits.max_input_segments = 5;
        constrained.engine.state_rows = 1;
        let views = quarantine_views(&plan, constrained.engine, runtime_limits().1.engine);
        let store = local_store_with_boundaries(&root, Some(root.join("ready"))).store;
        let mut runtime = DurableJoinCount::open_views(
            store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            constrained,
            schemas.clone(),
            &views,
        )
        .await
        .unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let cut = fixture(fence(1), &schemas).remove(0);
        let AcceptResult::Accepted(token) = runtime.accept(cut.input).await.unwrap() else {
            panic!("W1-G input was rejected")
        };
        runtime
            .wait_for_group_publication(PublicationGroupId(scope().stream), token)
            .await
            .unwrap();
        write_ready_marker(&root.join("ready"), "group-quarantined");
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        }
    }
    if let Some(count) = mode.strip_prefix("scaled-publish-inflight-") {
        let unrelated_count = count.parse::<usize>().unwrap();
        let (durable_limits, limits) = scaled_runtime_limits();
        let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
        let store = boundaries.store.clone();
        let mut runtime = DurableJoinCount::open(
            store,
            object_store::path::Path::from("metadata/root"),
            scope(),
            fence(1),
            durable_limits,
            limits,
            schemas.clone(),
            &plan,
        )
        .await
        .unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let history = fixture(fence(1), &schemas);
        let AcceptResult::Accepted(seed) = runtime.accept(history[0].input.clone()).await.unwrap()
        else {
            panic!("W1-G seed was rejected")
        };
        runtime.wait_for_publication(seed).await.unwrap();
        let (background, _, _) = unrelated_populated_groups(fence(1), &schemas, unrelated_count);
        let AcceptResult::Accepted(populate) = runtime.accept(background).await.unwrap() else {
            panic!("unrelated populated groups were rejected")
        };
        runtime.wait_for_publication(populate).await.unwrap();
        let mut fixed_input = history[1].input.clone();
        fixed_input.identity.sequence = Sequence(2);
        let AcceptResult::Accepted(fixed) = runtime.accept(fixed_input).await.unwrap() else {
            panic!("fixed-delta input was rejected")
        };
        std::fs::write(root.join("accepted-token"), format!("{fixed:?}")).unwrap();
        boundaries.skip_root_puts.store(1, Ordering::Release);
        boundaries.block_root_put.store(true, Ordering::Release);
        runtime.wait_for_publication(fixed).await.unwrap();
        panic!("child returned after the successful root CAS boundary")
    }
    if mode == "writer-acquired" {
        let store = local_store(&root);
        drop(open_runtime(store.clone(), 1, &plan, schemas.clone()).await);
        let _db = Db::builder(
            slate_db_path(scope(), &object_store::path::Path::from("metadata/root")),
            store,
        )
        .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(1))
        .build()
        .await
        .unwrap();
        write_ready_marker(&root.join("ready"), &mode);
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        }
    }
    if mode == "drop-precommit" || mode == "drop-postcommit" {
        let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
        let store = boundaries.store;
        let mut runtime = open_runtime(store, 2, &plan, schemas).await;
        if mode == "drop-precommit" {
            boundaries
                .block_root_before_put
                .store(true, Ordering::Release);
        } else {
            boundaries.block_root_put.store(true, Ordering::Release);
        }
        runtime
            .drop_publication_group(PublicationGroupId(scope().stream))
            .await
            .unwrap();
        panic!("child returned after retirement root boundary")
    }
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let store = boundaries.store.clone();
    let mut runtime = open_runtime(store, 1, &plan, schemas.clone()).await;
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let first = fixture(fence(1), &schemas).remove(0);
    let AcceptResult::Accepted(token) = runtime.accept(first.input).await.unwrap() else {
        panic!("W1-G input was rejected")
    };
    if mode == "staged" {
        runtime
            .stage_snapshot(PublicationGroupId(scope().stream), Epoch(1))
            .await
            .unwrap();
        assert!(matches!(
            runtime.pin_cut(Epoch(1)),
            Err(RuntimeError::WrongToken)
        ));
    } else if mode == "stage-inflight" {
        boundaries.block_slate_write.store(true, Ordering::Release);
        runtime.publish_pending().await.unwrap();
    } else if mode == "published" {
        let published = runtime.wait_for_publication(token).await.unwrap();
        assert_eq!(published.publication().upper, Epoch(1));
    } else if mode == "publish-inflight" {
        boundaries.skip_root_puts.store(1, Ordering::Release);
        boundaries.block_root_put.store(true, Ordering::Release);
        runtime.wait_for_publication(token).await.unwrap();
    }
    write_ready_marker(&root.join("ready"), &mode);
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug)]
struct LinuxMemoryProfile {
    vm_peak_kib: u64,
    vm_size_kib: u64,
    threads: u64,
    vm_hwm_kib: u64,
    rss_anon_kib: u64,
    rss_file_kib: u64,
    pss_kib: u64,
    shared_kib: u64,
    private_kib: u64,
    swap_kib: u64,
}

#[cfg(target_os = "linux")]
fn linux_kib(contents: &str, key: &str) -> u64 {
    contents
        .lines()
        .find_map(|line| {
            let (name, rest) = line.split_once(':')?;
            (name == key).then(|| rest.split_whitespace().next()?.parse().ok())?
        })
        .unwrap_or_else(|| panic!("missing Linux memory field {key}"))
}

#[cfg(target_os = "linux")]
fn linux_memory_profile() -> LinuxMemoryProfile {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let rollup = std::fs::read_to_string("/proc/self/smaps_rollup").unwrap();
    LinuxMemoryProfile {
        vm_peak_kib: linux_kib(&status, "VmPeak"),
        vm_size_kib: linux_kib(&status, "VmSize"),
        threads: linux_kib(&status, "Threads"),
        vm_hwm_kib: linux_kib(&status, "VmHWM"),
        rss_anon_kib: linux_kib(&status, "RssAnon"),
        rss_file_kib: linux_kib(&status, "RssFile"),
        pss_kib: linux_kib(&rollup, "Pss"),
        shared_kib: linux_kib(&rollup, "Shared_Clean")
            .checked_add(linux_kib(&rollup, "Shared_Dirty"))
            .unwrap(),
        private_kib: linux_kib(&rollup, "Private_Clean")
            .checked_add(linux_kib(&rollup, "Private_Dirty"))
            .unwrap(),
        swap_kib: linux_kib(&rollup, "Swap"),
    }
}

#[cfg(target_os = "linux")]
fn profile_fields(profile: LinuxMemoryProfile) -> String {
    format!(
        "vm_peak_kib={} vm_size_kib={} threads={} vm_hwm_kib={} rss_anon_kib={} rss_file_kib={} pss_kib={} shared_kib={} private_kib={} swap_kib={}",
        profile.vm_peak_kib,
        profile.vm_size_kib,
        profile.threads,
        profile.vm_hwm_kib,
        profile.rss_anon_kib,
        profile.rss_file_kib,
        profile.pss_kib,
        profile.shared_kib,
        profile.private_kib,
        profile.swap_kib
    )
}

#[cfg(target_os = "linux")]
fn linux_thread_name_counts() -> String {
    let mut counts = BTreeMap::<String, usize>::new();
    for task in std::fs::read_dir("/proc/self/task").unwrap() {
        let name = std::fs::read_to_string(task.unwrap().path().join("comm")).unwrap();
        *counts.entry(name.trim().to_owned()).or_default() += 1;
    }
    counts
        .into_iter()
        .map(|(name, count)| format!("{count}x{name}"))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(target_os = "linux")]
fn linux_virtual_map_summary() -> String {
    const HEAP: usize = 0;
    const STACK: usize = 1;
    const ANONYMOUS: usize = 2;
    const FILE_BACKED: usize = 3;
    const SPECIAL: usize = 4;

    let mappings = std::fs::read_to_string("/proc/self/maps").unwrap();
    let mut counts = [0usize; 5];
    let mut bytes = [0u64; 5];
    for line in mappings.lines() {
        let mut fields = line.split_whitespace();
        let range = fields.next().expect("mapping address range");
        let (start, end) = range.split_once('-').expect("mapping address separator");
        let size = u64::from_str_radix(end, 16)
            .unwrap()
            .checked_sub(u64::from_str_radix(start, 16).unwrap())
            .expect("mapping range is ordered");
        let path = line
            .splitn(6, char::is_whitespace)
            .nth(5)
            .unwrap_or_default()
            .trim();
        let class = if path == "[heap]" {
            HEAP
        } else if path.starts_with("[stack") {
            STACK
        } else if path.starts_with('[') {
            SPECIAL
        } else if path.starts_with('/') {
            FILE_BACKED
        } else {
            ANONYMOUS
        };
        counts[class] += 1;
        bytes[class] = bytes[class]
            .checked_add(size)
            .expect("mapping bytes overflow");
    }
    format!(
        "vmas={} heap_vmas={} heap_bytes={} stack_vmas={} stack_bytes={} anonymous_vmas={} anonymous_bytes={} file_vmas={} file_bytes={} special_vmas={} special_bytes={}",
        counts.iter().sum::<usize>(),
        counts[HEAP],
        bytes[HEAP],
        counts[STACK],
        bytes[STACK],
        counts[ANONYMOUS],
        bytes[ANONYMOUS],
        counts[FILE_BACKED],
        bytes[FILE_BACKED],
        counts[SPECIAL],
        bytes[SPECIAL],
    )
}

#[cfg(target_os = "linux")]
// shortcut: v1 hierarchy flags are not read, so report the visible ancestor minimum; inspect them before claiming an effective v1 cap.
fn linux_cgroup_visible_ancestor_min_at(membership: &str, mountinfo: &str) -> Option<String> {
    let memberships: Vec<_> = membership
        .lines()
        .filter_map(|line| {
            let (hierarchy, rest) = line.split_once(':')?;
            let (controllers, group) = rest.split_once(':')?;
            let v2 = hierarchy == "0" && controllers.is_empty();
            (v2 || controllers
                .split(',')
                .any(|controller| controller == "memory"))
            .then_some((v2, FsPath::new(group)))
        })
        .collect();
    for v2 in [false, true] {
        let Some((_, group)) = memberships.iter().find(|(member_v2, _)| *member_v2 == v2) else {
            continue;
        };
        for line in mountinfo.lines() {
            let Some((before, after)) = line.split_once(" - ") else {
                continue;
            };
            let before: Vec<_> = before.split_whitespace().collect();
            let after: Vec<_> = after.split_whitespace().collect();
            if before.len() < 5 || after.len() < 3 {
                continue;
            }
            let v1_memory = after[0] == "cgroup"
                && (after[1] == "memory" || after[2].split(',').any(|option| option == "memory"));
            if (v2 && after[0] != "cgroup2") || (!v2 && !v1_memory) {
                continue;
            }
            let mount_root = FsPath::new(before[3]);
            let mountpoint = PathBuf::from(before[4]);
            let relative = if *group == FsPath::new("/") {
                PathBuf::new()
            } else if let Ok(relative) = group.strip_prefix(mount_root) {
                relative.to_path_buf()
            } else {
                continue;
            };
            if relative
                .components()
                .any(|component| component == std::path::Component::ParentDir)
            {
                return None;
            }
            let filename = if v2 {
                "memory.max"
            } else {
                "memory.limit_in_bytes"
            };
            let mut current = mountpoint.join(relative);
            let mut finite_limit = None;
            let mut saw_limit = false;
            loop {
                match std::fs::read_to_string(current.join(filename)) {
                    Ok(contents) => {
                        saw_limit = true;
                        let value = contents.trim();
                        if value != "max" {
                            let limit = value.parse::<u64>().ok()?;
                            if !(v1_memory && limit >= (1 << 60)) {
                                finite_limit = Some(
                                    finite_limit.map_or(limit, |current: u64| current.min(limit)),
                                );
                            }
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => return None,
                }
                if current == mountpoint {
                    break;
                }
                current = current.parent()?.to_path_buf();
                if !current.starts_with(&mountpoint) {
                    break;
                }
            }
            if saw_limit {
                return finite_limit
                    .map(|limit| limit.to_string())
                    .or_else(|| Some("unlimited".to_owned()));
            }
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn linux_cgroup_visible_ancestor_min() -> String {
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    linux_cgroup_visible_ancestor_min_at(&membership, &mountinfo)
        .unwrap_or_else(|| "unavailable".to_owned())
}

#[cfg(target_os = "linux")]
#[test]
fn p25_cgroup_limit_probe_uses_mount_and_ancestor_limits() {
    let root = new_dir("p25-cgroup-membership");
    let v2_mount = root.join("cgroup2");
    let v2 = v2_mount.join("worker");
    std::fs::create_dir_all(&v2).unwrap();
    std::fs::write(v2_mount.join("memory.max"), "4194304\n").unwrap();
    std::fs::write(v2.join("memory.max"), "1048576\n").unwrap();
    assert_eq!(
        linux_cgroup_visible_ancestor_min_at(
            "0::/slice/worker",
            &format!(
                "29 1 0:1 /slice {} rw - cgroup2 cgroup rw",
                v2_mount.display()
            )
        ),
        Some("1048576".to_owned())
    );

    let v1_mount = root.join("cgroup-v1-memory");
    let v1 = v1_mount.join("worker");
    std::fs::create_dir_all(&v1).unwrap();
    std::fs::write(v1_mount.join("memory.limit_in_bytes"), "8388608\n").unwrap();
    std::fs::write(v1.join("memory.limit_in_bytes"), "4194304\n").unwrap();
    std::fs::write(v2_mount.join("memory.max"), "1048576\n").unwrap();
    assert_eq!(
        linux_cgroup_visible_ancestor_min_at(
            "0::/slice/worker\n5:cpu,memory:/slice/worker",
            &format!(
                "29 1 0:1 /slice {} rw - cgroup2 cgroup rw\n30 1 0:2 /slice {} rw - cgroup memory rw,memory",
                v2_mount.display(),
                v1_mount.display(),
            )
        ),
        Some("4194304".to_owned())
    );
    std::fs::write(v1.join("memory.limit_in_bytes"), "9223372036854771712\n").unwrap();
    assert_eq!(
        linux_cgroup_visible_ancestor_min_at(
            "5:cpu,memory:/slice/worker",
            &format!(
                "30 1 0:2 /slice {} rw - cgroup memory rw,memory",
                v1_mount.display()
            )
        ),
        Some("8388608".to_owned())
    );

    let outside_v2 = root.join("outside-cgroup");
    std::fs::create_dir_all(&outside_v2).unwrap();
    std::fs::write(outside_v2.join("memory.max"), "1\n").unwrap();
    assert_eq!(
        linux_cgroup_visible_ancestor_min_at(
            "0::/slice/../outside-cgroup",
            &format!(
                "29 1 0:1 /slice {} rw - cgroup2 cgroup rw",
                v2_mount.display()
            )
        ),
        None
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
fn parse_profile_field(profile: &str, key: &str) -> u64 {
    profile
        .split_whitespace()
        .find_map(|field| {
            let (name, value) = field.split_once('=')?;
            (name == key).then(|| value.parse().ok())?
        })
        .unwrap_or_else(|| panic!("missing memory profile field {key}: {profile}"))
}

#[cfg(target_os = "linux")]
fn run_p25_child(
    root: &FsPath,
    mode: &str,
    owner_generation: u64,
    epoch_index: usize,
    address_space_limit_bytes: Option<u64>,
) -> std::process::Output {
    let executable = std::env::current_exe().unwrap();
    let mut command;
    if let Some(limit) = address_space_limit_bytes {
        command = Command::new("prlimit");
        command
            .arg(format!("--as={limit}"))
            .arg("--")
            .arg(executable);
        command.env(
            "ROCKSTREAM_P25_ADDRESS_SPACE_LIMIT_BYTES",
            limit.to_string(),
        );
    } else {
        command = Command::new(executable);
    }
    command
        .arg("--exact")
        .arg("tests::sigkill_child")
        .arg("--nocapture")
        .env("ROCKSTREAM_ISSUE448_CHILD", mode)
        .env("ROCKSTREAM_ISSUE448_ROOT", root)
        .env("ROCKSTREAM_P25_OWNER", owner_generation.to_string())
        .env("ROCKSTREAM_P25_EPOCH_INDEX", epoch_index.to_string())
        .output()
        .unwrap()
}

#[cfg(target_os = "linux")]
fn p25_allocator_fault(
    root: &FsPath,
    owner_generation: u64,
    epoch_index: usize,
    address_space_limit_bytes: u64,
) {
    for marker in [
        "ready",
        "accepted-token",
        "child-profile",
        "recovery-profile",
    ] {
        let marker = root.join(marker);
        if marker.exists() {
            std::fs::remove_file(marker).unwrap();
        }
    }
    let child = run_p25_child(
        root,
        "p25-allocator-write",
        owner_generation,
        epoch_index,
        Some(address_space_limit_bytes),
    );
    let boundary = std::fs::read_to_string(root.join("ready")).unwrap();
    assert!(
        boundary.starts_with("allocator-pressure:g2/db/") && boundary.ends_with(".sst"),
        "allocator did not fail after a SlateDB SST write: {boundary}"
    );
    assert_eq!(child.status.code(), None);
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&child.status),
        Some(6),
        "allocator failure did not abort the constrained process: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(
        String::from_utf8_lossy(&child.stderr).contains("memory allocation of"),
        "missing allocator failure evidence: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let accepted_token = std::fs::read_to_string(root.join("accepted-token")).unwrap();
    let prelude = std::fs::read_to_string(root.join("child-profile")).unwrap();
    eprintln!(
        "P2.5 allocator fault: owner_generation={owner_generation} accepted_token={accepted_token} child_profile={prelude} boundary={boundary} exit_signal=SIGABRT stderr={}",
        String::from_utf8_lossy(&child.stderr).trim()
    );
}

#[cfg(target_os = "linux")]
async fn p25_seed_root(
    root: &FsPath,
    unrelated_group_count: usize,
) -> (BTreeMap<i64, Row>, BTreeMap<i64, Row>) {
    let (durable_limits, limits) = runtime_limits();
    let (plan, schemas) = plans();
    let mut runtime = DurableJoinCount::open(
        local_store(root),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let history = fixture(fence(1), &schemas);
    let AcceptResult::Accepted(seed) = runtime.accept(history[0].input.clone()).await.unwrap()
    else {
        panic!("P2.5 W1-G seed was rejected")
    };
    runtime.wait_for_publication(seed).await.unwrap();
    assert_eq!(
        observed(&runtime.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
        expected(&history[0].customers, &history[0].orders)
    );
    let (background, customers, orders) =
        unrelated_populated_groups(fence(1), &schemas, unrelated_group_count);
    let AcceptResult::Accepted(populate) = runtime.accept(background).await.unwrap() else {
        panic!("P2.5 background population was rejected")
    };
    runtime.wait_for_publication(populate).await.unwrap();
    let mut expected_customers = history[0].customers.clone();
    expected_customers.extend(customers.clone());
    let mut expected_orders = history[0].orders.clone();
    expected_orders.extend(orders.clone());
    assert_eq!(
        observed(&runtime.pin_cut(Epoch(2)).unwrap().read().await.unwrap()),
        expected(&expected_customers, &expected_orders)
    );
    drop(runtime);
    (customers, orders)
}

#[cfg(target_os = "linux")]
async fn p25_write_child(
    root: PathBuf,
    owner_generation: u64,
    epoch_index: usize,
    allocate_until_failure: bool,
) {
    let (durable_limits, limits) = runtime_limits();
    let (plan, schemas) = plans();
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let mut runtime = DurableJoinCount::open(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    let mut input = fixture(fence(owner_generation), &schemas)
        .remove(epoch_index)
        .input;
    input.identity.sequence = Sequence(u64::try_from(epoch_index + 1).unwrap());
    let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
        panic!("P2.5 accepted W1-G input was rejected")
    };
    std::fs::write(root.join("accepted-token"), format!("{token:?}")).unwrap();
    if allocate_until_failure {
        let profile = profile_fields(linux_memory_profile());
        std::fs::write(root.join("child-profile"), &profile).unwrap();
        boundaries
            .allocate_until_failure_on_slate_write
            .store(true, Ordering::Release);
        runtime.wait_for_publication(token).await.unwrap();
        panic!("allocator failure did not terminate the constrained process");
    }
    runtime.wait_for_publication(token).await.unwrap();
    std::fs::write(
        root.join("profile-published"),
        profile_fields(linux_memory_profile()),
    )
    .unwrap();
}

#[cfg(target_os = "linux")]
async fn p25_partial_sst_profile_child(root: PathBuf, owner_generation: u64, epoch_index: usize) {
    let (durable_limits, limits) = runtime_limits();
    let (plan, schemas) = plans();
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let mut runtime = DurableJoinCount::open(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    let mut input = fixture(fence(owner_generation), &schemas)
        .remove(epoch_index)
        .input;
    input.identity.sequence = Sequence(u64::try_from(epoch_index + 1).unwrap());
    let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
        panic!("P2.5 recovery profile input was rejected")
    };
    assert_eq!(
        runtime.status().accepted_upper,
        Epoch(epoch_index as u64 + 2)
    );
    assert_eq!(
        runtime.status().published_upper,
        Epoch(epoch_index as u64 + 1)
    );
    let marker = root.join("ready");
    let _ = std::fs::remove_file(&marker);
    boundaries.block_slate_write.store(true, Ordering::Release);
    {
        let publication = runtime.wait_for_publication(token);
        tokio::pin!(publication);
        tokio::select! {
            _ = &mut publication => panic!("profiled partial-SST publication completed"),
            _ = wait_for_marker(&marker) => {}
        }
    }
    let boundary = std::fs::read_to_string(&marker).unwrap();
    assert!(
        boundary.starts_with("g2/db/") && boundary.ends_with(".sst"),
        "recovery profile did not stop after the SlateDB object write: {boundary}"
    );
    std::fs::write(root.join("accepted-token"), format!("{token:?}")).unwrap();
    let profile = profile_fields(linux_memory_profile());
    std::fs::write(root.join("accepted-profile"), &profile).unwrap();
    eprintln!(
        "P2.5 partial-SST profile: owner_generation={owner_generation} accepted_token={token:?} epoch_index={epoch_index} boundary={boundary} profile={profile}"
    );
    drop(runtime);
}

#[cfg(target_os = "linux")]
fn slatedb_file_bytes(root: &FsPath) -> (usize, u64) {
    let mut pending = vec![root.to_owned()];
    let (mut files, mut bytes) = (0usize, 0u64);
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("failed to inspect {}: {error}", entry.path().display()),
            };
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() {
                files += 1;
                bytes = bytes.checked_add(metadata.len()).unwrap();
            }
        }
    }
    (files, bytes)
}

#[cfg(target_os = "linux")]
fn held_snapshot_backing_bytes(snapshots: &[ResultSnapshot], capacity: usize) -> usize {
    capacity
        .checked_mul(size_of::<ResultSnapshot>())
        .and_then(|bytes| {
            snapshots.iter().try_fold(bytes, |bytes, snapshot| {
                let row_bytes = snapshot.rows.iter().try_fold(
                    snapshot
                        .rows
                        .capacity()
                        .checked_mul(size_of::<(Row, i64)>())?,
                    |bytes, (row, _)| bytes.checked_add(row.allocated_bytes()?),
                )?;
                bytes
                    .checked_add(snapshot.schema.allocated_bytes()?)?
                    .checked_add(row_bytes)
            })
        })
        .expect("snapshot backing estimate overflowed")
}

#[cfg(target_os = "linux")]
async fn p25_hot_key_fanout_child(root: PathBuf) {
    let (plan, schemas) = plans();
    let (durable_limits, limits) = scaled_runtime_limits();
    let transaction_limit = durable_limits.admission.max_changes_per_transaction;
    let max_input_segments = durable_limits.max_input_segments;
    let key_image_limit = durable_limits.admission.max_primary_key_images;
    let state_row_limit = limits.engine.state_rows;
    let input_row_limit = limits.engine.input_rows;
    let work_limit = limits.engine.work;
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let mut runtime = DurableJoinCount::open(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let customer_id = 90_000;
    let customers = BTreeMap::from([(
        customer_id,
        Row::new(
            &schemas[0].image,
            vec![Value::BigInt(customer_id), Value::Text("hot".to_owned())],
        )
        .unwrap(),
    )]);
    let decimal = DecimalType::new(18, 2).unwrap();
    let mut orders = BTreeMap::new();
    for index in 0..16 {
        let id = 100_000 + i64::from(index);
        orders.insert(
            id,
            Row::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(id),
                    Value::BigInt(customer_id),
                    Value::Decimal(Decimal::new(decimal, 100).unwrap()),
                ],
            )
            .unwrap(),
        );
    }
    let mut seed_changes = pk_changes(CUSTOMERS, &schemas[0].key, &BTreeMap::new(), &customers);
    seed_changes.extend(pk_changes(
        ORDERS,
        &schemas[1].key,
        &BTreeMap::new(),
        &orders,
    ));
    let seed = InputTransaction {
        identity: InputIdentity {
            client: CLIENT,
            generation: GENERATION,
            sequence: Sequence(1),
        },
        fence: fence(1),
        schemas: schemas.to_vec(),
        source_transaction: None,
        changes: seed_changes,
    };
    let AcceptResult::Accepted(token) = runtime.accept(seed).await.unwrap() else {
        panic!("hot-key fanout 16 seed was rejected")
    };
    runtime.wait_for_publication(token).await.unwrap();

    let seed_pin = runtime.pin_cut(Epoch(1)).unwrap();
    let seed_expected = expected(&customers, &orders);
    let seed_snapshot = seed_pin.read().await.unwrap();
    assert_eq!(
        observed(&seed_snapshot),
        seed_expected,
        "hot-key fanout result at seed cut"
    );
    let mut retained_pins = vec![seed_pin];
    let mut expected_cuts = vec![seed_expected];
    let mut held_snapshots = vec![seed_snapshot];
    let seed_profile = profile_fields(linux_memory_profile());
    std::fs::write(root.join("profile-fanout-16"), &seed_profile).unwrap();
    let (engine_state_rows, engine_state_bytes) = runtime.views[&runtime.default_group].views
        [&ViewId(scope().stream)]
        .engine
        .accounted_state()
        .expect("engine state charge overflowed");
    let (slatedb_files, slatedb_bytes) = slatedb_file_bytes(&root.join("g2/db"));
    let snapshot_bytes = held_snapshot_backing_bytes(&held_snapshots, held_snapshots.capacity());
    assert!(engine_state_rows > 0 && engine_state_rows <= state_row_limit);
    assert!(engine_state_bytes > 0 && engine_state_bytes <= limits.engine.bytes);
    assert!(slatedb_files > 0 && slatedb_bytes > 0 && snapshot_bytes > 0);
    eprintln!(
        "P2.5 hot-key fanout: fanout=16 transaction_changes=17 transaction_limit={transaction_limit} key_image_limit={key_image_limit} max_input_segments={max_input_segments} input_row_limit={input_row_limit} state_row_limit={state_row_limit} work_limit={work_limit} engine_state_rows={engine_state_rows} engine_state_bytes={engine_state_bytes} held_result_snapshots=1 snapshot_backing_bytes={snapshot_bytes} slatedb_files={slatedb_files} slatedb_file_bytes={slatedb_bytes} retained_pins=1 overlap_read_with_root_response_blocked=false exact_cut=true profile={seed_profile}"
    );
    if let Ok(limit) = std::env::var("ROCKSTREAM_P25_ADDRESS_SPACE_LIMIT_BYTES") {
        let limit = limit.parse::<u64>().unwrap();
        let open_profile = profile_fields(linux_memory_profile());
        std::fs::write(root.join("profile-before-fanout"), &open_profile).unwrap();
        tokio::task::yield_now().await;
        let no_work_profile = profile_fields(linux_memory_profile());
        std::fs::write(root.join("profile-no-work"), &no_work_profile).unwrap();
        eprintln!(
            "P2.5 hot-key no-work control: RLIMIT_AS_bytes={limit} before_fanout={open_profile} after_no_work={no_work_profile}"
        );
    }
    for (rung, target_fanout) in [64usize, 255].into_iter().enumerate() {
        let previous_orders = orders.clone();
        for index in previous_orders.len()..target_fanout {
            let id = 100_000 + i64::try_from(index).unwrap();
            orders.insert(
                id,
                Row::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(id),
                        Value::BigInt(customer_id),
                        Value::Decimal(Decimal::new(decimal, 100).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let input = InputTransaction {
            identity: InputIdentity {
                client: CLIENT,
                generation: GENERATION,
                sequence: Sequence(u64::try_from(rung + 2).unwrap()),
            },
            fence: fence(1),
            schemas: schemas.to_vec(),
            source_transaction: None,
            changes: pk_changes(ORDERS, &schemas[1].key, &previous_orders, &orders),
        };
        let overlap_read = target_fanout == 255;
        let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
            panic!("hot-key fanout {target_fanout} was rejected")
        };
        if overlap_read {
            boundaries.block_root_put.store(true, Ordering::Release);
        }
        let expected_previous = expected_cuts.last().unwrap();
        let previous_snapshot = if overlap_read {
            let publication = runtime.wait_for_publication(token);
            tokio::pin!(publication);
            let marker = root.join("ready");
            tokio::select! {
                _ = &mut publication => panic!("publication completed before its root response was blocked"),
                _ = wait_for_marker(&marker) => {}
            }
            let snapshot = retained_pins.last().unwrap().read().await.unwrap();
            boundaries.release_root_put.notify_one();
            publication.await.unwrap();
            snapshot
        } else {
            let (snapshot, publication) = tokio::join!(
                retained_pins.last().unwrap().read(),
                runtime.wait_for_publication(token)
            );
            publication.unwrap();
            snapshot.unwrap()
        };
        assert_eq!(
            observed(&previous_snapshot),
            *expected_previous,
            "retained cut changed during fanout {target_fanout} publication"
        );

        let cut = Epoch(u64::try_from(rung + 2).unwrap());
        let pinned = runtime.pin_cut(cut).unwrap();
        let snapshot = pinned.read().await.unwrap();
        assert_eq!(
            observed(&snapshot),
            expected(&customers, &orders),
            "hot-key fanout result at cut {cut:?}"
        );
        expected_cuts.push(expected(&customers, &orders));
        retained_pins.push(pinned);
        held_snapshots.push(snapshot);
        let profile = profile_fields(linux_memory_profile());
        std::fs::write(
            root.join(format!("profile-fanout-{target_fanout}")),
            &profile,
        )
        .unwrap();
        let (engine_state_rows, engine_state_bytes) = runtime.views[&runtime.default_group].views
            [&ViewId(scope().stream)]
            .engine
            .accounted_state()
            .expect("engine state charge overflowed");
        let (slatedb_files, slatedb_bytes) = slatedb_file_bytes(&root.join("g2/db"));
        let snapshot_bytes =
            held_snapshot_backing_bytes(&held_snapshots, held_snapshots.capacity());
        assert!(engine_state_rows > 0 && engine_state_rows <= state_row_limit);
        assert!(engine_state_bytes > 0 && engine_state_bytes <= limits.engine.bytes);
        assert!(slatedb_files > 0 && slatedb_bytes > 0 && snapshot_bytes > 0);
        eprintln!(
            "P2.5 hot-key fanout: fanout={target_fanout} transaction_changes={} transaction_limit={transaction_limit} key_image_limit={key_image_limit} max_input_segments={max_input_segments} input_row_limit={input_row_limit} state_row_limit={state_row_limit} work_limit={work_limit} engine_state_rows={engine_state_rows} engine_state_bytes={engine_state_bytes} held_result_snapshots={} snapshot_backing_bytes={snapshot_bytes} slatedb_files={slatedb_files} slatedb_file_bytes={slatedb_bytes} retained_pins={} overlap_read_with_root_response_blocked={overlap_read} exact_cut=true profile={profile}",
            orders.len() - previous_orders.len(),
            held_snapshots.len(),
            retained_pins.len()
        );
    }
    for (index, (snapshot, expected_cut)) in held_snapshots.iter().zip(&expected_cuts).enumerate() {
        assert_eq!(
            observed(snapshot),
            *expected_cut,
            "held result snapshot at cut {} after later publications",
            index + 1
        );
    }
    for (index, (pinned, expected_cut)) in retained_pins.iter().zip(&expected_cuts).enumerate() {
        assert_eq!(
            observed(&pinned.read().await.unwrap()),
            *expected_cut,
            "retained hot-key cut {} after later publications",
            index + 1
        );
    }
    if let Ok(limit) = std::env::var("ROCKSTREAM_P25_ADDRESS_SPACE_LIMIT_BYTES") {
        let limit = limit.parse::<u64>().unwrap();
        let final_profile = profile_fields(linux_memory_profile());
        std::fs::write(root.join("profile-final"), &final_profile).unwrap();
        let pre_control_vm_peak_bytes = parse_profile_field(&final_profile, "vm_peak_kib")
            .checked_mul(1024)
            .unwrap();
        let pre_control_vm_size_bytes = parse_profile_field(&final_profile, "vm_size_kib")
            .checked_mul(1024)
            .unwrap();
        let pre_control_headroom_bytes = limit.checked_sub(pre_control_vm_peak_bytes).unwrap();
        const MIN_NEGATIVE_CONTROL_BYTES: u64 = 8 * 1024 * 1024;
        const MAX_NEGATIVE_CONTROL_BYTES: u64 = 256 * 1024 * 1024;
        const NEGATIVE_CONTROL_HEADROOM_BYTES: u64 = 126 * 1024 * 1024;
        let target_peak_bytes = pre_control_vm_peak_bytes
            .checked_add(MIN_NEGATIVE_CONTROL_BYTES)
            .unwrap()
            .max(limit.checked_sub(NEGATIVE_CONTROL_HEADROOM_BYTES).unwrap());
        let negative_control_bytes = target_peak_bytes
            .checked_sub(pre_control_vm_size_bytes)
            .unwrap_or_else(|| {
                panic!("live VmSize already exceeds negative-control target: {final_profile}")
            });
        assert!(
            (MIN_NEGATIVE_CONTROL_BYTES..=MAX_NEGATIVE_CONTROL_BYTES)
                .contains(&negative_control_bytes),
            "hot-key profile is outside the frozen negative-control range: profile={final_profile} limit={limit}"
        );
        std::fs::write(
            root.join("negative-control-bytes"),
            negative_control_bytes.to_string(),
        )
        .unwrap();
        let mut negative_control = Vec::<u8>::new();
        negative_control
            .try_reserve_exact(usize::try_from(negative_control_bytes).unwrap())
            .unwrap();
        std::hint::black_box(&negative_control);
        let negative_profile = profile_fields(linux_memory_profile());
        std::fs::write(root.join("profile-negative-control"), &negative_profile).unwrap();
        eprintln!("P2.5 hot-key final profile: profile={final_profile} RLIMIT_AS_bytes={limit}");
        eprintln!(
            "P2.5 hot-key negative control: extra_mapping_bytes={negative_control_bytes} pre_control_headroom_bytes={pre_control_headroom_bytes} profile={negative_profile} RLIMIT_AS_bytes={limit}"
        );
    }
    let captured_profile = std::fs::read_to_string(root.join("profile-fanout-255")).unwrap();
    let phase = if std::env::var_os("ROCKSTREAM_P25_ADDRESS_SPACE_LIMIT_BYTES").is_some() {
        "constrained-after-negative-control"
    } else {
        "unconstrained-after-fanout"
    };
    eprintln!(
        "P2.5 hot-key virtual-map observation: phase={phase} captured_profile={captured_profile} thread_names={} maps={} (reported after all reserved profiles were captured)",
        linux_thread_name_counts(),
        linux_virtual_map_summary(),
    );
}

#[cfg(target_os = "linux")]
async fn p25_compaction_pressure_child(root: PathBuf, wide_input: bool) {
    let (plan, schemas) = if wide_input {
        p25_wide_input_plans()
    } else {
        plans()
    };
    let (durable_limits, limits) = scaled_runtime_limits();
    let transaction_limit = durable_limits.admission.max_changes_per_transaction;
    let transaction_byte_limit = durable_limits.admission.max_transaction_bytes;
    let key_image_limit = durable_limits.admission.max_primary_key_images;
    let max_input_segments = durable_limits.max_input_segments;
    let input_row_limit = limits.engine.input_rows;
    let state_row_limit = limits.engine.state_rows;
    let output_row_limit = limits.engine.output_rows;
    let engine_byte_limit = limits.engine.bytes;
    let work_limit = limits.engine.work;
    let max_snapshot_bytes = limits.max_snapshot_bytes;
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let mut runtime = DurableJoinCount::open(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(1),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();

    let db = runtime.db.as_ref().expect("test runtime database").clone();
    let db_path = slate_db_path(scope(), &object_store::path::Path::from("metadata/root"));
    let admin = AdminBuilder::new(db_path, boundaries.store.clone()).build();
    let customer_id = 90_001;
    let mut customers = BTreeMap::from([(
        customer_id,
        Row::new(
            &schemas[0].image,
            vec![Value::BigInt(customer_id), Value::Text("hot".to_owned())],
        )
        .unwrap(),
    )]);
    let decimal = DecimalType::new(18, 2).unwrap();
    const PAYLOAD_BYTES_PER_ORDER: usize = 1_500;
    let payload = "p".repeat(PAYLOAD_BYTES_PER_ORDER);
    let orders: BTreeMap<_, _> = (0..255)
        .map(|index| {
            let id = 100_000 + i64::from(index);
            let mut values = vec![
                Value::BigInt(id),
                Value::BigInt(customer_id),
                Value::Decimal(Decimal::new(decimal, 100).unwrap()),
            ];
            if wide_input {
                values.push(Value::Text(payload.clone()));
            }
            (id, Row::new(&schemas[1].image, values).unwrap())
        })
        .collect();

    let mut seed_changes = pk_changes(CUSTOMERS, &schemas[0].key, &BTreeMap::new(), &customers);
    seed_changes.extend(pk_changes(
        ORDERS,
        &schemas[1].key,
        &BTreeMap::new(),
        &orders,
    ));
    assert_eq!(seed_changes.len(), 256);

    let mut retained_pins = Vec::with_capacity(4);
    let mut held_snapshots = Vec::with_capacity(4);
    let mut expected_cuts = Vec::with_capacity(4);
    let mut publication_millis = Vec::with_capacity(4);
    let mut memtable_flush_millis = Vec::with_capacity(4);
    let mut stage_metrics = Vec::with_capacity(4);
    for epoch in 1..=4_u64 {
        let changes = if epoch == 1 {
            seed_changes.clone()
        } else {
            let previous = customers.clone();
            customers.insert(
                customer_id,
                Row::new(
                    &schemas[0].image,
                    vec![
                        Value::BigInt(customer_id),
                        Value::Text(format!("region-{epoch}")),
                    ],
                )
                .unwrap(),
            );
            pk_changes(CUSTOMERS, &schemas[0].key, &previous, &customers)
        };
        let input = InputTransaction {
            identity: InputIdentity {
                client: CLIENT,
                generation: GENERATION,
                sequence: Sequence(epoch),
            },
            fence: fence(1),
            schemas: schemas.to_vec(),
            source_transaction: None,
            changes,
        };
        let started = std::time::Instant::now();
        let accepted =
            tokio::time::timeout(std::time::Duration::from_secs(30), runtime.accept(input))
                .await
                .expect("compaction-pressure input admission timed out")
                .unwrap();
        let AcceptResult::Accepted(token) = accepted else {
            panic!("compaction pressure input at epoch {epoch} was rejected")
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            runtime.wait_for_publication(token),
        )
        .await
        .expect("compaction-pressure publication timed out")
        .unwrap();
        publication_millis.push(started.elapsed().as_millis());

        let pin = runtime.pin_cut(Epoch(epoch)).unwrap();
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pin.read())
            .await
            .expect("pinned compaction-pressure read timed out")
            .unwrap();
        let expected_cut = if wide_input {
            expected_with_unused_order_payload(&customers, &orders)
        } else {
            expected(&customers, &orders)
        };
        assert_eq!(
            observed(&snapshot),
            expected_cut,
            "exact W1-G result at compaction-pressure cut {epoch}"
        );
        retained_pins.push(pin);
        held_snapshots.push(snapshot);
        expected_cuts.push(expected_cut);
        stage_metrics.push(runtime.last_stage_metrics);

        if epoch < 4 {
            let started = std::time::Instant::now();
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                }),
            )
            .await
            .unwrap_or_else(|_| panic!("forced memtable flush for cut {epoch} timed out"))
            .unwrap();
            memtable_flush_millis.push(started.elapsed().as_millis());
        }
    }

    // Arm the output gate only after all four cuts are published and pinned.
    // The final flush and compaction can complete in either order; if the flush
    // is waiting on the gated output, read the retained cuts before releasing it.
    boundaries
        .block_compaction_output
        .store(true, Ordering::Release);
    let compaction_started = boundaries.compaction_output_started.notified();
    tokio::pin!(compaction_started);
    let flush_started = std::time::Instant::now();
    let final_flush = db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    });
    tokio::pin!(final_flush);
    let flush_completed_before_compaction = tokio::select! {
        result = &mut final_flush => {
            result.unwrap();
            true
        }
        marker = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            &mut compaction_started,
        ) => {
            marker.expect("SlateDB did not begin a compacted SST output within 30 seconds");
            false
        }
    };
    if flush_completed_before_compaction {
        tokio::time::timeout(std::time::Duration::from_secs(30), &mut compaction_started)
            .await
            .expect("SlateDB compaction output did not start after the final flush");
    }
    let in_flight_profile = profile_fields(linux_memory_profile());
    let (engine_state_rows, engine_state_bytes) = runtime.views[&runtime.default_group].views
        [&ViewId(scope().stream)]
        .engine
        .accounted_state()
        .expect("engine state charge overflowed");
    assert!(engine_state_rows > 0 && engine_state_rows <= state_row_limit);
    assert!(engine_state_bytes > 0 && engine_state_bytes <= engine_byte_limit);
    let held_snapshot_bytes =
        held_snapshot_backing_bytes(&held_snapshots, held_snapshots.capacity());
    let in_flight_manifest = admin
        .read_manifest(None)
        .await
        .unwrap()
        .expect("SlateDB manifest missing during compaction");

    // Read every durable cut while the compactor is paused before publishing
    // its output object. This checks that retained readers still resolve their
    // exact source versions while maintenance is active.
    for (index, (pin, expected_cut)) in retained_pins.iter().zip(&expected_cuts).enumerate() {
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pin.read())
            .await
            .expect("retained pinned read timed out during compaction")
            .unwrap();
        assert_eq!(
            observed(&snapshot),
            *expected_cut,
            "retained durable cut {} during compaction",
            index + 1
        );
    }
    let during_profile = profile_fields(linux_memory_profile());
    std::fs::write(root.join("profile-compaction-in-flight"), &during_profile).unwrap();
    eprintln!(
        "P2.5 SlateDB compaction overlap: accepted_cuts=4 fanout=255 transaction_changes=256 transaction_limit={transaction_limit} transaction_byte_limit={transaction_byte_limit} key_image_limit={key_image_limit} max_input_segments={max_input_segments} input_row_limit={input_row_limit} state_row_limit={state_row_limit} output_row_limit={output_row_limit} engine_byte_limit={engine_byte_limit} work_limit={work_limit} max_snapshot_bytes={max_snapshot_bytes} wide_input={wide_input} order_payload_bytes={} total_order_payload_bytes={} max_unflushed_bytes={} l0_during_output={} compacted_runs_before={} engine_state_rows={engine_state_rows} engine_state_bytes={engine_state_bytes} held_snapshots={} held_snapshot_backing_bytes={held_snapshot_bytes} stage_metrics={stage_metrics:?} publication_ms={publication_millis:?} completed_memtable_flush_ms={memtable_flush_millis:?} final_flush_completed_before_compaction={flush_completed_before_compaction} profile_before_reads={in_flight_profile} profile_after_reads={during_profile}",
        if wide_input {
            PAYLOAD_BYTES_PER_ORDER
        } else {
            0
        },
        if wide_input {
            PAYLOAD_BYTES_PER_ORDER * orders.len()
        } else {
            0
        },
        max_snapshot_bytes * 2,
        in_flight_manifest.l0().len(),
        in_flight_manifest.compacted().len(),
        held_snapshots.len(),
    );

    // Release the object-store completion boundary before awaiting a final
    // flush that may be waiting for this compaction to publish its output.
    boundaries.release_compaction_output.notify_one();
    if !flush_completed_before_compaction {
        tokio::time::timeout(std::time::Duration::from_secs(30), &mut final_flush)
            .await
            .expect("final memtable flush did not resume after compaction output release")
            .unwrap();
    }
    memtable_flush_millis.push(flush_started.elapsed().as_millis());
    let compaction_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let completed_manifest = loop {
        if let Some(manifest) = admin.read_manifest(None).await.unwrap()
            && !manifest.compacted().is_empty()
            && boundaries.compaction_output_writes.load(Ordering::Acquire) > 0
        {
            break manifest;
        }
        assert!(
            tokio::time::Instant::now() < compaction_deadline,
            "compaction output did not reach a compacted manifest within 30 seconds"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    let after_profile = profile_fields(linux_memory_profile());
    let (slatedb_files, slatedb_bytes) = slatedb_file_bytes(&root.join("g2/db"));
    for (index, (pin, expected_cut)) in retained_pins.iter().zip(&expected_cuts).enumerate() {
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(30), pin.read())
            .await
            .expect("retained pinned read timed out after compaction")
            .unwrap();
        assert_eq!(
            observed(&snapshot),
            *expected_cut,
            "retained durable cut {} after compaction",
            index + 1
        );
    }
    eprintln!(
        "P2.5 SlateDB compaction complete: compacted_output_writes={} compacted_runs={} l0_after={} slatedb_files={slatedb_files} slatedb_file_bytes={slatedb_bytes} forced_memtable_flush_ms={memtable_flush_millis:?} profile={after_profile} exact_cuts_verified=4",
        boundaries.compaction_output_writes.load(Ordering::Acquire),
        completed_manifest.compacted().len(),
        completed_manifest.l0().len(),
    );
    std::fs::write(root.join("profile-compaction-complete"), &after_profile).unwrap();
}

#[cfg(target_os = "linux")]
async fn wait_for_marker(path: &FsPath) {
    for _ in 0..500 {
        if path.exists() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!(
        "timed out waiting for persistence boundary marker: {}",
        path.display()
    );
}

#[cfg(target_os = "linux")]
async fn p25_cancel_child(root: PathBuf, owner_generation: u64) {
    let boundaries = local_store_with_boundaries(&root, Some(root.join("ready")));
    let (plan, schemas) = plans();
    let (durable_limits, limits) = runtime_limits();
    let mut runtime = DurableJoinCount::open(
        boundaries.store.clone(),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    let history = fixture(fence(owner_generation), &schemas);
    let AcceptResult::Accepted(seed) = runtime.accept(history[0].input.clone()).await.unwrap()
    else {
        panic!("W1-G seed was rejected")
    };
    runtime.wait_for_publication(seed).await.unwrap();
    let AcceptResult::Accepted(token) = runtime.accept(history[1].input.clone()).await.unwrap()
    else {
        panic!("W1-G update was rejected")
    };
    boundaries.block_slate_write.store(true, Ordering::Release);
    {
        let marker = root.join("ready");
        let publication = runtime.wait_for_publication(token);
        tokio::pin!(publication);
        tokio::select! {
            _ = &mut publication => panic!("blocked SlateDB publication completed"),
            _ = wait_for_marker(&marker) => {}
        }
    }
    assert_eq!(runtime.status().accepted_upper, Epoch(2));
    assert_eq!(runtime.status().published_upper, Epoch(1));
    let profile = profile_fields(linux_memory_profile());
    std::fs::write(root.join("accepted-token"), format!("{token:?}")).unwrap();
    std::fs::write(root.join("cancel-profile"), &profile).unwrap();
    eprintln!(
        "P2.5 constrained cancellation: owner_generation={owner_generation} accepted_token={token:?} accepted_upper=2 published_upper=1 profile={profile}"
    );
    drop(runtime);
}

#[cfg(target_os = "linux")]
async fn p25_overload_child(root: PathBuf, owner_generation: u64) {
    let (durable_limits, limits) = runtime_limits();
    let (plan, schemas) = plans();
    let mut runtime = DurableJoinCount::open(
        local_store(&root),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    let history = fixture(fence(owner_generation), &schemas);
    let (_, customers, orders) = unrelated_populated_groups(fence(owner_generation), &schemas, 8);
    let mut expected_customers = history[0].customers.clone();
    expected_customers.extend(customers);
    let mut expected_orders = history[0].orders.clone();
    expected_orders.extend(orders);
    let expected_before = expected(&expected_customers, &expected_orders);
    let status = runtime.status();
    assert_eq!(status.accepted_upper, Epoch(2));
    assert_eq!(status.published_upper, Epoch(2));
    let pin = runtime.pin_cut(Epoch(2)).unwrap();
    assert_eq!(observed(&pin.read().await.unwrap()), expected_before);

    let (mut overload, _, _) = unrelated_populated_groups(fence(owner_generation), &schemas, 17);
    overload.identity.sequence = Sequence(2);
    assert_eq!(overload.changes.len(), 34);
    assert!(matches!(
        runtime.accept(overload).await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::ResourceLimit)
    ));
    assert_eq!(runtime.status().accepted_upper, Epoch(2));
    assert_eq!(runtime.status().published_upper, Epoch(2));
    assert_eq!(observed(&pin.read().await.unwrap()), expected_before);

    let mut next = history[1].input.clone();
    next.identity.sequence = Sequence(2);
    next.fence = fence(owner_generation);
    let AcceptResult::Accepted(token) = runtime.accept(next).await.unwrap() else {
        panic!("bounded overload prevented later valid W1-G acceptance")
    };
    runtime.wait_for_publication(token).await.unwrap();
    let mut expected_customers = history[1].customers.clone();
    let mut expected_orders = history[1].orders.clone();
    let (_, background_customers, background_orders) =
        unrelated_populated_groups(fence(owner_generation), &schemas, 8);
    expected_customers.extend(background_customers);
    expected_orders.extend(background_orders);
    assert_eq!(
        observed(&runtime.pin_cut(Epoch(3)).unwrap().read().await.unwrap()),
        expected(&expected_customers, &expected_orders)
    );
    assert_eq!(observed(&pin.read().await.unwrap()), expected_before);
    let profile = profile_fields(linux_memory_profile());
    std::fs::write(root.join("accepted-token"), format!("{token:?}")).unwrap();
    std::fs::write(root.join("overload-profile"), &profile).unwrap();
    eprintln!(
        "P2.5 bounded overload: limit_changes={} attempted_changes=34 rejected=ResourceLimit accepted_upper_after_reject=2 later_valid_cut=3 exact_cut=true profile={profile}",
        durable_limits.admission.max_changes_per_transaction
    );
    drop(runtime);
}

#[cfg(target_os = "linux")]
async fn p25_recover_child(
    root: PathBuf,
    owner_generation: u64,
    epoch_index: usize,
    has_background: bool,
    retry_token: bool,
    profile_phases: bool,
) {
    let mut phase_profiles =
        profile_phases.then(|| vec![("entry".to_owned(), linux_memory_profile())]);
    let (durable_limits, limits) = runtime_limits();
    let (plan, schemas) = plans();
    let mut runtime = DurableJoinCount::open(
        local_store(&root),
        object_store::path::Path::from("metadata/root"),
        scope(),
        fence(owner_generation),
        durable_limits,
        limits,
        schemas.clone(),
        &plan,
    )
    .await
    .unwrap();
    if let Some(profiles) = &mut phase_profiles {
        profiles.push(("opened".to_owned(), linux_memory_profile()));
    }
    let expected_upper =
        u64::try_from(epoch_index + 1 + if has_background { 1 } else { 0 }).unwrap();
    assert_eq!(runtime.status().accepted_upper, Epoch(expected_upper));
    assert_eq!(runtime.status().published_upper, Epoch(expected_upper));

    let history = fixture(fence(owner_generation), &schemas);
    if retry_token {
        let mut retry = history[epoch_index].input.clone();
        retry.identity.sequence =
            Sequence(u64::try_from(epoch_index + if has_background { 1 } else { 0 }).unwrap());
        let AcceptResult::Accepted(token) = runtime.accept(retry).await.unwrap() else {
            panic!("accepted W1-G retry was rejected in constrained recovery")
        };
        assert_eq!(
            format!("{token:?}"),
            std::fs::read_to_string(root.join("accepted-token")).unwrap()
        );
        if let Some(profiles) = &mut phase_profiles {
            profiles.push(("after-retry".to_owned(), linux_memory_profile()));
        }
    }

    let (_, background_customers, background_orders) = unrelated_populated_groups(
        fence(owner_generation),
        &schemas,
        if has_background { 8 } else { 0 },
    );
    let mut expected_cuts = vec![BTreeMap::new()];
    expected_cuts.push(expected(&history[0].customers, &history[0].orders));
    let mut customers = history[0].customers.clone();
    customers.extend(background_customers.clone());
    let mut orders = history[0].orders.clone();
    orders.extend(background_orders.clone());
    if has_background {
        expected_cuts.push(expected(&customers, &orders));
    }
    for cut in history.iter().skip(1).take(epoch_index) {
        let mut customers = cut.customers.clone();
        customers.extend(background_customers.clone());
        let mut orders = cut.orders.clone();
        orders.extend(background_orders.clone());
        expected_cuts.push(expected(&customers, &orders));
    }
    assert_eq!(
        expected_cuts.len(),
        usize::try_from(expected_upper + 1).unwrap()
    );
    if let Some(profiles) = &mut phase_profiles {
        profiles.push(("after-expected-cuts".to_owned(), linux_memory_profile()));
    }
    for (upper, expected_result) in expected_cuts.iter().enumerate() {
        assert_eq!(
            observed(
                &runtime
                    .pin_cut(Epoch(u64::try_from(upper).unwrap()))
                    .unwrap()
                    .read()
                    .await
                    .unwrap()
            ),
            *expected_result,
            "constrained recovery cut {upper}"
        );
        if let Some(profiles) = &mut phase_profiles {
            profiles.push((format!("cut-{upper}"), linux_memory_profile()));
        }
    }
    drop(runtime);
    let exit_profile = linux_memory_profile();
    if let Some(mut profiles) = phase_profiles {
        profiles.push(("exit".to_owned(), exit_profile));
        for (phase, sample) in &profiles {
            std::fs::write(
                root.join(format!("recovery-phase-{phase}")),
                profile_fields(*sample),
            )
            .unwrap();
        }
    }
    let profile = profile_fields(exit_profile);
    std::fs::write(root.join("recovery-profile"), &profile).unwrap();
    eprintln!(
        "P2.5 constrained recovery: owner_generation={owner_generation} accepted_upper={expected_upper} retry_token={retry_token} exact_cuts={} profile={profile}",
        expected_cuts.len()
    );
}

#[cfg(target_os = "linux")]
fn run_p25_recovery_child(
    root: &FsPath,
    owner_generation: u64,
    epoch_index: usize,
    address_space_limit_bytes: u64,
    has_background: bool,
    retry_token: bool,
    profile_phases: bool,
) -> String {
    let child = run_p25_child(
        root,
        if !has_background {
            "p25-cancel-recover"
        } else if !profile_phases {
            "p25-recover"
        } else if retry_token {
            "p25-recover-diagnostic"
        } else {
            "p25-recover-open-control"
        },
        owner_generation,
        epoch_index,
        Some(address_space_limit_bytes),
    );
    assert!(
        child.status.success(),
        "constrained recovery child failed: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let profile = std::fs::read_to_string(root.join("recovery-profile")).unwrap();
    let vm_peak_kib = parse_profile_field(&profile, "vm_peak_kib");
    let headroom_bytes = address_space_limit_bytes.saturating_sub(vm_peak_kib * 1024);
    eprintln!(
        "P2.5 recovery envelope: RLIMIT_AS_bytes={address_space_limit_bytes} remaining_headroom_bytes={headroom_bytes} profile={profile}"
    );
    profile
}

#[cfg(target_os = "linux")]
fn report_p25_recovery_comparison(recovery_root: &FsPath, control_root: &FsPath) {
    let phases = [
        "entry",
        "opened",
        "after-expected-cuts",
        "cut-0",
        "cut-1",
        "cut-2",
        "cut-3",
        "exit",
    ];
    let mut comparable = true;
    for phase in phases {
        let recovery =
            std::fs::read_to_string(recovery_root.join(format!("recovery-phase-{phase}"))).unwrap();
        let control =
            std::fs::read_to_string(control_root.join(format!("recovery-phase-{phase}"))).unwrap();
        let same_threads =
            parse_profile_field(&recovery, "threads") == parse_profile_field(&control, "threads");
        comparable &= same_threads;
        eprintln!(
            "P2.5 matched recovery phase={phase} same_threads={same_threads} recovery={recovery} open_only={control}"
        );
    }
    let retry = std::fs::read_to_string(recovery_root.join("recovery-phase-after-retry")).unwrap();
    eprintln!("P2.5 matched recovery phase=after-retry recovery={retry}");
    eprintln!(
        "P2.5 matched recovery comparison: {}",
        if comparable {
            "comparable"
        } else {
            "INCONCLUSIVE: thread counts differed"
        }
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn p25_bounded_overload_and_allocator_failure_recover_exact_w1g_cuts() {
    const ADDRESS_SPACE_PROFILE_MARGIN_BYTES: u64 = 128 * 1024 * 1024;
    const MIN_ADDRESS_SPACE_LIMIT_BYTES: u64 = 512 * 1024 * 1024;
    const ALLOCATOR_PROFILE_LIMIT_BYTES: u64 =
        MIN_ADDRESS_SPACE_LIMIT_BYTES + 2 * ADDRESS_SPACE_PROFILE_MARGIN_BYTES;

    let (durable_limits, limits) = runtime_limits();
    let profile_root = new_dir("p25-profile");
    let profile_background = p25_seed_root(&profile_root, 8).await;
    let profile_child = run_p25_child(&profile_root, "p25-profile-write", 2, 1, None);
    assert!(
        profile_child.status.success(),
        "unconstrained profile child failed: {}",
        String::from_utf8_lossy(&profile_child.stderr)
    );
    let profile = std::fs::read_to_string(profile_root.join("profile-published")).unwrap();
    let profiled_vm_peak_kib = parse_profile_field(&profile, "vm_peak_kib");
    let recovery_profile_root = new_dir("p25-recovery-profile");
    let recovery_background = p25_seed_root(&recovery_profile_root, 8).await;
    assert_eq!(profile_background, recovery_background);
    let accepted = run_p25_child(
        &recovery_profile_root,
        "p25-partial-sst-profile",
        2,
        1,
        None,
    );
    assert!(
        accepted.status.success(),
        "unconstrained accepted-input profile child failed: {}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    let recovery_profile = run_p25_child(&recovery_profile_root, "p25-recover", 3, 1, None);
    assert!(
        recovery_profile.status.success(),
        "unconstrained recovery profile child failed: {}",
        String::from_utf8_lossy(&recovery_profile.stderr)
    );
    let recovery = std::fs::read_to_string(recovery_profile_root.join("recovery-profile")).unwrap();
    let first_recovery_vm_peak_kib = parse_profile_field(&recovery, "vm_peak_kib");
    let accepted_later = run_p25_child(
        &recovery_profile_root,
        "p25-partial-sst-profile",
        4,
        2,
        None,
    );
    assert!(
        accepted_later.status.success(),
        "unconstrained later-input profile child failed: {}",
        String::from_utf8_lossy(&accepted_later.stderr)
    );
    let later_recovery = run_p25_child(&recovery_profile_root, "p25-recover", 5, 2, None);
    assert!(
        later_recovery.status.success(),
        "unconstrained later recovery profile child failed: {}",
        String::from_utf8_lossy(&later_recovery.stderr)
    );
    let later = std::fs::read_to_string(recovery_profile_root.join("recovery-profile")).unwrap();
    let later_recovery_vm_peak_kib = parse_profile_field(&later, "vm_peak_kib");
    // Allocator-abort recovery has a higher peak than graceful partial-SST recovery.
    let allocator_profile_limit_bytes = (profiled_vm_peak_kib
        .max(first_recovery_vm_peak_kib)
        .max(later_recovery_vm_peak_kib)
        * 1024
        + ADDRESS_SPACE_PROFILE_MARGIN_BYTES)
        .max(ALLOCATOR_PROFILE_LIMIT_BYTES);
    let allocator_profile_root = new_dir("p25-allocator-recovery-profile");
    let allocator_background = p25_seed_root(&allocator_profile_root, 8).await;
    assert_eq!(profile_background, allocator_background);
    let mut allocator_recovery_vm_peak_kib = 0;
    for (owner_generation, epoch_index, recovered_owner) in [(2, 1, 3), (4, 2, 5)] {
        p25_allocator_fault(
            &allocator_profile_root,
            owner_generation,
            epoch_index,
            allocator_profile_limit_bytes,
        );
        let recovered = run_p25_child(
            &allocator_profile_root,
            "p25-recover",
            recovered_owner,
            epoch_index,
            Some(allocator_profile_limit_bytes),
        );
        assert!(
            recovered.status.success(),
            "unconstrained allocator recovery profile child failed: {}",
            String::from_utf8_lossy(&recovered.stderr)
        );
        let fault_recovery =
            std::fs::read_to_string(allocator_profile_root.join("recovery-profile")).unwrap();
        let vm_peak_kib = parse_profile_field(&fault_recovery, "vm_peak_kib");
        let headroom_bytes = allocator_profile_limit_bytes.saturating_sub(vm_peak_kib * 1024);
        allocator_recovery_vm_peak_kib = allocator_recovery_vm_peak_kib.max(vm_peak_kib);
        eprintln!(
            "P2.5 allocator recovery profile (address-space diagnostic): owner_generation={recovered_owner} epoch_index={epoch_index} remaining_bytes={headroom_bytes} profile={fault_recovery}"
        );
    }
    std::fs::remove_dir_all(&allocator_profile_root).unwrap();
    let recovery_vm_peak_kib = first_recovery_vm_peak_kib
        .max(later_recovery_vm_peak_kib)
        .max(allocator_recovery_vm_peak_kib);
    let address_space_limit_bytes = (profiled_vm_peak_kib.max(recovery_vm_peak_kib) * 1024
        + ADDRESS_SPACE_PROFILE_MARGIN_BYTES)
        .max(MIN_ADDRESS_SPACE_LIMIT_BYTES);
    let allocator_address_space_limit_bytes = allocator_profile_limit_bytes;
    let cgroup_memory_limit = linux_cgroup_visible_ancestor_min();
    eprintln!(
        "P2.5 frozen envelope: integration_revision={}; profile_vm_peak_kib={profiled_vm_peak_kib}; first_recovery_profile_vm_peak_kib={first_recovery_vm_peak_kib}; later_recovery_profile_vm_peak_kib={later_recovery_vm_peak_kib}; allocator_recovery_profile_vm_peak_kib={allocator_recovery_vm_peak_kib}; profile={profile}; first_recovery_profile={recovery}; later_recovery_profile={later}; RLIMIT_AS_bytes={address_space_limit_bytes}; allocator_recovery_RLIMIT_AS_bytes={allocator_address_space_limit_bytes}; address_space_profile_margin_bytes={ADDRESS_SPACE_PROFILE_MARGIN_BYTES}; cgroup_visible_ancestor_min={}; input_changes={} input_bytes={} retained_input_segments={} max_segment_bytes={} max_manifest_bytes={} engine_state_rows={} engine_output_rows={} engine_bytes={} engine_work={} max_snapshot_bytes={} SlateDB_max_unflushed_bytes={}; max_attempts={} max_publication_groups={} max_group_members={}",
        std::env::var("GITHUB_SHA").unwrap_or_else(|_| "local".to_owned()),
        cgroup_memory_limit.trim(),
        32,
        durable_limits.admission.max_transaction_bytes,
        durable_limits.max_input_segments,
        durable_limits.max_segment_bytes,
        durable_limits.max_manifest_bytes,
        limits.engine.state_rows,
        limits.engine.output_rows,
        limits.engine.bytes,
        limits.engine.work,
        limits.max_snapshot_bytes,
        limits.max_snapshot_bytes * 2,
        durable_limits.max_attempts,
        durable_limits.max_publication_groups,
        durable_limits.max_group_members,
    );
    assert!(address_space_limit_bytes > profiled_vm_peak_kib * 1024);
    std::fs::remove_dir_all(recovery_profile_root).unwrap();

    let overload_root = new_dir("p25-overload");
    let overload_background = p25_seed_root(&overload_root, 8).await;
    assert_eq!(profile_background, overload_background);
    let overload_child = run_p25_child(
        &overload_root,
        "p25-overload",
        2,
        0,
        Some(address_space_limit_bytes),
    );
    assert!(
        overload_child.status.success(),
        "bounded overload child failed: {}",
        String::from_utf8_lossy(&overload_child.stderr)
    );
    let overload_profile = std::fs::read_to_string(overload_root.join("overload-profile")).unwrap();
    let overload_vm_peak_kib = parse_profile_field(&overload_profile, "vm_peak_kib");
    let overload_headroom_bytes =
        address_space_limit_bytes.saturating_sub(overload_vm_peak_kib * 1024);
    eprintln!(
        "P2.5 constrained overload (address-space diagnostic): RLIMIT_AS_bytes={address_space_limit_bytes} remaining_bytes={overload_headroom_bytes} profile={overload_profile}"
    );

    run_p25_recovery_child(
        &overload_root,
        3,
        1,
        address_space_limit_bytes,
        true,
        true,
        true,
    );

    let control_root = new_dir("p25-overload-open-control");
    let control_background = p25_seed_root(&control_root, 8).await;
    assert_eq!(profile_background, control_background);
    let control_overload = run_p25_child(&control_root, "p25-overload", 2, 0, None);
    assert!(
        control_overload.status.success(),
        "open-only control setup failed: {}",
        String::from_utf8_lossy(&control_overload.stderr)
    );
    run_p25_recovery_child(
        &control_root,
        3,
        1,
        address_space_limit_bytes,
        true,
        false,
        true,
    );
    report_p25_recovery_comparison(&overload_root, &control_root);
    std::fs::remove_dir_all(&control_root).unwrap();
    std::fs::remove_dir_all(&overload_root).unwrap();

    let root = new_dir("p25-allocator-failure");
    let background = p25_seed_root(&root, 8).await;
    assert_eq!(profile_background, background);

    for (owner_generation, epoch_index, recovered_owner) in [(2, 1, 3), (4, 2, 5)] {
        p25_allocator_fault(
            &root,
            owner_generation,
            epoch_index,
            allocator_address_space_limit_bytes,
        );
        run_p25_recovery_child(
            &root,
            recovered_owner,
            epoch_index,
            allocator_address_space_limit_bytes,
            true,
            true,
            false,
        );
    }
    std::fs::remove_dir_all(profile_root).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn p25_slate_compaction_overlaps_exact_retained_reads_under_frozen_cap() {
    p25_slate_compaction_case("p25-compaction-pressure", "p25-compaction-pressure").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "one-shot #483 wide-input diagnostic; run only after freezing its exact revision and limits"]
async fn p25_slate_wide_decoded_input_compaction_overlaps_retained_reads_under_frozen_cap() {
    p25_slate_compaction_case(
        "p25-compaction-pressure-wide-input",
        "p25-wide-input-compaction-pressure",
    )
    .await;
}

#[cfg(target_os = "linux")]
async fn p25_slate_compaction_case(mode: &str, directory_name: &str) {
    const FROZEN_ADDRESS_SPACE_LIMIT_BYTES: u64 = 510_689_280;

    let root = new_dir(directory_name);
    let child = run_p25_child(&root, mode, 2, 0, Some(FROZEN_ADDRESS_SPACE_LIMIT_BYTES));
    assert!(
        child.status.success(),
        "constrained compaction-pressure child failed: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    eprintln!(
        "P2.5 constrained compaction-pressure child output:\n{}",
        String::from_utf8_lossy(&child.stderr).trim()
    );
    for phase in ["in-flight", "complete"] {
        let profile =
            std::fs::read_to_string(root.join(format!("profile-compaction-{phase}"))).unwrap();
        let vm_peak_bytes = parse_profile_field(&profile, "vm_peak_kib")
            .checked_mul(1024)
            .unwrap();
        let headroom_bytes = FROZEN_ADDRESS_SPACE_LIMIT_BYTES.saturating_sub(vm_peak_bytes);
        eprintln!(
            "P2.5 compaction {phase} address-space diagnostic: remaining_bytes={headroom_bytes} profile={profile} limit_bytes={FROZEN_ADDRESS_SPACE_LIMIT_BYTES}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn p25_hot_key_fanout_holds_pins_during_publication() {
    const ADDRESS_SPACE_PROFILE_MARGIN_BYTES: u64 = 128 * 1024 * 1024;
    const FROZEN_PROFILE_VM_PEAK_KIB: u64 = 367_648;

    let profile_root = new_dir("p25-hot-key-profile");
    let profiled = run_p25_child(&profile_root, "p25-hot-key-fanout", 2, 0, None);
    assert!(
        profiled.status.success(),
        "hot-key profile child failed: {}",
        String::from_utf8_lossy(&profiled.stderr)
    );
    eprintln!(
        "P2.5 hot-key isolated process profile:\n{}",
        String::from_utf8_lossy(&profiled.stderr).trim()
    );
    let profiled_seed = std::fs::read_to_string(profile_root.join("profile-fanout-16")).unwrap();
    let profiled_seed_vm_peak_kib = parse_profile_field(&profiled_seed, "vm_peak_kib");
    let address_space_limit_bytes =
        FROZEN_PROFILE_VM_PEAK_KIB * 1024 + ADDRESS_SPACE_PROFILE_MARGIN_BYTES;
    std::fs::remove_dir_all(profile_root).unwrap();

    let root = new_dir("p25-hot-key-constrained");
    let constrained = run_p25_child(
        &root,
        "p25-hot-key-fanout",
        2,
        0,
        Some(address_space_limit_bytes),
    );
    assert!(
        constrained.status.success(),
        "constrained hot-key child failed: {}",
        String::from_utf8_lossy(&constrained.stderr)
    );
    eprintln!(
        "P2.5 constrained hot-key phase output:\n{}",
        String::from_utf8_lossy(&constrained.stderr).trim()
    );
    let constrained_seed_profile = std::fs::read_to_string(root.join("profile-fanout-16")).unwrap();
    let constrained_seed_vm_peak_kib =
        parse_profile_field(&constrained_seed_profile, "vm_peak_kib");
    let constrained_profile = std::fs::read_to_string(root.join("profile-final")).unwrap();
    let constrained_vm_peak_kib = parse_profile_field(&constrained_profile, "vm_peak_kib");
    let constrained_vm_peak_bytes = constrained_vm_peak_kib.checked_mul(1024).unwrap();
    let no_work_profile = std::fs::read_to_string(root.join("profile-before-fanout")).unwrap();
    let seed_profile_delta_kib = constrained_seed_vm_peak_kib.abs_diff(profiled_seed_vm_peak_kib);
    let after_no_work_profile = std::fs::read_to_string(root.join("profile-no-work")).unwrap();
    let negative_profile = std::fs::read_to_string(root.join("profile-negative-control")).unwrap();
    let negative_control_bytes = std::fs::read_to_string(root.join("negative-control-bytes"))
        .unwrap()
        .parse::<u64>()
        .unwrap();
    eprintln!(
        "P2.5 hot-key constrained phase profiles (address-space diagnostics): RLIMIT_AS_bytes={address_space_limit_bytes} seed={constrained_seed_profile} before_fanout={no_work_profile} after_no_work={after_no_work_profile} final_fanout={constrained_profile} negative_control={negative_profile} negative_control_bytes={negative_control_bytes}",
    );
    const MIN_NEGATIVE_CONTROL_BYTES: u64 = 8 * 1024 * 1024;
    const MAX_NEGATIVE_CONTROL_BYTES: u64 = 256 * 1024 * 1024;
    assert!(
        (MIN_NEGATIVE_CONTROL_BYTES..=MAX_NEGATIVE_CONTROL_BYTES).contains(&negative_control_bytes)
    );
    let negative_vm_peak_kib = parse_profile_field(&negative_profile, "vm_peak_kib");
    let negative_vm_peak_bytes = negative_vm_peak_kib.checked_mul(1024).unwrap();
    let actual_negative_vm_peak_delta_bytes = negative_vm_peak_bytes
        .checked_sub(constrained_vm_peak_bytes)
        .unwrap();
    assert!(
        (MIN_NEGATIVE_CONTROL_BYTES..=MAX_NEGATIVE_CONTROL_BYTES)
            .contains(&actual_negative_vm_peak_delta_bytes)
    );
    assert!(
        negative_vm_peak_kib >= constrained_vm_peak_kib + 8 * 1024,
        "negative mapping did not increase VmPeak by 8 MiB: final={constrained_profile} negative={negative_profile}"
    );
    eprintln!(
        "P2.5 constrained hot-key: RLIMIT_AS_bytes={address_space_limit_bytes} unconstrained_seed_vm_peak_kib={profiled_seed_vm_peak_kib} constrained_seed_vm_peak_kib={constrained_seed_vm_peak_kib} cross_process_seed_delta_kib={seed_profile_delta_kib} negative_control_bytes={negative_control_bytes} profile={constrained_profile}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn p25_canceling_ambiguous_slate_write_keeps_accepted_work_recoverable() {
    const ADDRESS_SPACE_PROFILE_MARGIN_BYTES: u64 = 128 * 1024 * 1024;
    const MIN_ADDRESS_SPACE_LIMIT_BYTES: u64 = 512 * 1024 * 1024;

    let profile_root = new_dir("p25-cancel-profile");
    let _ = p25_seed_root(&profile_root, 8).await;
    let accepted = run_p25_child(&profile_root, "p25-partial-sst-profile", 2, 1, None);
    assert!(
        accepted.status.success(),
        "cancellation accepted-input profile child failed: {}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    let profile = std::fs::read_to_string(profile_root.join("accepted-profile")).unwrap();
    let profile_vm_peak_kib = parse_profile_field(&profile, "vm_peak_kib");
    let recovery_profile = run_p25_child(&profile_root, "p25-recover", 3, 1, None);
    assert!(
        recovery_profile.status.success(),
        "unconstrained cancellation recovery profile child failed: {}",
        String::from_utf8_lossy(&recovery_profile.stderr)
    );
    let recovery = std::fs::read_to_string(profile_root.join("recovery-profile")).unwrap();
    let recovery_vm_peak_kib = parse_profile_field(&recovery, "vm_peak_kib");
    let address_space_limit_bytes = (profile_vm_peak_kib.max(recovery_vm_peak_kib) * 1024
        + ADDRESS_SPACE_PROFILE_MARGIN_BYTES)
        .max(MIN_ADDRESS_SPACE_LIMIT_BYTES);
    std::fs::remove_dir_all(profile_root).unwrap();

    let root = new_dir("p25-cancel-slate-write");
    let child = run_p25_child(
        &root,
        "p25-cancel-write",
        1,
        1,
        Some(address_space_limit_bytes),
    );
    assert!(
        child.status.success(),
        "constrained cancellation child failed: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let cancel_profile = std::fs::read_to_string(root.join("cancel-profile")).unwrap();
    let cancel_vm_peak_kib = parse_profile_field(&cancel_profile, "vm_peak_kib");
    let cancel_headroom_bytes = address_space_limit_bytes.saturating_sub(cancel_vm_peak_kib * 1024);
    eprintln!(
        "P2.5 cancellation envelope (address-space diagnostic): RLIMIT_AS_bytes={address_space_limit_bytes} remaining_bytes={cancel_headroom_bytes} profile={cancel_profile}"
    );
    run_p25_recovery_child(&root, 2, 1, address_space_limit_bytes, false, true, false);
    std::fs::remove_dir_all(root).unwrap();
}

#[derive(Debug)]
struct DropRootResponseStore {
    inner: Arc<InMemory>,
    root: String,
    armed: AtomicBool,
    skip_root_puts: AtomicUsize,
    fail_reconcile_read: bool,
    fail_next_root_read: AtomicBool,
    metrics: Arc<StoreMetrics>,
}

#[derive(Debug, Default)]
struct StoreMetrics {
    root: RequestMeter,
    input: RequestMeter,
    slate: RequestMeter,
}

#[derive(Debug, Default)]
struct RequestMeter {
    gets: AtomicUsize,
    get_object_bytes: AtomicUsize,
    get_body_bytes: AtomicUsize,
    puts: AtomicUsize,
    put_bytes: AtomicUsize,
    lists: AtomicUsize,
    multipart_puts: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MeterSnapshot {
    gets: usize,
    get_object_bytes: usize,
    get_body_bytes: usize,
    puts: usize,
    put_bytes: usize,
    lists: usize,
    multipart_puts: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StoreSnapshot {
    root: MeterSnapshot,
    input: MeterSnapshot,
    slate: MeterSnapshot,
}

impl RequestMeter {
    fn snapshot(&self) -> MeterSnapshot {
        MeterSnapshot {
            gets: self.gets.load(Ordering::Relaxed),
            get_object_bytes: self.get_object_bytes.load(Ordering::Relaxed),
            get_body_bytes: self.get_body_bytes.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            put_bytes: self.put_bytes.load(Ordering::Relaxed),
            lists: self.lists.load(Ordering::Relaxed),
            multipart_puts: self.multipart_puts.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.get_object_bytes.store(0, Ordering::Relaxed);
        self.get_body_bytes.store(0, Ordering::Relaxed);
        self.puts.store(0, Ordering::Relaxed);
        self.put_bytes.store(0, Ordering::Relaxed);
        self.lists.store(0, Ordering::Relaxed);
        self.multipart_puts.store(0, Ordering::Relaxed);
    }

    fn note_get(&self) {
        self.gets.fetch_add(1, Ordering::Relaxed);
    }

    fn note_get_object_bytes(&self, bytes: usize) {
        self.get_object_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn note_get_body_bytes(&self, bytes: usize) {
        self.get_body_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn note_put(&self, bytes: usize) {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn note_list(&self) {
        self.lists.fetch_add(1, Ordering::Relaxed);
    }

    fn note_multipart_put(&self) {
        self.multipart_puts.fetch_add(1, Ordering::Relaxed);
    }
}

impl StoreMetrics {
    fn meter(&self, path: &str) -> Option<&RequestMeter> {
        if path == "metadata/root" || path.starts_with("metadata/root/manifests/") {
            Some(&self.root)
        } else if path.starts_with("metadata/root/attempts/") {
            Some(&self.input)
        } else if path.starts_with("g2/db/") {
            Some(&self.slate)
        } else {
            None
        }
    }

    fn snapshot(&self) -> StoreSnapshot {
        StoreSnapshot {
            root: self.root.snapshot(),
            input: self.input.snapshot(),
            slate: self.slate.snapshot(),
        }
    }

    fn reset(&self) {
        self.root.reset();
        self.input.reset();
        self.slate.reset();
    }
}

impl MeterSnapshot {
    fn delta(self, before: Self) -> Self {
        Self {
            gets: self.gets - before.gets,
            get_object_bytes: self.get_object_bytes - before.get_object_bytes,
            get_body_bytes: self.get_body_bytes - before.get_body_bytes,
            puts: self.puts - before.puts,
            put_bytes: self.put_bytes - before.put_bytes,
            lists: self.lists - before.lists,
            multipart_puts: self.multipart_puts - before.multipart_puts,
        }
    }
}

impl StoreSnapshot {
    fn delta(self, before: Self) -> Self {
        Self {
            root: self.root.delta(before.root),
            input: self.input.delta(before.input),
            slate: self.slate.delta(before.slate),
        }
    }
}

#[derive(Debug)]
struct LocalConditionalStore {
    inner: Arc<LocalFileSystem>,
    update_lock: tokio::sync::Mutex<()>,
    block_input_put: Arc<AtomicBool>,
    input_put_started: Arc<tokio::sync::Notify>,
    block_root_put: Arc<AtomicBool>,
    block_root_before_put: Arc<AtomicBool>,
    release_root_put: Arc<tokio::sync::Notify>,
    block_slate_write: Arc<AtomicBool>,
    allocate_until_failure_on_slate_write: Arc<AtomicBool>,
    skip_root_puts: Arc<AtomicUsize>,
    block_compaction_output: Arc<AtomicBool>,
    compaction_output_started: Arc<tokio::sync::Notify>,
    release_compaction_output: Arc<tokio::sync::Notify>,
    compaction_output_writes: Arc<AtomicUsize>,
    ready_path: Option<PathBuf>,
}

#[derive(Debug)]
struct GatedMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    location: object_store::path::Path,
    block_compaction_output: Arc<AtomicBool>,
    compaction_output_started: Arc<tokio::sync::Notify>,
    release_compaction_output: Arc<tokio::sync::Notify>,
    compaction_output_writes: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MultipartUpload for GatedMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        gate_compaction_output(
            &self.location,
            &self.block_compaction_output,
            &self.compaction_output_started,
            &self.release_compaction_output,
        )
        .await;
        let result = self.inner.complete().await?;
        if is_compacted_sst(&self.location) {
            self.compaction_output_writes.fetch_add(1, Ordering::AcqRel);
        }
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

fn is_compacted_sst(location: &object_store::path::Path) -> bool {
    let location = location.as_ref();
    location.starts_with("g2/db/") && location.contains("/compacted/") && location.ends_with(".sst")
}

async fn gate_compaction_output(
    location: &object_store::path::Path,
    block_compaction_output: &AtomicBool,
    compaction_output_started: &tokio::sync::Notify,
    release_compaction_output: &tokio::sync::Notify,
) {
    if !is_compacted_sst(location) {
        return;
    }
    if block_compaction_output.swap(false, Ordering::AcqRel) {
        eprintln!(
            "P2.5 SlateDB compacted SST write is in flight: path={}",
            location.as_ref()
        );
        compaction_output_started.notify_one();
        release_compaction_output.notified().await;
    }
}

impl fmt::Display for LocalConditionalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("test-local-conditional-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LocalConditionalStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: PutPayload,
        mut options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if location.as_ref().starts_with("metadata/root/attempts/")
            && self.block_input_put.swap(false, Ordering::AcqRel)
        {
            self.input_put_started.notify_one();
            std::future::pending::<()>().await;
        }
        gate_compaction_output(
            location,
            &self.block_compaction_output,
            &self.compaction_output_started,
            &self.release_compaction_output,
        )
        .await;
        let _guard = self.update_lock.lock().await;
        let physical = local_path(location);
        if let PutMode::Update(expected) = &options.mode {
            let actual = match self.inner.get_opts(&physical, GetOptions::default()).await {
                Ok(result) => UpdateVersion {
                    e_tag: result.meta.e_tag,
                    version: result.meta.version,
                },
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(precondition(&physical));
                }
                Err(error) => return Err(error),
            };
            if actual != *expected {
                return Err(precondition(&physical));
            }
            options.mode = PutMode::Overwrite;
        }
        if location.as_ref() == "metadata/root"
            && self.block_root_before_put.swap(false, Ordering::AcqRel)
        {
            if let Some(path) = &self.ready_path {
                write_ready_marker(path, &format!("before:{}", location.as_ref()));
            }
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
        }
        let result = self.inner.put_opts(&physical, payload, options).await?;
        if is_compacted_sst(location) {
            self.compaction_output_writes.fetch_add(1, Ordering::AcqRel);
        }
        let is_slate_write = location.as_ref().starts_with("g2/db/");
        if is_slate_write
            && self
                .allocate_until_failure_on_slate_write
                .swap(false, Ordering::AcqRel)
        {
            if let Some(path) = &self.ready_path {
                write_ready_marker(path, &format!("allocator-pressure:{}", location.as_ref()));
            }
            let mut pressure = Vec::new();
            loop {
                pressure.push(Vec::<u8>::with_capacity(8 * 1024 * 1024));
            }
        }
        let skip_root_put = location.as_ref() == "metadata/root"
            && self
                .skip_root_puts
                .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok();
        if location.as_ref() == "metadata/root"
            && !skip_root_put
            && self.block_root_put.swap(false, Ordering::AcqRel)
        {
            if let Some(path) = &self.ready_path {
                write_ready_marker(path, location.as_ref());
            }
            self.release_root_put.notified().await;
        }
        if is_slate_write && self.block_slate_write.swap(false, Ordering::AcqRel) {
            if let Some(path) = &self.ready_path {
                write_ready_marker(path, location.as_ref());
            }
            std::future::pending::<()>().await;
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, options).await?;
        if is_compacted_sst(location) {
            Ok(Box::new(GatedMultipartUpload {
                inner,
                location: location.clone(),
                block_compaction_output: self.block_compaction_output.clone(),
                compaction_output_started: self.compaction_output_started.clone(),
                release_compaction_output: self.release_compaction_output.clone(),
                compaction_output_writes: self.compaction_output_writes.clone(),
            }))
        } else {
            Ok(inner)
        }
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(&local_path(location), options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn local_path(path: &object_store::path::Path) -> object_store::path::Path {
    if path.as_ref() == "metadata/root" {
        object_store::path::Path::from("metadata/root-object")
    } else {
        path.clone()
    }
}

fn precondition(location: &object_store::path::Path) -> object_store::Error {
    object_store::Error::Precondition {
        path: location.to_string(),
        source: Box::new(std::io::Error::other("stale local test-store version")),
    }
}

impl fmt::Display for DropRootResponseStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("drop-root-response-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for DropRootResponseStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some(meter) = self.metrics.meter(location.as_ref()) {
            meter.note_put(payload.content_length());
        }
        let result = self.inner.put_opts(location, payload, options).await?;
        let skip_root_put = location.as_ref() == self.root
            && self.armed.load(Ordering::Acquire)
            && self
                .skip_root_puts
                .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok();
        if location.as_ref() == self.root
            && !skip_root_put
            && self.armed.swap(false, Ordering::AcqRel)
        {
            if self.fail_reconcile_read {
                self.fail_next_root_read.store(true, Ordering::Release);
            }
            return Err(object_store::Error::Generic {
                store: "drop-root-response",
                source: Box::new(std::io::Error::other("injected accepted PUT response loss")),
            });
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if let Some(meter) = self.metrics.meter(location.as_ref()) {
            meter.note_multipart_put();
        }
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let meter = self.metrics.meter(location.as_ref());
        if let Some(meter) = meter {
            meter.note_get();
        }
        if location.as_ref() == self.root && self.fail_next_root_read.swap(false, Ordering::AcqRel)
        {
            return Err(object_store::Error::Generic {
                store: "drop-root-reconcile",
                source: Box::new(std::io::Error::other("injected reconciliation read loss")),
            });
        }
        let mut result = self.inner.get_opts(location, options).await?;
        if let Some(meter) = meter {
            meter.note_get_object_bytes(usize::try_from(result.meta.size).unwrap());
        }
        let metrics = Arc::clone(&self.metrics);
        let path = location.to_string();
        result.payload = match result.payload {
            GetResultPayload::Stream(stream) => GetResultPayload::Stream(
                stream
                    .inspect(move |chunk| {
                        if let Ok(bytes) = chunk
                            && let Some(meter) = metrics.meter(&path)
                        {
                            meter.note_get_body_bytes(bytes.len());
                        }
                    })
                    .boxed(),
            ),
            // shortcut: Counts consumed stream chunks, not provider transfer; instrument file reads if needed.
            payload => payload,
        };
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Some(meter) = prefix.and_then(|path| self.metrics.meter(path.as_ref())) {
            meter.note_list();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        if let Some(meter) = prefix.and_then(|path| self.metrics.meter(path.as_ref())) {
            meter.note_list();
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
