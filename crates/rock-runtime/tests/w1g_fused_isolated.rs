use object_store::{ObjectStore, memory::InMemory, path::Path as ObjectPath};
use rock_algebra::Plan;
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_meta::{
    ClientGeneration, ClientId, DurableLimits, Fence, InputIdentity, InputTransaction, Limits,
    PkChange, PrimaryKey, PublicationGroupId, RelationSchema, ResultSnapshot, Scope, Sequence,
    ViewId,
};
use rock_runtime::{AcceptResult, DurableJoinCount, DurableViewPlan, RuntimeLimits};
use rock_sql::{Relation, bind_join};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[path = "w1g/continuations.rs"]
mod continuations;

const TRANSACTIONS: &str = include_str!("../../../fixtures/w1g/transactions.csv");
const QUERY: &str = include_str!("../../../fixtures/w1g/query.sql");

const CUSTOMER: RelationId = RelationId(1);
const ORDERS: RelationId = RelationId(2);
const CLIENT: ClientId = ClientId(7);
const GENERATION: ClientGeneration = ClientGeneration(1);
const FUSED_GROUP: PublicationGroupId = PublicationGroupId([10; 16]);
const FUSED_VIEW: ViewId = ViewId([11; 16]);
const SEPARATE_GROUP: PublicationGroupId = PublicationGroupId([20; 16]);
const COUNT_VIEW: ViewId = ViewId([21; 16]);
const SUM_VIEW: ViewId = ViewId([22; 16]);
const COUNT_SQL: &str = "SELECT c.region, COUNT(*) AS order_count
FROM customers c JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.region;";
const SUM_SQL: &str = "SELECT c.region, SUM(o.amount) AS revenue
FROM customers c JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.region;";
struct FixtureCut {
    input: InputTransaction,
    expected: BTreeMap<String, (i64, i64)>,
}

struct Operation {
    relation: RelationId,
    weight: i64,
    id: i64,
    row: Row,
}

fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    }
}

fn schemas() -> [RelationSchema; 2] {
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let amount = DecimalType::new(18, 2).unwrap();
    let orders = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(amount)),
    ])
    .unwrap();
    let customer_key = Schema::new(vec![field(1, "customer_id", LogicalType::BigInt)]).unwrap();
    let order_key = Schema::new(vec![field(1, "order_id", LogicalType::BigInt)]).unwrap();
    [
        RelationSchema {
            relation: CUSTOMER,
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
    ]
}

fn bind(sql: &str, schemas: &[RelationSchema; 2]) -> Plan {
    bind_join(
        sql,
        &[
            Relation {
                id: CUSTOMER,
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

fn fence() -> Fence {
    Fence {
        owner_generation: 1,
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

fn fixture(schemas: &[RelationSchema; 2]) -> Vec<FixtureCut> {
    replay(schemas, TRANSACTIONS)
}

fn replay(schemas: &[RelationSchema; 2], log: &str) -> Vec<FixtureCut> {
    let decimal = DecimalType::new(18, 2).unwrap();
    let mut operations: [Vec<Operation>; 4] = std::array::from_fn(|_| Vec::new());
    for line in log
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let fields: Vec<_> = line.split(',').collect();
        let [epoch, table, weight, id, value, cents] = fields[..] else {
            panic!("invalid W1-G fixture row")
        };
        let relation = match table {
            "customer" => CUSTOMER,
            "order" => ORDERS,
            _ => panic!("unexpected W1-G relation"),
        };
        let id = id.parse().unwrap();
        let row = if relation == CUSTOMER {
            Row::new(
                &schemas[0].image,
                vec![Value::BigInt(id), Value::Text(value.into())],
            )
            .unwrap()
        } else {
            Row::new(
                &schemas[1].image,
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

    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let mut cuts = Vec::new();
    for (epoch, batch) in operations.into_iter().enumerate() {
        let customers_before = customers.clone();
        let orders_before = orders.clone();
        for operation in batch {
            let table = if operation.relation == CUSTOMER {
                &mut customers
            } else {
                &mut orders
            };
            match operation.weight {
                1 => assert!(table.insert(operation.id, operation.row).is_none()),
                -1 => assert_eq!(table.remove(&operation.id), Some(operation.row)),
                _ => panic!("invalid W1-G input weight"),
            }
        }
        let mut changes = pk_changes(CUSTOMER, &schemas[0], &customers_before, &customers);
        changes.extend(pk_changes(ORDERS, &schemas[1], &orders_before, &orders));
        cuts.push(FixtureCut {
            input: InputTransaction {
                identity: InputIdentity {
                    client: CLIENT,
                    generation: GENERATION,
                    sequence: Sequence(epoch as u64),
                },
                fence: fence(),
                schemas: schemas.to_vec(),
                source_transaction: None,
                changes,
            },
            expected: expected(&customers, &orders),
        });
    }
    cuts
}

fn pk_changes(
    relation: RelationId,
    schema: &RelationSchema,
    before: &BTreeMap<i64, Row>,
    after: &BTreeMap<i64, Row>,
) -> Vec<PkChange> {
    before
        .keys()
        .chain(after.keys())
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter_map(|id| {
            let old = before.get(&id).cloned();
            let new = after.get(&id).cloned();
            (old != new).then(|| {
                PkChange::new(
                    PrimaryKey::new(
                        relation,
                        Row::new(&schema.key, vec![Value::BigInt(id)]).unwrap(),
                    ),
                    old,
                    new,
                )
            })
        })
        .collect()
}

fn expected(
    customers: &BTreeMap<i64, Row>,
    orders: &BTreeMap<i64, Row>,
) -> BTreeMap<String, (i64, i64)> {
    let customers = customers
        .iter()
        .map(|(&id, row)| {
            let [Value::BigInt(_), Value::Text(region)] = row.values() else {
                panic!("invalid customer row")
            };
            (id, region.clone())
        })
        .collect();
    let orders = orders
        .iter()
        .map(|(&id, row)| {
            let [
                Value::BigInt(_),
                Value::BigInt(customer),
                Value::Decimal(amount),
            ] = row.values()
            else {
                panic!("invalid order row")
            };
            (
                id,
                (*customer, i64::try_from(amount.coefficient()).unwrap()),
            )
        })
        .collect();
    w1g_oracle::evaluate(&customers, &orders)
}

fn observe_fused(snapshot: &ResultSnapshot) -> BTreeMap<String, (i64, i64)> {
    let observed: BTreeMap<_, _> = snapshot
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
                panic!("unexpected fused W1-G output")
            };
            assert_eq!(sum.scale(), 2);
            (
                region.clone(),
                (
                    *count,
                    sum.try_coefficient().unwrap().to_string().parse().unwrap(),
                ),
            )
        })
        .collect();
    assert_eq!(
        observed.len(),
        snapshot.rows.len(),
        "duplicate fused region row"
    );
    observed
}

fn observe_count(snapshot: &ResultSnapshot) -> BTreeMap<String, i64> {
    let observed: BTreeMap<_, _> = snapshot
        .rows
        .iter()
        .map(|(row, weight)| {
            assert_eq!(*weight, 1);
            let [Value::Text(region), Value::BigInt(count)] = row.values() else {
                panic!("unexpected count-only output")
            };
            (region.clone(), *count)
        })
        .collect();
    assert_eq!(
        observed.len(),
        snapshot.rows.len(),
        "duplicate count region row"
    );
    observed
}

fn observe_sum(snapshot: &ResultSnapshot) -> BTreeMap<String, i64> {
    let observed: BTreeMap<_, _> = snapshot
        .rows
        .iter()
        .map(|(row, weight)| {
            assert_eq!(*weight, 1);
            let [Value::Text(region), Value::Numeric(sum)] = row.values() else {
                panic!("unexpected sum-only output")
            };
            assert_eq!(sum.scale(), 2);
            (
                region.clone(),
                sum.try_coefficient().unwrap().to_string().parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        observed.len(),
        snapshot.rows.len(),
        "duplicate sum region row"
    );
    observed
}

fn durable_limits() -> (DurableLimits, RuntimeLimits) {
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
            engine: rock_engine::Limits {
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

#[tokio::test]
async fn w1g_fused_and_separate_count_sum_views_match_oracle_at_every_cut() {
    let schemas = schemas();
    let fused_plan = bind(QUERY, &schemas);
    let count_plan = bind(COUNT_SQL, &schemas);
    let sum_plan = bind(SUM_SQL, &schemas);
    let limits = rock_engine::Limits {
        input_rows: 128,
        state_rows: 1000,
        output_rows: 128,
        bytes: 16_000_000,
        work: 150_000_000,
    };
    let views = [
        // This pairs one fused W1 plan with two independent engines in one
        // publication group; it does not exercise production cross-view sharing.
        DurableViewPlan {
            group_id: FUSED_GROUP,
            view_id: FUSED_VIEW,
            plan: &fused_plan,
            engine_limits: limits,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: SEPARATE_GROUP,
            view_id: COUNT_VIEW,
            plan: &count_plan,
            engine_limits: limits,
            catalog_binding: None,
        },
        DurableViewPlan {
            group_id: SEPARATE_GROUP,
            view_id: SUM_VIEW,
            plan: &sum_plan,
            engine_limits: limits,
            catalog_binding: None,
        },
    ];
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (durable, runtime_limits) = durable_limits();
    let mut runtime = DurableJoinCount::open_views(
        store,
        ObjectPath::from("metadata/root"),
        scope(),
        fence(),
        durable,
        runtime_limits,
        schemas.clone(),
        &views,
    )
    .await
    .unwrap();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    assert!(
        runtime
            .reader_for_view(FUSED_GROUP, FUSED_VIEW)
            .unwrap()
            .is_single_view_group()
    );
    assert!(
        !runtime
            .reader_for_view(SEPARATE_GROUP, COUNT_VIEW)
            .unwrap()
            .is_single_view_group()
    );

    assert!(
        runtime
            .pin_view_cut(FUSED_GROUP, FUSED_VIEW, Epoch(0))
            .unwrap()
            .read()
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    for view_id in [COUNT_VIEW, SUM_VIEW] {
        assert!(
            runtime
                .pin_view_cut(SEPARATE_GROUP, view_id, Epoch(0))
                .unwrap()
                .read()
                .await
                .unwrap()
                .rows
                .is_empty()
        );
    }

    for (index, cut) in fixture(&schemas).iter().enumerate() {
        let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
            panic!("W1-G input was rejected")
        };
        let upper = Epoch(index as u64 + 1);
        let fused_work = runtime.last_apply_work_for_group(FUSED_GROUP).unwrap();
        let isolated_work = runtime.last_apply_work_for_group(SEPARATE_GROUP).unwrap();
        assert!(fused_work > 0, "fused engine work at cut {upper:?}");
        assert!(isolated_work > 0, "isolated engine work at cut {upper:?}");
        eprintln!(
            "W1-G engine-work diagnostic cut={} fused={} isolated_total={} (engine work only)",
            upper.0, fused_work, isolated_work
        );
        let fused = runtime
            .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token)
            .await
            .unwrap();
        assert_eq!(fused.publication().upper, upper);
        assert_eq!(observe_fused(&fused.read().await.unwrap()), cut.expected);

        let count = runtime
            .wait_for_view_publication(SEPARATE_GROUP, COUNT_VIEW, token)
            .await
            .unwrap();
        let sum = runtime
            .wait_for_view_publication(SEPARATE_GROUP, SUM_VIEW, token)
            .await
            .unwrap();
        assert_eq!(count.publication().upper, upper);
        assert_eq!(sum.publication().upper, upper);
        assert_eq!(count.publication().id, sum.publication().id);
        assert_eq!(
            observe_count(&count.read().await.unwrap()),
            cut.expected
                .iter()
                .map(|(region, (count, _))| (region.clone(), *count))
                .collect()
        );
        assert_eq!(
            observe_sum(&sum.read().await.unwrap()),
            cut.expected
                .iter()
                .map(|(region, (_, sum))| (region.clone(), *sum))
                .collect()
        );
        assert_eq!(
            runtime.status_for(SEPARATE_GROUP).unwrap().published_upper,
            upper
        );
    }
}

#[tokio::test]
async fn durable_join_rejects_union_roles_before_registration() {
    use object_store::ObjectStoreExt;
    let schemas = schemas();
    let plan = bind(
        "SELECT u.region, COUNT(*) FROM (SELECT customer_id, region FROM customers
         UNION ALL SELECT customer_id, region FROM customers) u
         JOIN orders o ON u.customer_id = o.customer_id GROUP BY u.region",
        &schemas,
    );
    let (durable, limits) = durable_limits();
    let mut engine = rock_engine::JoinCountEngine::new(&plan, limits.engine).unwrap();
    assert_eq!(engine.sources(), (CUSTOMER, ORDERS));
    let input = replay(&schemas, "0,customer,1,1,North,\n0,order,1,101,1,1000")
        .remove(0)
        .input;
    let customers = vec![(input.changes[0].after.clone().unwrap(), 1)];
    let orders = vec![(input.changes[1].after.clone().unwrap(), 1)];
    let delta = engine
        .apply_sources(Epoch(0), &[(CUSTOMER, &customers), (ORDERS, &orders)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, 1);
    assert_eq!(
        delta[0].0.values(),
        &[Value::Text("North".into()), Value::BigInt(2)]
    );

    let store = Arc::new(InMemory::new());
    let root = ObjectPath::from("metadata/root");
    let opened = DurableJoinCount::open(
        store.clone(),
        root.clone(),
        scope(),
        fence(),
        durable,
        limits,
        schemas,
        &plan,
    )
    .await;
    assert!(matches!(
        opened,
        Err(rock_runtime::RuntimeError::IncompatiblePlan)
    ));
    assert!(matches!(
        store.head(&root).await,
        Err(object_store::Error::NotFound { .. })
    ));
}
