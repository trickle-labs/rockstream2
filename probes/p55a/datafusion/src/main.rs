use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use tokio::time::timeout;

const SET_BAG: &str = include_str!("../../../../fixtures/p55a/set_bag.sql");
const SET_CYCLE: &str = include_str!("../../../../fixtures/p55a/set_cycle.sql");
const NESTED_SHADOW: &str = include_str!("../../../../fixtures/p55a/nested_shadow.sql");
const CYCLE_EMPTY: &str = include_str!("../../../../fixtures/p55a/cycle_empty.sql");
const CYCLE_PRESENT: &str = include_str!("../../../../fixtures/p55a/cycle_present.sql");
const CYCLE_DELETED: &str = include_str!("../../../../fixtures/p55a/cycle_deleted.sql");
const DEMAND_LIMIT: &str = include_str!("../../../../fixtures/p55a/demand_limit.sql");
const UNBOUNDED_ALL: &str = include_str!("../../../../fixtures/p55a/unbounded_all.sql");
const UNBOUNDED_UNION: &str = include_str!("../../../../fixtures/p55a/unbounded_union.sql");
const INVALID_REFERENCE: &str = include_str!("../../../../fixtures/p55a/invalid_reference.sql");

#[derive(Clone, Debug, PartialEq)]
enum Observation {
    Rows(Vec<String>, Vec<Vec<String>>),
    PlanError(String),
    ExecutionError(String),
    Timeout,
}

fn rows_and_types(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<Observation, DataFusionError> {
    let Some(first) = batches.first() else {
        return Ok(Observation::Rows(Vec::new(), Vec::new()));
    };
    let schema = first.schema();
    let types = schema
        .fields()
        .iter()
        .map(|field| format!("{:?}", field.data_type()))
        .collect::<Vec<_>>();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::new();
            for column in batch.columns() {
                let Some(array) = column.as_any().downcast_ref::<Int64Array>() else {
                    return Err(DataFusionError::Execution(format!(
                        "unexpected result type {:?}",
                        column.data_type()
                    )));
                };
                values.push(if array.is_null(row) {
                    "NULL".to_string()
                } else {
                    array.value(row).to_string()
                });
            }
            rows.push(values);
        }
    }
    Ok(Observation::Rows(types, rows))
}

async fn observe(context: &SessionContext, sql: &str) -> Observation {
    match timeout(Duration::from_secs(5), async {
        let frame = context.sql(sql).await.map_err(|error| (true, error))?;
        frame.collect().await.map_err(|error| (false, error))
    })
    .await
    {
        Err(_) => Observation::Timeout,
        Ok(Err((true, error))) => Observation::PlanError(error.to_string()),
        Ok(Err((false, error))) => Observation::ExecutionError(error.to_string()),
        Ok(Ok(batches)) => match rows_and_types(&batches) {
            Ok(observation) => observation,
            Err(error) => Observation::ExecutionError(error.to_string()),
        },
    }
}

fn print_observation(name: &str, observation: &Observation) {
    match observation {
        Observation::Rows(types, rows) => {
            println!("{name}\tROWS\t{}", types.join(","));
            for row in rows {
                println!("{name}\tROW\t{}", row.join(","));
            }
        }
        Observation::PlanError(error) => println!("{name}\tPLAN_ERROR\t{error}"),
        Observation::ExecutionError(error) => println!("{name}\tEXECUTION_ERROR\t{error}"),
        Observation::Timeout => println!("{name}\tTIMEOUT\tdeadline_ms=5000"),
    }
}

async fn bounded_query(
    context: &SessionContext,
    pool: &Arc<dyn MemoryPool>,
    name: &str,
    sql: &str,
) -> bool {
    let result = timeout(Duration::from_millis(500), async {
        let frame = context.sql(sql).await?;
        frame.collect().await
    })
    .await;
    let cancelled_or_failed = match result {
        Err(_) => {
            tokio::task::yield_now().await;
            println!("{name}\tCANCELLED\tdeadline_ms=500");
            true
        }
        Ok(Err(error @ DataFusionError::ResourcesExhausted(_))) => {
            println!("{name}\tBOUNDED_ERROR\t{error}");
            true
        }
        Ok(Err(error)) => {
            println!("{name}\tUNEXPECTED_ERROR\t{error}");
            false
        }
        Ok(Ok(batches)) => {
            match rows_and_types(&batches) {
                Ok(observation) => print_observation(name, &observation),
                Err(error) => println!("{name}\tOBSERVATION_ERROR\t{error}"),
            }
            false
        }
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let reserved = pool.reserved();
    println!("{name}\tPOOL_RESERVED_AFTER\t{reserved}");
    cancelled_or_failed && reserved == 0
}

fn matches_rows(observation: &Observation, types: &[&str], expected: &[&[&str]]) -> bool {
    match observation {
        Observation::Rows(actual_types, actual_rows) => {
            actual_types
                .iter()
                .map(String::as_str)
                .eq(types.iter().copied())
                && actual_rows
                    .iter()
                    .map(|row| row.iter().map(String::as_str).collect::<Vec<_>>())
                    .eq(expected.iter().map(|row| row.to_vec()))
        }
        _ => false,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Arc::new(
        RuntimeEnvBuilder::new()
            .with_memory_limit(32 * 1024 * 1024, 1.0)
            .build()?,
    );
    let pool = Arc::clone(&runtime.memory_pool);
    let context =
        SessionContext::new_with_config_rt(SessionConfig::new().with_target_partitions(1), runtime);

    let finite_cases = [
        ("set_bag", SET_BAG),
        ("set_cycle", SET_CYCLE),
        ("nested_shadow", NESTED_SHADOW),
        ("cycle_empty", CYCLE_EMPTY),
        ("cycle_present", CYCLE_PRESENT),
        ("cycle_deleted", CYCLE_DELETED),
        ("demand_limit", DEMAND_LIMIT),
    ];
    let mut first_run = Vec::new();
    for (name, sql) in finite_cases {
        let observation = observe(&context, sql).await;
        print_observation(name, &observation);
        first_run.push((name, observation));
    }
    for (name, sql) in finite_cases {
        let repeated = observe(&context, sql).await;
        let initial = &first_run
            .iter()
            .find(|(case_name, _)| *case_name == name)
            .expect("finite case was run once")
            .1;
        if &repeated != initial {
            return Err(format!(
                "non-deterministic replay for {name}: {initial:?} vs {repeated:?}"
            )
            .into());
        }
    }
    println!("finite_replay\tDETERMINISTIC\t{} cases", finite_cases.len());

    let bag_ok = matches_rows(
        &first_run[0].1,
        &["Int64", "Int64"],
        &[&["1", "2"], &["2", "4"], &["3", "2"], &["4", "6"]],
    );
    let set_ok = matches_rows(&first_run[1].1, &["Int64"], &[&["1"], &["2"], &["3"]]);
    let cycles_ok = matches_rows(&first_run[3].1, &["Int64"], &[&["1"]])
        && matches_rows(&first_run[4].1, &["Int64"], &[&["1"], &["2"], &["3"]])
        && matches_rows(&first_run[5].1, &["Int64"], &[&["1"]]);
    let demand_ok = matches_rows(&first_run[6].1, &["Int64"], &[&["32"]]);
    let nested_shadow_confirmed = matches_rows(
        &first_run[2].1,
        &["Int64", "Int64", "Int64"],
        &[&["1", "2", "99"], &["2", "2", "99"]],
    );
    let nested_shadow_gap = match &first_run[2].1 {
        Observation::Rows(_, _) if nested_shadow_confirmed => false,
        Observation::PlanError(error)
            if error.contains("WITH query name \"walk\" specified more than once") =>
        {
            true
        }
        other => {
            return Err(format!("unexpected nested-shadow outcome: {other:?}").into());
        }
    };
    println!(
        "semantic_check\tset_bag={}\tset_cycle={}\tcycle_cuts={}\tdemand={}\tnested_shadow={}",
        bag_ok, set_ok, cycles_ok, demand_ok, nested_shadow_confirmed
    );

    let invalid = observe(&context, INVALID_REFERENCE).await;
    print_observation("invalid_reference", &invalid);
    let invalid_rejected = matches!(invalid, Observation::PlanError(_));
    println!("invalid_shape_check\trejected={invalid_rejected}");

    let all_bounded = bounded_query(&context, &pool, "unbounded_all", UNBOUNDED_ALL).await;
    let union_bounded = bounded_query(&context, &pool, "unbounded_union", UNBOUNDED_UNION).await;
    println!(
        "bounded_check\tall={}\tunion={}",
        all_bounded, union_bounded
    );

    if !(bag_ok
        && set_ok
        && cycles_ok
        && demand_ok
        && invalid_rejected
        && all_bounded
        && union_bounded)
    {
        return Err("DataFusion probe failed a declared semantic or bounded-outcome check".into());
    }
    if nested_shadow_gap {
        println!("scope_gap\tmatched the expected same-name nested CTE planner diagnostic");
    }
    Ok(())
}
