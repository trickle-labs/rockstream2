use super::*;
use crate::native::{
    recovery_budget::{Budget, Cost, IdDemand, IdHighwater},
    recovery_drain,
    recovery_tail::Continuation,
    state::direct::{Applied, Check, Mutation},
};
use slatedb::config::CloseOptions;

const DIRECT: &str = "ms140-v2/direct-test";

async fn change(db: &Db, s: &mut State, engine: &mut Engine<'_>, sequence: u64) -> Outcome<()> {
    let mut rows = Vec::new();
    let inserting = sequence <= 4;
    let first = (sequence - 1) % 4 * 8;
    for id in first..first + 8 {
        rows.push(serde_json::json!({
            "op": if inserting { "insert" } else { "update" },
            "id":id, "table":"customers",
            "region":escaped_region(if inserting {1} else {2}, usize::try_from(id)?)
        }));
    }
    let changes: Vec<Mutation> = serde_json::from_value(Value::Array(rows))?;
    let bytes = serde_json::to_vec(&changes)?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
    let Check::Apply(prepared) = s.check_direct(
        1,
        sequence,
        digest.as_ref().try_into()?,
        bytes.len(),
        &changes,
    )?
    else {
        return Err("direct admission".into());
    };
    let Applied::Commit(batch, _) = s.apply_direct(engine, prepared)?;
    super::super::append(db, batch).await
}

// View configuration is process-wide. Isolate the target and SQL from sales tests.
#[tokio::test]
async fn direct_view_cold_drain_uses_one_ledger() -> Outcome<()> {
    const CHILD: &str = "MS140_TEST_DRAIN";
    let Some(suffix) = std::env::var_os(CHILD) else {
        let test = module_path!().split_once("::").unwrap().1;
        for suffix in [8, 9] {
            let status = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", &format!("{test}::direct_view_cold_drain_uses_one_ledger"), "--nocapture"])
            .env_clear()
            .env(CHILD, suffix.to_string())
            .env("ROCKSTREAM_NATIVE_MS120", "1")
            .env("ROCKSTREAM_NATIVE_RESULTS", "5")
            .env("ROCKSTREAM_NATIVE_SQL", "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;")
            .output()?;
            assert!(
                status.status.success()
                    && String::from_utf8_lossy(&status.stdout).contains("1 passed"),
                "child: {} {}",
                String::from_utf8_lossy(&status.stdout),
                String::from_utf8_lossy(&status.stderr)
            );
            println!("{}", String::from_utf8_lossy(&status.stdout));
        }
        return Ok(());
    };
    let suffix = suffix.to_str().unwrap().parse::<usize>()?;
    tokio::time::timeout(std::time::Duration::from_secs(20), run_drain(suffix)).await?
}

async fn run_drain(suffix: usize) -> Outcome<()> {
    subscription::test_key();
    subscription::test_view_target();
    let store = Arc::new(InMemory::new());
    let db = Db::builder(DIRECT, store.clone())
        .with_settings(crate::native::db::writer_settings(true, DIRECT))
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let make = || Engine {
        sales: JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let mut engine = make();
    let mut state = State::new_overlap("direct-ms140:test:1".into(), 5);
    state.init_application(rock_sql::ApplicationQuery::Left);
    state.init_delivery("test")?;
    state.init_direct("test")?;
    let mut batch = state.apply(
        &mut engine,
        &Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: vec![],
        },
    )?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(DIRECT, 1, Continuation::Normal, 1080),
    );
    super::super::append(&db, batch).await?;
    for seq in 1..=4 {
        checkpoint(&db).await?;
        change(&db, &mut state, &mut engine, seq).await?;
    }
    lifecycle_control(&db, &mut state, Control::Build(1, 0, SourceEnd(5))).await?;
    assert!(state.run_step(1, true)?);
    lifecycle_control(&db, &mut state, Control::Activate(1, SourceEnd(5))).await?;
    for i in 0..3 {
        assert!(
            delivery_control(&db, &mut state, &format!("grant {i} 1 1"))
                .await?
                .1
        );
        assert!(
            delivery_control(&db, &mut state, &format!("sub {i} 0 1 register"))
                .await?
                .1
        );
    }
    let (pin, changed) = delivery_control(&db, &mut state, "protect 1").await?;
    assert!(changed);
    assert_eq!(pin["rows"].as_array().unwrap().len(), 32);
    flush_fixture(&db).await?;
    for i in 0..3 {
        assert_eq!(
            unflushed_delivery_control(&db, &mut state, &format!("sub {i} 1 2 renew")).await?["status"],
            "renewed"
        );
    }
    lifecycle_control(&db, &mut state, Control::Build(2, 1, SourceEnd(5))).await?;
    for seq in 5..=7 {
        change(&db, &mut state, &mut engine, seq).await?;
    }
    assert_eq!(
        retained_delivery_sequences(&state)?,
        BTreeSet::from([5, 6, 7, 8])
    );
    // At eight files cancellation preserves the three slots, four view positions
    // and the old pin. At nine the fourth update expires the slots and the
    // activation has used its reserved terminal write.
    if suffix == 9 {
        change(&db, &mut state, &mut engine, 8).await?;
        assert!(state.run_step(1, true)?);
        lifecycle_control(&db, &mut state, Control::Activate(2, SourceEnd(9))).await?;
    } else {
        assert_eq!(suffix, 8);
        lifecycle_control(&db, &mut state, Control::Cancel(2)).await?;
    }
    let manifest = db.manifest();
    db.close_with_options(CloseOptions { flush_type: None })
        .await?;
    let mut cold = make();
    cold.counters.begin_work();
    cold.counters.charge_work(subscription::TURN_WORK)?;
    cold.counters
        .charge_work(lifecycle::activation_work(false)?)?;
    let init = cold.init_work()?;
    cold.counters.charge_work(init)?;
    let verified =
        recovery_tail::verify_with_work(store.clone(), DIRECT, &manifest, &mut cold.counters)
            .await?;
    assert_eq!(verified.files, suffix);
    let before = cold.counters.work_spent();
    let writer = Budget::new(DIRECT).activate_stage(
        Cost::default(),
        0,
        true,
        u64::MAX,
        verified.files,
        false,
        Continuation::Normal,
    )?;
    writer.attach_ids(
        IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
        IdDemand::terminal_drain(),
    )?;
    recovery_drain::drain(
        store,
        DIRECT,
        crate::native::db::settings(true),
        &manifest,
        &verified,
        896,
        writer,
        &mut cold,
        Some(5),
    )
    .await?;
    let spent = cold.counters.work_spent();
    println!(
        "direct LEFT drain WALs={suffix}, verified={before}, including flush and reread={spent}"
    );
    assert!(spent > before);
    let left = LIMITS
        .work
        .checked_sub(spent)
        .ok_or("shared drain work overflow")?;
    assert!(cold.counters.charge_work(left + 1).is_err());
    cold.counters.charge_work(left)?;
    assert_eq!(cold.counters.work_spent(), LIMITS.work);
    Ok(())
}
