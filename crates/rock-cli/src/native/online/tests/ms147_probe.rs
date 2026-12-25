use super::*;
use futures_util::TryStreamExt;
use object_store::{ObjectStore, path::Path};
use rock_core::{Epoch, Row as EngineRow, Value};
use rock_engine::Limits;
use slatedb::CompactorBuilder;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

const PROBE_PATH: &str = "ms147-gate1/probe";
const SOURCE_ROWS: usize = 1_024;
const SALES_ROWS: usize = 32;
const PAIRED_ROWS: usize = 32;

#[test]
fn ms147_gate1_batch_and_version_counts() -> Outcome<()> {
    let seed = SOURCE_ROWS + SALES_ROWS + PAIRED_ROWS + 3;
    let b_control = SOURCE_ROWS + 1;
    let inline_cancel_calls = SOURCE_ROWS + 32 * 2 + 64 + PAIRED_ROWS + 1;
    let inline_cancel_wal = SOURCE_ROWS + 32 + 64 + PAIRED_ROWS + 1;
    let capture_without_owner = SOURCE_ROWS + SOURCE_ROWS + SALES_ROWS + PAIRED_ROWS + 2;
    let capture_with_owner = capture_without_owner + 1;
    assert_eq!(seed, 1_091);
    assert_eq!(b_control, 1_025);
    assert_eq!(inline_cancel_calls, 1_185);
    assert_eq!(inline_cancel_wal, 1_153);
    assert_eq!(capture_without_owner, 2_114);
    assert_eq!(capture_with_owner, 2_115);
    assert!(capture_with_owner * 2 < 8_192);
    let max_ordinary_versions = 32 + 64 + PAIRED_ROWS + 1;
    let seed_versions = seed - 1;
    let control_cycle = b_control * 2 + 4 * max_ordinary_versions;
    let inline_cycle = b_control + 4 * max_ordinary_versions + inline_cancel_wal;
    let after_two = seed_versions + inline_cycle * 2;
    let after_three = seed_versions + inline_cycle * 3;
    assert!(after_two <= 8_192);
    assert!(after_three > 8_192);
    let mut versions = crate::native::recovery_tail::ProfileVersionLedger::from_verified(8_192)?;
    versions.reserve(seed_versions)?;
    versions.reserve(129)?;
    versions.reserve(1)?;
    versions.reserve(3 * 129 + inline_cancel_wal)?;
    assert!(versions.reserve(8_192).is_err());
    let mut two_cycles = crate::native::recovery_tail::ProfileVersionLedger::from_verified(8_192)?;
    two_cycles.reserve(seed_versions)?;
    two_cycles.reserve(inline_cycle)?;
    two_cycles.reserve(inline_cycle)?;
    assert_eq!(two_cycles.remaining(), 8_192 - after_two);
    assert!(two_cycles.reserve(inline_cycle).is_err());
    assert!(crate::native::recovery_tail::ProfileVersionLedger::from_verified(8_193).is_err());
    eprintln!(
        "version_debt_seed={seed_versions} control_cycle={control_cycle} \
         inline_cycle={inline_cycle} \
         after_two={after_two} after_three={after_three}"
    );

    let ascii = "R".repeat(32);
    let escaped = "\u{1}".repeat(32);
    let encoded_bytes = |region: &str| {
        (0..992)
            .map(|id| Row::C(id, region.into()))
            .chain((0..32).map(|id| Row::O(10_000 + id, id, 2)))
            .try_fold(0usize, |total, row| {
                let value = serde_json::to_vec(&row).unwrap();
                total
                    .checked_add(row.key().len() + value.len())
                    .ok_or("probe source bytes")
            })
            .unwrap()
    };
    let ascii_bytes = encoded_bytes(&ascii);
    let escaped_bytes = encoded_bytes(&escaped);
    const SOURCE_BYTES_MAX: usize = 64 << 10;
    let source_bytes_admitted = |bytes: &[u8]| bytes.len() <= SOURCE_BYTES_MAX;
    eprintln!("ascii_source_bytes={ascii_bytes} escaped_source_bytes={escaped_bytes}");
    assert!(ascii_bytes < SOURCE_BYTES_MAX);
    assert!(escaped_bytes > SOURCE_BYTES_MAX);
    assert!(source_bytes_admitted(&vec![0; SOURCE_BYTES_MAX]));
    assert!(!source_bytes_admitted(&vec![0; SOURCE_BYTES_MAX + 1]));

    const TURN: usize = 32;
    const APPLY_WORK: usize = 2_048 * (33 * 32 + 3 * 12 * 64 + 512);
    const VERIFY_WORK: usize = 128 * (33 * 32 + 3 * 12 * 64 + 512) + 1_024 * 32;
    const TAIL: usize = 4;
    assert!((SOURCE_ROWS.div_ceil(TURN) + TAIL) * APPLY_WORK + 2 * VERIFY_WORK <= 4_000_000_000);
    Ok(())
}

fn apply_profile_rows(view: &mut crate::native::view::View, rows: &[Row]) -> Outcome<()> {
    for chunk in rows.chunks(32) {
        let changes = chunk
            .iter()
            .cloned()
            .map(|new| Change {
                old: None,
                new: Some(new),
                note: None,
            })
            .collect::<Vec<_>>();
        view.apply(&changes)?;
    }
    Ok(())
}

#[test]
fn ms147_gate2_indexed_lifecycle_and_output_boundaries() -> Outcome<()> {
    use crate::native::view::Plan;
    use rock_sql::ApplicationQuery;

    for parent in [None, Some(Plan::Scan), Some(Plan::Indexed)] {
        assert_eq!(
            crate::native::state::lifecycle::ms147_target_plan(parent),
            Plan::Indexed
        );
    }
    let lifecycle_work =
        crate::native::state::lifecycle::ms147_progress_work(1_024, 4_000_000_000)?;
    assert!(
        crate::native::state::lifecycle::ms147_progress_work(1_024, lifecycle_work - 1).is_err()
    );

    let rows = source_fixture(0, 0);
    let (activated_plan, activated_rows, activated_output) =
        crate::native::State::ms147_lifecycle_progress_probe(rows.clone())?;
    assert_eq!(activated_plan, Plan::Indexed);
    assert_eq!(activated_rows, 1_024);
    assert_eq!(activated_output, 32);
    let expected: BTreeMap<_, _> = rows.iter().map(|row| (row.key(), row.clone())).collect();
    let mut view = crate::native::view::View::new_profile(Plan::Indexed, 1_024);
    apply_profile_rows(&mut view, &rows)?;
    view.verify(&expected)?;
    let mut over = rows;
    over.push(Row::C(10_000, "extra".into()));
    let mut overfull = crate::native::view::View::new_profile(Plan::Indexed, 1_024);
    assert!(apply_profile_rows(&mut overfull, &over).is_err());

    let exact_not_in: Vec<Row> = (0..32)
        .map(|id| Row::C(id, format!("R{id:031}")))
        .chain((0..992).map(|id| Row::O(20_000 + id, 0, 2)))
        .collect();
    let expected: BTreeMap<_, _> = exact_not_in
        .iter()
        .map(|row| (row.key(), row.clone()))
        .collect();
    let mut not_in = crate::native::view::View::profile_application(
        Plan::Indexed,
        ApplicationQuery::NotIn,
        1_024,
    );
    apply_profile_rows(&mut not_in, &exact_not_in)?;
    not_in.verify(&expected)?;

    let over_output: Vec<Row> = (0..33).map(|id| Row::C(id, format!("R{id:031}"))).collect();
    let mut over_output_view = crate::native::view::View::profile_application(
        Plan::Indexed,
        ApplicationQuery::NotIn,
        1_024,
    );
    assert!(apply_profile_rows(&mut over_output_view, &over_output).is_err());
    Ok(())
}

fn source_fixture(escaped_replacements: usize, short_replacements: usize) -> Vec<Row> {
    let mut regions = vec!['R'; 992 * 32];
    for slot in regions.iter_mut().take(escaped_replacements) {
        *slot = '\u{1}';
    }
    for slot in regions
        .iter_mut()
        .skip(escaped_replacements)
        .take(short_replacements)
    {
        *slot = '\n';
    }
    (0..992)
        .map(|id| {
            Row::C(
                id,
                regions[id as usize * 32..id as usize * 32 + 32]
                    .iter()
                    .collect(),
            )
        })
        .chain((0..32).map(|id| Row::O(10_000 + id, id, 2)))
        .collect()
}

fn source_bytes(rows: &[Row]) -> Outcome<usize> {
    rows.iter().try_fold(0usize, |total, row| {
        let encoded = serde_json::to_vec(row)?;
        total
            .checked_add(row.key().len())
            .and_then(|n| n.checked_add(encoded.len()))
            .ok_or("MS-147 source bytes".into())
    })
}

#[test]
fn ms147_gate1_native_plan_work() -> Outcome<()> {
    let (plan, schemas) = crate::w1g_profile()?;
    let limits = Limits {
        input_rows: 1_024,
        state_rows: 1_184,
        output_rows: 64,
        bytes: 8 << 20,
        work: 1_500_000_000,
    };
    let mut sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("sales plan: {e:?}"))?;
    let mut filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("filtered plan: {e:?}"))?;
    let region = |id: i64| format!("R{id:031}");
    let customers: Vec<_> = (0..992)
        .map(|id| {
            (
                EngineRow::new(
                    &schemas[0].image,
                    vec![Value::BigInt(id), Value::Text(region(id % 32))],
                )
                .unwrap(),
                1,
            )
        })
        .collect();
    let orders: Vec<_> = (0..32)
        .map(|id| {
            let value = crate::native::state::amount(if id == 3 { -2 } else { 2 })?;
            Ok((
                EngineRow::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(10_000 + id),
                        Value::BigInt(id),
                        Value::Decimal(value),
                    ],
                )
                .unwrap(),
                1,
            ))
        })
        .collect::<Outcome<Vec<_>>>()?;
    let filtered_orders = orders
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 3)
        .map(|(_, row)| row.clone())
        .collect::<Vec<_>>();
    let expected = |groups: &[Option<(i64, i64)>]| -> Outcome<Vec<(EngineRow, i64)>> {
        let mut rows = Vec::new();
        for (id, value) in groups.iter().enumerate() {
            if let Some((count, cents)) = value {
                rows.push((
                    EngineRow::new(
                        plan.schema(),
                        vec![
                            Value::Text(region(id as i64)),
                            Value::BigInt(*count),
                            Value::Numeric(
                                rock_core::scaled_numeric::ScaledNumeric::new((*cents).into(), 2)
                                    .unwrap(),
                            ),
                        ],
                    )
                    .unwrap(),
                    1,
                ));
            }
        }
        rows.sort();
        Ok(rows)
    };
    let expected_moved = |groups: &[Option<(i64, i64)>]| -> Outcome<Vec<(EngineRow, i64)>> {
        let mut rows = Vec::new();
        for (id, value) in groups.iter().enumerate() {
            if let Some((count, cents)) = value {
                rows.push((
                    EngineRow::new(
                        plan.schema(),
                        vec![
                            Value::Text(format!("M{id:031}")),
                            Value::BigInt(*count),
                            Value::Numeric(
                                rock_core::scaled_numeric::ScaledNumeric::new((*cents).into(), 2)
                                    .unwrap(),
                            ),
                        ],
                    )
                    .unwrap(),
                    1,
                ));
            }
        }
        rows.sort();
        Ok(rows)
    };
    let expected_sales_seed = expected(
        &(0..32)
            .map(|id| Some((1, if id == 3 { -2 } else { 2 })))
            .collect::<Vec<_>>(),
    )?;
    let expected_filtered_seed = expected(
        &(0..32)
            .map(|id| (id != 3).then_some((1, 2)))
            .collect::<Vec<_>>(),
    )?;
    sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("sales seed: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(0), &customers, &filtered_orders, limits.work)
        .map_err(|e| format!("filtered seed: {e:?}"))?;
    let total = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("native probe work overflow")?;
    eprintln!(
        "native_sales_work={} native_filtered_work={} native_total_work={total} \
         native_output_rows={}",
        sales.last_work(),
        filtered.last_work(),
        sales.output().len()
    );
    assert!(total > 100_000_000);
    assert!(total < 3_000_000_000);
    assert_eq!(sales.output().len(), 32);
    assert_eq!(filtered.output().len(), 31);
    let sales_state = sales.accounted_state().unwrap();
    let filtered_state = filtered.accounted_state().unwrap();
    eprintln!(
        "native_sales_state_rows={} bytes={} filtered_state_rows={} bytes={}",
        sales_state.0, sales_state.1, filtered_state.0, filtered_state.1
    );
    assert!(sales_state.0 <= 1_184 && sales_state.1 < 8 << 20);
    assert!(filtered_state.0 <= 1_184 && filtered_state.1 < 8 << 20);
    assert_eq!(
        crate::native::state::lifecycle::ms147_state_reservation(7_392)?,
        (7_392, 237 * (1 << 17))
    );
    assert!(crate::native::state::lifecycle::ms147_state_reservation(7_393).is_err());
    assert_eq!(
        sales
            .current_results()
            .map_err(|e| format!("sales results: {e:?}"))?,
        expected_sales_seed
    );
    assert_eq!(
        filtered
            .current_results()
            .map_err(|e| format!("filtered results: {e:?}"))?,
        expected_filtered_seed
    );

    let mut cold = JoinCountEngine::new(&plan, limits).map_err(|e| format!("cold plan: {e:?}"))?;
    let mut cold_work = 0usize;
    let mut epoch = 0u64;
    for (row, weight) in &customers {
        cold.apply_bounded_work(
            Epoch(epoch),
            &vec![(row.clone(), *weight)],
            &Vec::new(),
            limits.work,
        )
        .map_err(|e| format!("cold customer row {epoch}: {e:?}"))?;
        cold_work = cold_work
            .checked_add(cold.last_work())
            .ok_or("cold work overflow")?;
        epoch += 1;
    }
    for (row, weight) in &orders {
        cold.apply_bounded_work(
            Epoch(epoch),
            &Vec::new(),
            &vec![(row.clone(), *weight)],
            limits.work,
        )
        .map_err(|e| format!("cold order row {epoch}: {e:?}"))?;
        cold_work = cold_work
            .checked_add(cold.last_work())
            .ok_or("cold work overflow")?;
        epoch += 1;
    }
    eprintln!("native_single_kernel_cold_work={cold_work}");
    assert_eq!(
        cold.current_results()
            .map_err(|e| format!("cold results: {e:?}"))?,
        expected_sales_seed
    );
    assert!(cold_work < sales.last_work());

    let updated_orders: Vec<_> = (0..32)
        .map(|id| {
            let value = crate::native::state::amount(4)?;
            Ok((
                EngineRow::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(10_000 + id),
                        Value::BigInt(id),
                        Value::Decimal(value),
                    ],
                )
                .unwrap(),
                1,
            ))
        })
        .collect::<Outcome<Vec<_>>>()?;
    let sales_order_updates = orders
        .iter()
        .zip(&updated_orders)
        .flat_map(|((old, _), (new, _))| [(old.clone(), -1), (new.clone(), 1)])
        .collect::<Vec<_>>();
    let filtered_order_updates = orders
        .iter()
        .zip(&updated_orders)
        .enumerate()
        .flat_map(|(index, ((old, _), (new, _)))| {
            let mut changes = Vec::new();
            if index != 3 {
                changes.push((old.clone(), -1));
            }
            changes.push((new.clone(), 1));
            changes
        })
        .collect::<Vec<_>>();
    sales
        .apply_bounded_work(Epoch(1), &Vec::new(), &sales_order_updates, limits.work)
        .map_err(|e| format!("sales update: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(1), &Vec::new(), &filtered_order_updates, limits.work)
        .map_err(|e| format!("filtered update: {e:?}"))?;
    let update_work = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("native update work overflow")?;
    eprintln!(
        "native_order_update_sales_work={} filtered_work={} total={update_work}",
        sales.last_work(),
        filtered.last_work()
    );
    assert!(update_work > 0);
    assert!(update_work < total);
    cold.apply_bounded_work(Epoch(epoch), &Vec::new(), &sales_order_updates, limits.work)
        .map_err(|e| format!("cold update: {e:?}"))?;
    let expected_sales_order_update = expected(&(0..32).map(|_| Some((1, 4))).collect::<Vec<_>>())?;
    let expected_filtered_order_update =
        expected(&(0..32).map(|_| Some((1, 4))).collect::<Vec<_>>())?;
    assert_eq!(
        sales
            .current_results()
            .map_err(|e| format!("sales update results: {e:?}"))?,
        expected_sales_order_update
    );
    assert_eq!(
        filtered
            .current_results()
            .map_err(|e| format!("filtered update results: {e:?}"))?,
        expected_filtered_order_update
    );
    assert_eq!(
        cold.current_results()
            .map_err(|e| format!("cold update results: {e:?}"))?,
        expected_sales_order_update
    );

    let mut moved_sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move sales plan: {e:?}"))?;
    let mut moved_filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move filtered plan: {e:?}"))?;
    moved_sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("move sales seed: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(0), &customers, &filtered_orders, limits.work)
        .map_err(|e| format!("move filtered seed: {e:?}"))?;
    let moved_customers = customers
        .iter()
        .take(32)
        .enumerate()
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[0].image,
                vec![
                    Value::BigInt(id as i64),
                    Value::Text(format!("M{:031}", id)),
                ],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    moved_sales
        .apply_bounded_work(Epoch(1), &moved_customers, &Vec::new(), limits.work)
        .map_err(|e| format!("sales region move: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(1), &moved_customers, &Vec::new(), limits.work)
        .map_err(|e| format!("filtered region move: {e:?}"))?;
    let region_move_work = moved_sales
        .last_work()
        .checked_add(moved_filtered.last_work())
        .ok_or("region move work overflow")?;
    eprintln!(
        "native_region_move_sales_work={} filtered_work={} total={region_move_work}",
        moved_sales.last_work(),
        moved_filtered.last_work()
    );
    let expected_sales_move = expected_moved(
        &(0..32)
            .map(|id| Some((1, if id == 3 { -2 } else { 2 })))
            .collect::<Vec<_>>(),
    )?;
    let expected_filtered_move = expected_moved(
        &(0..32)
            .map(|id| (id != 3).then_some((1, 2)))
            .collect::<Vec<_>>(),
    )?;
    assert_eq!(
        moved_sales
            .current_results()
            .map_err(|e| format!("sales move results: {e:?}"))?,
        expected_sales_move
    );
    assert_eq!(
        moved_filtered
            .current_results()
            .map_err(|e| format!("filtered move results: {e:?}"))?,
        expected_filtered_move
    );
    Ok(())
}

#[test]
fn ms147_gate1_native_all_positive_and_skew() -> Outcome<()> {
    let (plan, schemas) = crate::w1g_profile()?;
    let limits = Limits {
        input_rows: 1_024,
        state_rows: 1_184,
        output_rows: 64,
        bytes: 8 << 20,
        work: 1_500_000_000,
    };
    let customers: Vec<_> = (0..992)
        .map(|id| {
            (
                EngineRow::new(
                    &schemas[0].image,
                    vec![Value::BigInt(id), Value::Text(format!("R{:031}", id % 32))],
                )
                .unwrap(),
                1,
            )
        })
        .collect();
    let amount = crate::native::state::amount(2)?;
    let orders: Vec<_> = (0..32)
        .map(|id| {
            (
                EngineRow::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(10_000 + id),
                        Value::BigInt(id),
                        Value::Decimal(amount),
                    ],
                )
                .unwrap(),
                1,
            )
        })
        .collect();
    let mut sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("sales plan: {e:?}"))?;
    let mut filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("filtered plan: {e:?}"))?;
    sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("sales seed: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("filtered seed: {e:?}"))?;
    let all_positive_seed = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("all-positive seed work overflow")?;
    eprintln!(
        "native_all_positive_seed_sales_work={} filtered_work={} total={all_positive_seed}",
        sales.last_work(),
        filtered.last_work()
    );

    let skew = orders
        .iter()
        .enumerate()
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(10_000 + id as i64),
                    Value::BigInt(0),
                    Value::Decimal(amount),
                ],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    sales
        .apply_bounded_work(Epoch(1), &Vec::new(), &skew, limits.work)
        .map_err(|e| format!("sales skew: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(1), &Vec::new(), &skew, limits.work)
        .map_err(|e| format!("filtered skew: {e:?}"))?;
    let skew_work = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("skew work overflow")?;
    eprintln!(
        "native_32_to_1_skew_sales_work={} filtered_work={} total={skew_work}",
        sales.last_work(),
        filtered.last_work()
    );
    let expected = EngineRow::new(
        plan.schema(),
        vec![
            Value::Text(format!("R{:031}", 0)),
            Value::BigInt(32),
            Value::Numeric(rock_core::scaled_numeric::ScaledNumeric::new(64.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    assert_eq!(
        sales
            .current_results()
            .map_err(|e| format!("sales skew results: {e:?}"))?,
        vec![(expected.clone(), 1)]
    );
    assert_eq!(
        filtered
            .current_results()
            .map_err(|e| format!("filtered skew results: {e:?}"))?,
        vec![(expected, 1)]
    );
    assert!(sales.last_work() < limits.work);
    assert!(filtered.last_work() < limits.work);

    let mut moved_sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move sales plan: {e:?}"))?;
    let mut moved_filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move filtered plan: {e:?}"))?;
    moved_sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("move sales seed: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("move filtered seed: {e:?}"))?;
    let customer_moves = customers
        .iter()
        .take(32)
        .enumerate()
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[0].image,
                vec![Value::BigInt(id as i64), Value::Text(format!("M{id:031}"))],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    moved_sales
        .apply_bounded_work(Epoch(1), &customer_moves, &Vec::new(), limits.work)
        .map_err(|e| format!("move sales: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(1), &customer_moves, &Vec::new(), limits.work)
        .map_err(|e| format!("move filtered: {e:?}"))?;
    let moved_work = moved_sales
        .last_work()
        .checked_add(moved_filtered.last_work())
        .ok_or("all-positive move work overflow")?;
    eprintln!(
        "native_all_positive_region_move_sales_work={} filtered_work={} total={moved_work}",
        moved_sales.last_work(),
        moved_filtered.last_work()
    );
    let moved_expected = (0..32)
        .map(|id| {
            (
                EngineRow::new(
                    plan.schema(),
                    vec![
                        Value::Text(format!("M{id:031}")),
                        Value::BigInt(1),
                        Value::Numeric(
                            rock_core::scaled_numeric::ScaledNumeric::new(2.into(), 2).unwrap(),
                        ),
                    ],
                )
                .unwrap(),
                1,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        moved_sales
            .current_results()
            .map_err(|e| format!("move sales results: {e:?}"))?,
        moved_expected
    );
    assert_eq!(
        moved_filtered
            .current_results()
            .map_err(|e| format!("move filtered results: {e:?}"))?,
        moved_expected
    );

    let mut mixed_sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("mixed sales plan: {e:?}"))?;
    let mut mixed_filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("mixed filtered plan: {e:?}"))?;
    mixed_sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("mixed sales seed: {e:?}"))?;
    mixed_filtered
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("mixed filtered seed: {e:?}"))?;
    let mixed_customers = customers
        .iter()
        .take(16)
        .enumerate()
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[0].image,
                vec![Value::BigInt(id as i64), Value::Text(format!("M{id:031}"))],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    let mixed_orders = orders
        .iter()
        .enumerate()
        .skip(16)
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[1].image,
                vec![
                    Value::BigInt(10_000 + id as i64),
                    Value::BigInt(id as i64),
                    Value::Decimal(amount),
                ],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    mixed_sales
        .apply_bounded_work(Epoch(1), &mixed_customers, &mixed_orders, limits.work)
        .map_err(|e| format!("mixed sales update: {e:?}"))?;
    mixed_filtered
        .apply_bounded_work(Epoch(1), &mixed_customers, &mixed_orders, limits.work)
        .map_err(|e| format!("mixed filtered update: {e:?}"))?;
    let mixed_work = mixed_sales
        .last_work()
        .checked_add(mixed_filtered.last_work())
        .ok_or("mixed work overflow")?;
    eprintln!(
        "native_mixed_32_change_sales_work={} filtered_work={} total={mixed_work}",
        mixed_sales.last_work(),
        mixed_filtered.last_work()
    );
    let mut mixed_expected = Vec::new();
    for id in 0..32 {
        let region = if id < 16 {
            format!("M{id:031}")
        } else {
            format!("R{id:031}")
        };
        mixed_expected.push((
            EngineRow::new(
                plan.schema(),
                vec![
                    Value::Text(region),
                    Value::BigInt(1),
                    Value::Numeric(
                        rock_core::scaled_numeric::ScaledNumeric::new(2.into(), 2).unwrap(),
                    ),
                ],
            )
            .unwrap(),
            1,
        ));
    }
    mixed_expected.sort();
    assert_eq!(
        mixed_sales
            .current_results()
            .map_err(|e| format!("mixed sales results: {e:?}"))?,
        mixed_expected
    );
    assert_eq!(
        mixed_filtered
            .current_results()
            .map_err(|e| format!("mixed filtered results: {e:?}"))?,
        mixed_expected
    );
    assert!(mixed_sales.last_work() < limits.work);
    assert!(mixed_filtered.last_work() < limits.work);
    Ok(())
}

async fn flush_bytes(
    region: String,
    chunked: bool,
    pending_tail: bool,
    tail_head_bytes: usize,
) -> Outcome<(usize, usize)> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder(PROBE_PATH.to_owned(), store.clone())
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    if pending_tail {
        let mut seed = WriteBatch::new();
        seed.put(b"0head", vec![b's'; 16 << 10]);
        for id in 0..992 {
            let row = Row::C(id as i64, region.clone());
            seed.put(row.key(), serde_json::to_vec(&row)?);
        }
        for id in 0..32 {
            let row = Row::O(10_000 + id as i64, id as i64, 2);
            seed.put(row.key(), serde_json::to_vec(&row)?);
            seed.put(
                format!("S{:032}", id),
                b"{\"count\":1,\"sum\":\"2\"}".as_slice(),
            );
            let mut paired = [b'P'; 9];
            paired[1..].copy_from_slice(&(id as i64).to_be_bytes());
            seed.put(paired, [2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
        }
        let handle = db.write(seed).await?;
        db.flush().await?;
        handle.await_durable().await?;
        profile_build_checkpoint(&db).await?;
    }
    let mut batch = WriteBatch::new();
    batch.put(b"0head", vec![b'h'; 96 << 10]);
    if chunked {
        let mut snapshot = Vec::new();
        for id in 0..992 {
            snapshot.push(b'C');
            snapshot.extend_from_slice(&(id as i64).to_be_bytes());
            snapshot.push(region.len() as u8);
            snapshot.extend_from_slice(region.as_bytes());
        }
        for id in 0..32 {
            snapshot.push(b'O');
            snapshot.extend_from_slice(&(10_000 + id as i64).to_be_bytes());
            snapshot.extend_from_slice(&(id as i64).to_be_bytes());
            snapshot.extend_from_slice(&2i64.to_be_bytes());
        }
        for (index, chunk) in snapshot.chunks(1024).enumerate() {
            let mut key = vec![b'B'];
            key.extend_from_slice(&1u64.to_be_bytes());
            key.extend_from_slice(&(index as u32).to_be_bytes());
            batch.put(key, chunk);
        }
    } else {
        for id in 0..992 {
            let row = Row::C(id as i64, region.clone());
            let key = crate::native::state::lifecycle::snapshot_key(1, row.key());
            batch.put(key, serde_json::to_vec(&row)?);
        }
        for id in 0..32 {
            let row = Row::O(10_000 + id as i64, id as i64, 2);
            let key = crate::native::state::lifecycle::snapshot_key(1, row.key());
            batch.put(key, serde_json::to_vec(&row)?);
        }
    }
    let handle = db.write(batch).await?;
    db.flush().await?;
    handle.await_durable().await?;
    if pending_tail {
        profile_build_checkpoint(&db).await?;
    }
    if pending_tail {
        for tail in 0..4 {
            let mut data = WriteBatch::new();
            for id in 0..32 {
                let row = Row::C(id as i64, format!("{region}-{tail}"));
                data.put(row.key(), serde_json::to_vec(&row)?);
                data.put(
                    format!("S{region}-{id}"),
                    format!("{{\"count\":{},\"sum\":\"2\"}}", tail + 1),
                );
                let mut paired = [b'P'; 9];
                paired[1..].copy_from_slice(&(id as i64).to_be_bytes());
                data.put(paired, [tail as u8; 16]);
            }
            data.put(b"0head", vec![b'h'; tail_head_bytes]);
            let handle = db.write(data).await?;
            db.flush().await?;
            handle.await_durable().await?;
            checkpoint(&db).await?;
        }
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    let objects: Vec<_> = store
        .list(Some(&Path::from(PROBE_PATH)))
        .try_collect()
        .await?;
    let mut max_l0 = 0usize;
    let mut max_wal = 0usize;
    for item in objects {
        let location = item.location.as_ref();
        let size = usize::try_from(item.size).map_err(|_| "probe object size")?;
        if location.ends_with(".sst") || location.contains("manifest/") {
            eprintln!("{} size={} chunked={chunked}", item.location, item.size);
            if location.contains("wal/") {
                max_wal = max_wal.max(size);
            }
            if !location.contains("wal/") && location.ends_with(".sst") {
                max_l0 = max_l0.max(size);
            }
        }
    }
    db.close().await?;
    Ok((max_l0, max_wal))
}

async fn flush_exact_source(
    store: Arc<InMemory>,
    path: &str,
    rows: &[Row],
) -> Outcome<(usize, usize)> {
    const SOURCE_BYTES_MAX: usize = 64 << 10;
    if source_bytes(rows)? > SOURCE_BYTES_MAX {
        return Err("MS-147 source bytes".into());
    }
    let db = Db::builder(path.to_owned(), store.clone())
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let mut seed = WriteBatch::new();
    seed.put(b"0head", vec![b's'; 16 << 10]);
    for row in rows {
        seed.put(row.key(), serde_json::to_vec(row)?);
    }
    let handle = db.write(seed).await?;
    db.flush().await?;
    handle.await_durable().await?;
    profile_build_checkpoint(&db).await?;

    let mut snapshot = WriteBatch::new();
    snapshot.put(b"0head", vec![b'h'; 96 << 10]);
    for row in rows {
        snapshot.put(
            crate::native::state::lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(row)?,
        );
    }
    let handle = db.write(snapshot).await?;
    db.flush().await?;
    handle.await_durable().await?;
    profile_build_checkpoint(&db).await?;
    for tail in 0..4 {
        let mut batch = WriteBatch::new();
        for id in 0..32 {
            let row = Row::C(id, format!("T{tail}{id:030}"));
            batch.put(row.key(), serde_json::to_vec(&row)?);
        }
        batch.put(b"0head", vec![b'h'; 96 << 10]);
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        checkpoint(&db).await?;
    }
    let mut cancel = WriteBatch::new();
    cancel.put(b"0head", vec![b'c'; 96 << 10]);
    for row in rows {
        cancel.delete(crate::native::state::lifecycle::snapshot_key(1, row.key()));
    }
    let handle = db.write(cancel).await?;
    db.flush().await?;
    handle.await_durable().await?;
    checkpoint(&db).await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    db.close().await?;

    let objects: Vec<_> = store.list(Some(&Path::from(path))).try_collect().await?;
    let (mut max_l0, mut max_wal) = (0usize, 0usize);
    for item in objects {
        let size = usize::try_from(item.size).map_err(|_| "probe object size")?;
        if item.location.as_ref().contains("wal/") {
            max_wal = max_wal.max(size);
        } else if item.location.as_ref().ends_with(".sst") {
            max_l0 = max_l0.max(size);
        }
    }

    let reopened = Db::builder(path.to_owned(), store)
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let mut scan = reopened.scan(..).await?;
    let mut source_rows = 0usize;
    while let Some(entry) = scan.next().await? {
        if matches!(entry.key.as_ref().first(), Some(b'C' | b'O')) {
            source_rows += 1;
        }
        assert!(!entry.key.starts_with(b"B"));
    }
    assert_eq!(source_rows, SOURCE_ROWS);
    reopened.close().await?;
    Ok((max_l0, max_wal))
}

#[tokio::test]
async fn ms147_gate2_exact_source_and_physical_boundary() -> Outcome<()> {
    let exact = source_fixture(2_046, 2);
    let over = source_fixture(2_046, 3);
    assert_eq!(source_bytes(&exact)?, 64 << 10);
    assert_eq!(source_bytes(&over)?, (64 << 10) + 1);
    let store = Arc::new(InMemory::new());
    let error = flush_exact_source(store.clone(), "ms147-gate2/refuse", &over)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "MS-147 source bytes");
    assert!(
        store
            .list(Some(&Path::from("ms147-gate2/refuse")))
            .try_collect::<Vec<_>>()
            .await?
            .is_empty()
    );
    let (l0, wal) = flush_exact_source(store, "ms147-gate2/exact", &exact).await?;
    eprintln!("exact_source_l0={l0} exact_source_wal={wal}");
    assert!(l0 < 256 << 10);
    assert!(wal < 512 << 10);
    Ok(())
}

#[tokio::test]
async fn ms147_gate1_slate_sst_bytes() -> Outcome<()> {
    let (per_row_ascii, per_row_ascii_wal) = flush_bytes("R".repeat(32), false, false, 0).await?;
    let (per_row_escaped, per_row_escaped_wal) =
        flush_bytes("\u{1}".repeat(32), false, false, 0).await?;
    let (chunked_ascii, chunked_ascii_wal) = flush_bytes("R".repeat(32), true, false, 0).await?;
    let (chunked_escaped, chunked_escaped_wal) =
        flush_bytes("\u{1}".repeat(32), true, false, 0).await?;
    let (pending_ascii_32k, pending_ascii_32k_wal) =
        flush_bytes("R".repeat(32), false, true, 32 << 10).await?;
    let (pending_ascii_96k, pending_ascii_96k_wal) =
        flush_bytes("R".repeat(32), false, true, 96 << 10).await?;
    eprintln!(
        "per_row_ascii_drain_bytes={per_row_ascii} wal={per_row_ascii_wal} \
         per_row_escaped_drain_bytes={per_row_escaped} wal={per_row_escaped_wal} \
         chunked_ascii_drain_bytes={chunked_ascii} wal={chunked_ascii_wal} \
         chunked_escaped_drain_bytes={chunked_escaped} wal={chunked_escaped_wal} \
         pending_ascii_32k_max_l0_bytes={pending_ascii_32k} max_wal={pending_ascii_32k_wal} \
         pending_ascii_96k_max_l0_bytes={pending_ascii_96k} max_wal={pending_ascii_96k_wal}"
    );
    assert!(per_row_ascii < 256 << 10);
    assert!(per_row_escaped > 256 << 10);
    assert!(chunked_ascii < 256 << 10);
    assert_eq!(chunked_escaped, chunked_ascii);
    assert!(chunked_escaped < 256 << 10);
    assert!(pending_ascii_32k < 256 << 10);
    assert!(pending_ascii_32k_wal < 512 << 10);
    assert!(pending_ascii_96k < 256 << 10);
    assert!(pending_ascii_96k_wal < 512 << 10);
    Ok(())
}

#[tokio::test]
async fn ms147_gate2_open_compaction_bytes() -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    let path = "ms146-v1/ms147-open";
    let mut settings = crate::native::db::writer_settings(true, path);
    settings.compactor_options = None;
    let db = Db::builder(path.to_owned(), store.clone())
        .with_settings(settings)
        .build()
        .await?;

    let mut prior = WriteBatch::new();
    prior.put(b"0head", vec![b'p'; 16 << 10]);
    prior.put(b"Pprior", b"prior");
    let handle = db.write(prior).await?;
    db.flush().await?;
    handle.await_durable().await?;
    profile_build_checkpoint(&db).await?;

    let mut seed = WriteBatch::new();
    seed.put(b"0head", vec![b'h'; 16 << 10]);
    for id in 0..992 {
        let row = Row::C(id as i64, "R".repeat(32));
        seed.put(row.key(), serde_json::to_vec(&row)?);
    }
    for id in 0..32 {
        let row = Row::O(10_000 + id as i64, id as i64, 2);
        seed.put(row.key(), serde_json::to_vec(&row)?);
        seed.put(
            format!("S{:032}", id),
            b"{\"count\":1,\"sum\":\"2\"}".as_slice(),
        );
        let mut paired = [b'P'; 9];
        paired[1..].copy_from_slice(&(id as i64).to_be_bytes());
        seed.put(paired, [2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
    }
    let handle = db.write(seed).await?;
    db.flush().await?;
    handle.await_durable().await?;
    profile_build_checkpoint(&db).await?;

    let mut snapshot = WriteBatch::new();
    snapshot.put(b"0head", vec![b'h'; 96 << 10]);
    for id in 0..992 {
        let row = Row::C(id as i64, "R".repeat(32));
        snapshot.put(
            crate::native::state::lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
    }
    for id in 0..32 {
        let row = Row::O(10_000 + id as i64, id as i64, 2);
        snapshot.put(
            crate::native::state::lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
    }
    let handle = db.write(snapshot).await?;
    db.flush().await?;
    handle.await_durable().await?;
    profile_build_checkpoint(&db).await?;

    for tail in 0..4 {
        let mut batch = WriteBatch::new();
        for id in 0..32 {
            let row = Row::C(id as i64, format!("R{:031}", id + tail));
            batch.put(row.key(), serde_json::to_vec(&row)?);
        }
        batch.put(b"0head", vec![b'h'; 96 << 10]);
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        checkpoint(&db).await?;
    }
    assert_eq!(db.manifest().l0().len(), 4);
    db.close().await?;

    let before: HashSet<_> = store
        .list(Some(&Path::from(path)))
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .map(|item| item.location)
        .collect();
    let mut reopen_settings = crate::native::db::writer_settings(true, path);
    let options = reopen_settings
        .compactor_options
        .take()
        .ok_or("missing compactor options")?;
    let compactor = CompactorBuilder::new(path.to_owned(), store.clone())
        .with_options(options)
        .with_scheduler_supplier(Arc::new(crate::native::db::OnlineSupplier));
    let reopened = Db::builder(path.to_owned(), store.clone())
        .with_settings(reopen_settings)
        .with_compactor_builder(compactor)
        .build()
        .await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while reopened.manifest().compacted().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    reopened.close().await?;

    let after: Vec<_> = store
        .list(Some(&Path::from(path)))
        .try_collect::<Vec<_>>()
        .await?;
    let new_bytes = after
        .into_iter()
        .filter(|item| {
            !before.contains(&item.location)
                && (item.location.as_ref().ends_with(".sst")
                    || item.location.as_ref().contains("manifest/"))
        })
        .try_fold(0usize, |total, item| {
            total
                .checked_add(usize::try_from(item.size).map_err(|_| "open object size")?)
                .ok_or("open compaction bytes")
        })?;
    eprintln!("open_compaction_put_bytes={new_bytes}");
    assert!(new_bytes < 768 << 10);
    Ok(())
}
