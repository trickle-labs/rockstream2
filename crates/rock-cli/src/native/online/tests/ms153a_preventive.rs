//! MS-153A preventive-maintenance feasibility slice for ordinary ms147-v1/ CDC.
//! Default-disabled production path; reuses MS-148 instrumentation and oracles.
use super::*;
use crate::native::db::{PREVENTIVE_DEADLINE, PreventiveMaintenanceMode, PreventiveReport};
use crate::native::recovery_budget::{
    self, Cost, MS147_STOP, PREVENTIVE_EPISODE_MAX_POLLS, PREVENTIVE_TRIGGER, SETTLEMENT_LIMIT,
    is_settled, preventive_due, preventive_required_calls,
};

#[test]
fn ms153a_preventive_funding_proof() {
    let mib = 1u64 << 20;
    assert_eq!(PREVENTIVE_TRIGGER.objects, 384);
    assert_eq!(PREVENTIVE_TRIGGER.bytes, 80 * mib);
    assert_eq!(SETTLEMENT_LIMIT.objects, 64);
    assert_eq!(SETTLEMENT_LIMIT.bytes, 8 * mib);
    assert_eq!(PREVENTIVE_DEADLINE, Duration::from_secs(12));

    let required_384 =
        preventive_required_calls(PREVENTIVE_EPISODE_MAX_POLLS, 384).expect("no overflow");
    assert_eq!(required_384, 48 * 8 + (384 + 128) + 128);
    assert!(required_384 <= 4096);
    let required_pressure =
        preventive_required_calls(PREVENTIVE_EPISODE_MAX_POLLS, 1535).expect("no overflow");
    assert_eq!(required_pressure, 48 * 8 + (1535 + 128) + 128);
    assert!(required_pressure <= 4096);
    let required_stop =
        preventive_required_calls(PREVENTIVE_EPISODE_MAX_POLLS, 2559).expect("no overflow");
    assert_eq!(required_stop, 48 * 8 + (2559 + 128) + 128);
    assert!(required_stop <= 4096);
    assert_eq!(preventive_required_calls(usize::MAX, 384), None);
    assert_eq!(preventive_required_calls(1, usize::MAX), None);

    // Trigger boundaries (effective exposure >= 384 objects or >= 80 MiB).
    assert!(!preventive_due(Cost {
        objects: 383,
        bytes: 80 * mib - 1,
    }));
    assert!(preventive_due(Cost {
        objects: 384,
        bytes: 0,
    }));
    assert!(preventive_due(Cost {
        objects: 0,
        bytes: 80 * mib,
    }));

    // Settlement boundaries (<= 64 objects and <= 8 MiB).
    assert!(is_settled(Cost {
        objects: 64,
        bytes: 8 * mib,
    }));
    assert!(!is_settled(Cost {
        objects: 65,
        bytes: 0,
    }));
    assert!(!is_settled(Cost {
        objects: 0,
        bytes: 8 * mib + 1,
    }));

    // Interrupted-prefix hard containment: pressure + ordinary + headroom + 3 * recovery <= stop.
    // headroom = ordinary (120/8) + 6 * recovery (384/48) + cleanup (8/1) = 512/57.
    let interrupted_objs = 1536 + 120 + 512 + 3 * 64;
    let interrupted_bytes = (160 + 8 + 57 + 3 * 8) * mib;
    assert_eq!(interrupted_objs, 2360);
    assert_eq!(interrupted_bytes, 249 * mib);
    assert!(interrupted_objs < MS147_STOP.objects);
    assert!(interrupted_bytes < MS147_STOP.bytes);
}

#[tokio::test]
async fn ms153a_preventive_unit_controls() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a_preventive_unit_controls")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let out = child("prev_ctrl")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("preventive ctrl child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(QUERY)?;
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async move {
            let rows = source_images(32, 1).map(ins).collect();
            let (a, s, _e) = fresh(ApplicationQuery::Semi, rows).await?;
            let mut m = db::Maintenance::default();

            // 1. Default-disabled mode: no-op with zero calls.
            let stats_before = store.stats();
            assert_eq!(
                a.try_preventive_maintenance(
                    PreventiveMaintenanceMode::Disabled,
                    &mut m,
                    false,
                    false,
                )
                .await?,
                None
            );
            assert_eq!(store.stats(), stats_before);

            // 2. Pending-entry exclusion: no-op with zero calls.
            assert_eq!(
                a.try_preventive_maintenance(
                    PreventiveMaintenanceMode::Enabled,
                    &mut m,
                    true,
                    false,
                )
                .await?,
                None
            );
            assert_eq!(store.stats(), stats_before);

            // 3. Delivery ack-grace protection: no-op with zero calls.
            assert_eq!(
                a.try_preventive_maintenance(
                    PreventiveMaintenanceMode::Enabled,
                    &mut m,
                    false,
                    true,
                )
                .await?,
                None
            );
            assert_eq!(store.stats(), stats_before);

            // 4. Below trigger (fresh 32-image store << 384 objects / 80 MiB): returns None.
            assert_eq!(
                a.try_preventive_maintenance(
                    PreventiveMaintenanceMode::Enabled,
                    &mut m,
                    false,
                    false,
                )
                .await?,
                None
            );

            // 5. Pressure/stop refusal check via Budget::check_preventive_funding.
            let b = recovery_budget::Budget::new(MS147_PATH);
            let err = b
                .check_preventive_funding(
                    Cost::default(),
                    Cost {
                        objects: 384,
                        bytes: 0,
                    },
                    PREVENTIVE_EPISODE_MAX_POLLS,
                )
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("preventive maintenance unfunded"),
                "expected unfunded error, got: {err}"
            );

            // 6. Unchanged 32-revision compaction stall guard on fresh revisions:
            // 31 revisions without progress is allowed; 32 fails closed.
            let mut stall = db::Maintenance::default();
            let snap_manifest = a.db.manifest();
            stall.observe(snap_manifest.clone(), 10)?;
            stall.observe(snap_manifest.clone(), 41)?;
            let stall_err = stall
                .observe(snap_manifest.clone(), 42)
                .unwrap_err()
                .to_string();
            assert!(
                stall_err.contains("compaction stalled"),
                "expected compaction stalled, got: {stall_err}"
            );

            // 7. Regression check on fresh preventive funding: scaled calls exceed old 1,024 at 1,500 objects.
            assert!(preventive_required_calls(PREVENTIVE_EPISODE_MAX_POLLS, 1500).unwrap() > 1024);
            let err_scaled = a
                .check_preventive_funding_for_test(
                    Cost::default(),
                    Cost {
                        objects: 1536,
                        bytes: 0,
                    },
                    PREVENTIVE_EPISODE_MAX_POLLS,
                )
                .unwrap_err()
                .to_string();
            assert!(
                err_scaled.contains("storage pressure"),
                "expected storage pressure at 1536, got: {err_scaled}"
            );

            assert!(!s.pending());
            a.close().await?;
            Ok(())
        })
        .await
}

#[tokio::test]
#[ignore = "MS-153A single instrumented 32-image ordinary preventive-maintenance history"]
async fn ms153a_preventive_32_ordinary() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a_preventive_32_ordinary")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("prev_32");
                if let Some(dir) = std::env::var_os("MS153A_PREVENTIVE_TRACE_DIR") {
                    cmd.env("MS153A_PREVENTIVE_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("preventive 32 child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    assert!(std::env::var_os("ROCKSTREAM_NATIVE_FAULT").is_none());

    let store = Arc::new(Store::default());
    let result = tokio::time::timeout(
        Duration::from_secs(600),
        MEMORY.scope(store.clone(), async move {
            let n = 32usize;
            let mut cut = 1u64;
            let rows = source_images(n, cut).map(ins).collect();
            let mut w = tokio::time::timeout(Duration::from_secs(20), async {
                let (a, s, e) = fresh(ApplicationQuery::Semi, rows).await?;
                Writer::ready(a, s, e).await
            })
            .await??;
            let mut left = w.a.ms148_ledger().remaining();
            check_ms148_lineage(&w.s, n, cut, None);
            check_ms148_state(&w.s, n, cut, 0);

            let mut episodes: Vec<PreventiveReport> = Vec::new();
            let mut first_witness: Option<Value> = None;
            let mut first_refusal: Option<String> = None;

            for _ in 0..30_000 {
                // Production-path preventive check before granting new ordinary input.
                match w
                    .a
                    .try_preventive_maintenance(
                        PreventiveMaintenanceMode::Enabled,
                        &mut w.maintenance,
                        w.s.pending(),
                        w.turns.responding(Instant::now()),
                    )
                    .await
                {
                    Ok(Some(report)) => {
                        let oracle_lineage = check_ms148_lineage(&w.s, n, cut, None);
                        let _oracle_state = check_ms148_state(&w.s, n, cut, 0);
                        assert_eq!(report.ledger_before, report.ledger_after);
                        assert_eq!(w.a.ms148_ledger().remaining(), left);
                        assert!(report.settled);
                        assert!(report.control_put_objects_spent <= 4);
                        assert!(report.control_put_bytes_spent <= 1 << 20);
                        assert!(report.elapsed_ms <= 12_000);
                        if first_witness.is_none() {
                            let refs = w.a.references().await?;
                            let eligible = store.eligible(&refs).await?;
                            let witness = json!({
                                "cut": cut,
                                "report": report,
                                "store_size": store.size(),
                                "store_stats": store.stats(),
                                "eligible_after": eligible,
                                "refs_checkpoints": refs["checkpoints"].as_array().map(|c| c.len()),
                                "verified_remaining": refs["verified_remaining"],
                                "oracle_sequence": oracle_lineage["sequence"],
                                "ledger_remaining": left,
                            });
                            eprintln!("MS153A_PREVENTIVE_FIRST_WITNESS={witness}");
                            assert!(
                                eligible.is_empty(),
                                "eligible debt survived preventive settlement: {eligible:?}"
                            );
                            first_witness = Some(witness);
                        } else {
                            eprintln!(
                                "MS153A_PREVENTIVE_EPISODE={} cut={} before={} after={} cp={}->{} l0={}->{} ms={} puts={}/{}B",
                                episodes.len() + 1,
                                cut,
                                report.effective_before_objects,
                                report.effective_after_objects,
                                report.checkpoints_before,
                                report.checkpoints_after,
                                report.l0_before,
                                report.l0_after,
                                report.elapsed_ms,
                                report.control_put_objects_spent,
                                report.control_put_bytes_spent,
                            );
                        }
                        episodes.push(report);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        first_refusal = Some(err.to_string());
                        break;
                    }
                }

                w.turns.settle(&w.a, &mut w.s).await?;
                assert!(w.turns.before_input(&w.a, &mut w.s).await?);
                if !w.a.admit_ms147_ordinary_data()? {
                    first_refusal = Some("MS-147 recovery version reserve".into());
                    break;
                }
                if let Err(err) = bounded("source admission", subscription::barrier(&w.a)).await {
                    first_refusal = Some(err.to_string());
                    break;
                }
                let next = cut + 1;
                let input = tx(next, vec![upd(changing(cut), changing(next))]);
                let batch = w.s.apply_bound(&mut w.e, &input, SOURCE, 1)?;
                bounded(
                    "authority.commit",
                    w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows()),
                )
                .await?;
                bounded("source checkpoint", checkpoint(&w.a.db)).await?;
                cut = next;
                left = w.a.ms148_ledger().remaining();
                if cut.is_multiple_of(128) {
                    check_ms148_lineage(&w.s, n, cut, None);
                    check_ms148_state(&w.s, n, cut, 0);
                }
            }

            check_ms148_lineage(&w.s, n, cut, None);
            check_ms148_state(&w.s, n, cut, 0);
            let final_size = store.size();
            let final_stats = store.stats();
            let close_result = bounded("close", w.a.close()).await.map_err(|e| e.to_string());
            let summary = json!({
                "schema_version": 1,
                "gate": "MS-153A-preventive-32",
                "slatedb": "0.19.0",
                "object_store": "0.14.3",
                "n": n,
                "committed_cut": cut,
                "ledger_remaining": left,
                "first_refusal": first_refusal,
                "episode_count": episodes.len(),
                "first_witness": first_witness,
                "episodes": episodes,
                "final_store_size": final_size,
                "final_store_stats": final_stats,
                "close_result": close_result,
            });
            eprintln!("MS153A_PREVENTIVE_SUMMARY={summary}");
            if let Ok(dir) = std::env::var("MS153A_PREVENTIVE_TRACE_DIR") {
                std::fs::create_dir_all(&dir)?;
                std::fs::write(
                    format!("{dir}/summary.json"),
                    serde_json::to_string_pretty(&summary)?,
                )?;
            }
            assert_eq!(
                first_refusal.as_deref(),
                Some("MS-147 recovery version reserve"),
                "expected natural 129-version guard, got {first_refusal:?}"
            );
            assert!(left < 129, "expected remaining < 129 at guard, got {left}");
            assert!(!episodes.is_empty(), "expected at least one preventive episode");
            Outcome::Ok(())
        }),
    )
    .await?;
    result?;
    Ok(())
}
