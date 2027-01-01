//! MS-153A.0 v7 test suite: recorder, H0, H1, H2a, H2b, controls, and independent replay.
//!
//! Run selectors (under `--features test-publication-gate`):
//! - `ms153a0_unit`: bounded development unit fixtures and unit-fixture controls.
//! - `ms153a0_histories`: single isolated child running H0, H1, H2a, H2b once (`--ignored`).
//! - `ms153a0_replay`: offline independent replay and qualification-export controls (`--ignored`).
use super::*;

#[path = "ms153a0/checker.rs"]
pub(super) mod checker;
#[path = "ms153a0/controls.rs"]
mod controls;
#[path = "ms153a0/histories.rs"]
pub(super) mod histories;
#[path = "ms153a0/oracle.rs"]
mod oracle;
#[path = "ms153a0/recorder.rs"]
pub(super) mod recorder;

fn trace_dir() -> Outcome<std::path::PathBuf> {
    let dir = std::env::var_os("MS153A0_TRACE_DIR")
        .ok_or("MS153A0_TRACE_DIR must be set to an absolute export directory")?;
    let path = std::path::PathBuf::from(dir);
    if !path.is_absolute() {
        return Err(format!("MS153A0_TRACE_DIR must be absolute: {}", path.display()).into());
    }
    Ok(path)
}

#[tokio::test]
async fn ms153a0_unit() -> Outcome<()> {
    controls::run_all_unit_controls().await
}

#[tokio::test]
#[ignore = "MS-153A.0 single qualification programme (H0, H1, H2a, H2b)"]
async fn ms153a0_histories() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        let dir = trace_dir()?;
        std::fs::create_dir_all(&dir)?;
        return with_ms147_env(
            concat!(module_path!(), "::ms153a0_histories")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a0");
                cmd.env("MS153A0_TRACE_DIR", &dir);
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("ms153a0 child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }

    // Initialize subscription/format globals EXACTLY ONCE in this isolated child.
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    assert!(std::env::var_os("ROCKSTREAM_NATIVE_FAULT").is_none());

    let dir = trace_dir()?;
    std::fs::create_dir_all(&dir)?;

    // Export frozen independent oracle manifest before running any history.
    let oracle_manifest = oracle::frozen_oracle_manifest();
    std::fs::write(
        dir.join("oracle.json"),
        serde_json::to_vec_pretty(&oracle_manifest)?,
    )?;

    let h0 = histories::run_h0(&dir.join("h0")).await?;
    eprintln!("MS153A0_RESULT H0: {h0}");

    let h1 = histories::run_h1(&dir.join("h1")).await?;
    eprintln!("MS153A0_RESULT H1: {h1}");

    let (h2a, h2b) = histories::run_h2(&dir.join("h2")).await?;
    eprintln!("MS153A0_RESULT H2a: {h2a}");
    eprintln!("MS153A0_RESULT H2b: {h2b}");

    let summary = json!({
        "schema_version": recorder::ARCHIVE_SCHEMA_VERSION,
        "h0": h0,
        "h1": h1,
        "h2a": h2a,
        "h2b": h2b,
    });
    std::fs::write(
        dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(())
}

#[tokio::test]
#[ignore = "MS-153A.0 offline independent replay and qualification-export controls"]
async fn ms153a0_replay() -> Outcome<()> {
    let dir = trace_dir()?;
    controls::replay_and_verify_export(&dir).await
}
