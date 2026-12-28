//! One serialized writer owns publication, source feedback and all read selection.
use super::state::lifecycle::{Control, Decision, Reason};
use super::{Authority, BatchKind, Outcome, State, bounded};
use serde_json::{Value, json};

// At most three earlier batches plus admission, four input transactions
// and one terminal control can accumulate before the next checkpoint.
pub(super) async fn checkpoint(db: &slatedb::Db) -> Outcome<()> {
    let written = db.snapshot()?.seq();
    let flushed = db.manifest().last_l0_seq();
    if written
        .checked_sub(flushed)
        .ok_or("checkpoint regression")?
        >= 4
    {
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await?;
    }
    Ok(())
}

pub(super) async fn profile_build_checkpoint(db: &slatedb::Db) -> Outcome<()> {
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await?;
    Ok(())
}

async fn commit(a: &Authority, s: &State, kind: BatchKind) -> Outcome<()> {
    let (batch, rows, head_bytes, put_bytes) = s.control_batch_measured()?;
    bounded("view commit", a.commit(batch, kind, rows)).await?;
    a.record_control_bytes(head_bytes, put_bytes)?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    super::hit(match kind {
        BatchKind::Build => "build-durable",
        BatchKind::Activate => "activate-durable",
        BatchKind::Cancel => "cancel-durable",
        BatchKind::Drop => "drop-durable",
        _ => return Err("expected control".into()),
    })?;
    a.check()
}

pub(super) async fn cancel(a: &Authority, s: &mut State, reason: Reason) -> Outcome<()> {
    a.terminal_wal()?;
    s.abort_view(reason)?;
    commit(a, s, BatchKind::Cancel).await
}

pub(super) async fn recover(a: &Authority, s: &mut State) -> Outcome<()> {
    if s.pending() {
        let funded = bounded("recover build", a.admit_pending(s)).await?
            && a.admit_ms147_pending_extension(
                s.pending_tail_len().unwrap_or(0),
                s.pending_snapshot_count().unwrap_or(0),
            )?;
        if s.expired() || !funded {
            s.abort_view(if s.expired() {
                Reason::Timeout
            } else {
                Reason::Capacity
            })?;
            commit(a, s, BatchKind::Cancel).await?;
        }
    }
    Ok(())
}

async fn step(a: &Authority, s: &mut State, drain: bool) -> Outcome<()> {
    if !s.run_step(a.epoch, drain)? {
        a.terminal_wal()?;
        commit(a, s, BatchKind::Cancel).await?;
    }
    Ok(())
}

pub(super) async fn expire(a: &Authority, s: &mut State) -> Outcome<()> {
    if s.expired() {
        cancel(a, s, Reason::Timeout).await?;
    }
    Ok(())
}

pub(super) async fn tick(a: &Authority, s: &mut State) -> Outcome<()> {
    expire(a, s).await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    if std::env::var_os("ROCKSTREAM_NATIVE_FAULT").is_some() {
        return Ok(());
    }
    if s.needs_step() {
        step(a, s, false).await?
    }
    Ok(())
}

pub(super) async fn command(a: &Authority, s: &mut State, c: Control) -> Outcome<Value> {
    let refused = json!({"status":"rejected"});
    match s.decide(c, a.epoch) {
        Decision::Reject => return Ok(refused),
        Decision::Report => {}
        Decision::Progress(drain) => step(a, s, drain).await?,
        Decision::Start => {
            if s.delivering() && s.awaiting_retirement(super::subscription::now()?) {
                return Ok(refused);
            }
            if !a.admit_ms147_build(s.source_rows())? {
                return Ok(refused);
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            super::hit("before-build")?;
            if s.delivering() {
                bounded("view admission", super::subscription::barrier(a)).await?;
            } else {
                bounded("view checkpoint", checkpoint(&a.db)).await?;
            }
            if !bounded("build admission", a.admit_pending(s)).await? {
                return Ok(refused);
            }
            s.select(c, a.epoch)?;
            commit(a, s, BatchKind::Build).await?;
            if s.ms147() {
                bounded("ms147 build checkpoint", profile_build_checkpoint(&a.db)).await?;
                a.check()?;
            }
        }
        Decision::Finish => {
            if s.pending() {
                a.terminal_wal()?;
            } else {
                if !a.admit_ms147_control()? {
                    return Ok(refused);
                }
                if s.delivering() {
                    bounded("drop admission", super::subscription::barrier(a)).await?;
                } else {
                    bounded("drop admission", a.admit()).await?;
                    bounded("view checkpoint", checkpoint(&a.db)).await?;
                }
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if matches!(c, Control::Activate(..)) {
                super::hit("before-activate")?
            }
            let kind = if s.expired() {
                s.abort_view(Reason::Timeout)?;
                BatchKind::Cancel
            } else {
                s.select(c, a.epoch)?;
                match c {
                    Control::Activate(..) => BatchKind::Activate,
                    Control::Cancel(..) => BatchKind::Cancel,
                    Control::Drop(..) => BatchKind::Drop,
                    _ => return Err("unknown terminal action".into()),
                }
            };
            commit(a, s, kind).await?;
        }
    }
    Ok(s.status())
}

#[cfg(test)]
mod tests;
