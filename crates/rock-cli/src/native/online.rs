//! One serialized writer owns publication, source feedback and all read selection.
use super::state::lifecycle::{Control, Decision, Reason};
use super::{Authority, Outcome, State, bounded};
use serde_json::{Value, json};

async fn commit(a: &Authority, s: &State) -> Outcome<()> {
    let batch = s.control_batch()?;
    bounded("view commit", a.commit(batch, false, 1)).await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    super::hit("view-durable")?;
    a.check()
}

async fn cancel(a: &Authority, s: &mut State, reason: Reason) -> Outcome<()> {
    a.terminal_wal()?;
    s.abort_view(reason)?;
    commit(a, s).await
}

pub(super) async fn recover(a: &Authority, s: &mut State) -> Outcome<()> {
    if s.pending() {
        let funded = bounded("recover build", a.admit_pending()).await?;
        if s.expired() || !funded {
            s.abort_view(if s.expired() {
                Reason::Timeout
            } else {
                Reason::Capacity
            })?;
            commit(a, s).await?;
        }
    }
    Ok(())
}

async fn step(a: &Authority, s: &mut State, drain: bool) -> Outcome<()> {
    if !s.run_step(a.epoch, drain)? {
        a.terminal_wal()?;
        commit(a, s).await?;
    }
    Ok(())
}

pub(super) async fn tick(a: &Authority, s: &mut State) -> Outcome<()> {
    if s.expired() {
        return cancel(a, s, Reason::Timeout).await;
    }
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("manual") {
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
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            super::hit("before-build")?;
            if !bounded("build admission", a.admit_pending()).await? {
                return Ok(refused);
            }
            s.select(c, a.epoch)?;
            commit(a, s).await?;
        }
        Decision::Finish => {
            if s.pending() {
                a.terminal_wal()?;
            } else {
                bounded("drop admission", a.admit()).await?;
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if matches!(c, Control::Activate(..)) {
                super::hit("before-activate")?
            }
            if s.expired() {
                s.abort_view(Reason::Timeout)?
            } else {
                s.select(c, a.epoch)?
            }
            commit(a, s).await?;
        }
    }
    Ok(s.status())
}

#[cfg(test)]
mod tests;
