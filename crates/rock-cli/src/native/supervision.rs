//! A command belongs to one installation, query and invocation. The launcher owns
//! the only unused permission. Neither object evidence nor a new worker renews it.
use super::{NativeFormat, Outcome};
use rock_sql::ApplicationQuery;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Open,
    Drain,
}

pub(super) struct Supervisor<'a> {
    port: u16,
    bucket: &'a str,
    query: Option<ApplicationQuery>,
    automatic: Option<Step>,
    ready: bool,
    slots: u8,
}

// Moving this token into prepare consumes it even on failure.
pub(super) struct Launch<'a>(&'a Supervisor<'a>);

impl<'a> Supervisor<'a> {
    // Every existing CLI command (including both inspections) is an explicit one-shot.
    pub(super) fn explicit(port: u16, bucket: &'a str, query: Option<ApplicationQuery>) -> Self {
        Self {
            port,
            bucket,
            query,
            automatic: None,
            ready: true,
            slots: 1,
        }
    }

    pub(super) fn dispatch(&mut self) -> Outcome<Launch<'_>> {
        if !std::mem::take(&mut self.ready) {
            return Err("recovery suspended".into());
        }
        self.slots = self
            .slots
            .checked_sub(1)
            .ok_or("recovery authorization exhausted")?;
        Ok(Launch(self))
    }
}

impl<'a> Launch<'a> {
    pub(super) fn query(&self) -> Option<ApplicationQuery> {
        self.0.query
    }

    pub(super) fn consume(
        self,
        fresh: bool,
        drain: bool,
        format: NativeFormat,
    ) -> Outcome<(u16, &'a str, bool)> {
        if let Some(step) = self.0.automatic
            && (fresh
                || format != NativeFormat::Ms147
                || step != if drain { Step::Drain } else { Step::Open })
        {
            return Err("wrong automatic recovery command".into());
        }
        Ok((self.0.port, self.0.bucket, self.0.automatic.is_some()))
    }
}

// Only the isolated driver supplies exclusive custody and downstream settlement.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) enum Settlement {
    VerifiedRetry(Step),
    Drained(super::recovery_tail::Continuation),
    Stop,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
impl<'a> Supervisor<'a> {
    pub(super) fn authorize(
        port: u16,
        bucket: &'a str,
        query: ApplicationQuery,
        step: Step,
        funding: u64,
    ) -> Outcome<Self> {
        if funding != 2 * u64::try_from(super::MS147_RECOVERY_WORK)? {
            return Err("two recovery slots required".into());
        }
        Ok(Self {
            port,
            bucket,
            query: Some(query),
            automatic: Some(step),
            ready: true,
            slots: 2,
        })
    }

    // Only settled transient loss or a verified mandatory drain releases the second slot.
    pub(super) fn settle(&mut self, outcome: Settlement) {
        use super::recovery_tail::Continuation::{High, Low};
        self.automatic = match (self.ready, self.slots, self.automatic, outcome) {
            (false, 1, Some(_), Settlement::VerifiedRetry(step)) => Some(step),
            (false, 1, Some(Step::Drain), Settlement::Drained(High)) => Some(Step::Drain),
            (false, 1, Some(Step::Drain), Settlement::Drained(Low)) => Some(Step::Open),
            _ => None,
        };
        self.ready = self.automatic.is_some();
        if !self.ready {
            self.slots = 0;
        }
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
mod tests {
    use super::*;
    use crate::native::{
        NativeFormat::Ms147,
        recovery_tail::Continuation::{High, Low, Normal},
    };

    #[test]
    fn ms148_permission_is_spent_before_worker_launch() -> Outcome<()> {
        let new =
            |work| Supervisor::authorize(7, "test", ApplicationQuery::Semi, Step::Drain, work);
        for invalid in [0, 2_000_000_000, 3_999_999_999, 4_000_000_001] {
            assert!(new(invalid).is_err());
        }
        for next in [High, Low, Normal] {
            let mut owner = new(4_000_000_000)?;
            assert_eq!(
                owner.dispatch()?.consume(false, true, Ms147)?,
                (7, "test", true)
            );
            assert_eq!(owner.slots, 1);
            assert!(owner.dispatch().is_err());
            owner.settle(Settlement::Drained(next));
            if next == Normal {
                assert!(owner.dispatch().is_err());
            } else {
                owner.dispatch()?.consume(false, next == High, Ms147)?;
            }
            owner.settle(Settlement::VerifiedRetry(Step::Open));
            assert!(owner.dispatch().is_err());
        }
        for (fresh, drain, format) in [
            (true, true, Ms147),
            (false, false, Ms147),
            (false, true, NativeFormat::Ms146),
        ] {
            let mut owner = new(4_000_000_000)?;
            assert!(owner.dispatch()?.consume(fresh, drain, format).is_err());
            owner.settle(Settlement::Stop);
            owner.settle(Settlement::VerifiedRetry(Step::Open));
            assert!(owner.dispatch().is_err());
        }
        Ok(())
    }

    #[test]
    fn ms148_supervisor_loss_forfeits_unused_permissions() -> Outcome<()> {
        const CHILD: &str = "ROCKSTREAM_TEST_MS148_SUPERVISOR";
        match std::env::var(CHILD).as_deref() {
            Ok(mode @ ("before" | "after")) => {
                let mut lost = Supervisor::authorize(
                    7,
                    "test",
                    ApplicationQuery::Semi,
                    Step::Open,
                    4_000_000_000,
                )?;
                if mode == "after" {
                    let _failed_spawn = lost.dispatch()?;
                }
                assert_eq!(lost.slots, if mode == "after" { 1 } else { 2 });
                // Simulate loss without running destructors or handing off an authorization.
                std::process::exit(71);
            }
            Ok("replacement") => {
                let mut new = Supervisor::explicit(7, "test", Some(ApplicationQuery::Semi));
                assert_eq!(
                    new.dispatch()?.consume(false, false, Ms147)?,
                    (7, "test", false)
                );
                new.settle(Settlement::VerifiedRetry(Step::Open));
                assert!(new.dispatch().is_err());
                std::process::exit(72);
            }
            _ => {}
        }
        let name = "native::supervision::tests::ms148_supervisor_loss_forfeits_unused_permissions";
        for (mode, code) in [
            ("before", 71),
            ("replacement", 72),
            ("after", 71),
            ("replacement", 72),
        ] {
            let child = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", name])
                .env(CHILD, mode)
                .output()?;
            assert_eq!(child.status.code(), Some(code), "{child:?}");
        }
        Ok(())
    }
}
