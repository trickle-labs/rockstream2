//! Offline diagnostic over every successfully captured compactions revision.
use object_store::local::LocalFileSystem;
use slatedb::admin::Admin;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::sync::Arc;

#[derive(Default)]
struct Tracker {
    previous: BTreeMap<String, String>,
    seen_running: BTreeSet<String>,
    releases: u64,
    repeated_claims: u64,
    terminal_failures: u64,
}

impl Tracker {
    fn observe(&mut self, current: BTreeMap<String, String>) -> Result<(), &'static str> {
        for (id, old) in &self.previous {
            if !current.contains_key(id) && !matches!(old.as_str(), "Completed" | "Failed") {
                return Err("active compaction disappeared");
            }
        }
        for (id, status) in &current {
            let old = self.previous.get(id).map(String::as_str);
            if old == Some("Running") && status == "Scheduled" {
                self.releases = self.releases.checked_add(1).ok_or("counter overflow")?;
            }
            if status == "Running" && old != Some("Running") {
                if self.seen_running.contains(id) {
                    self.repeated_claims = self
                        .repeated_claims
                        .checked_add(1)
                        .ok_or("counter overflow")?;
                }
                self.seen_running.insert(id.clone());
            }
            if status == "Failed" && old != Some("Failed") {
                self.terminal_failures = self
                    .terminal_failures
                    .checked_add(1)
                    .ok_or("counter overflow")?;
            }
        }
        self.previous = current;
        Ok(())
    }
}

fn insert_compaction(
    current: &mut BTreeMap<String, String>,
    id: String,
    status: String,
) -> Result<(), &'static str> {
    if current.insert(id, status).is_some() {
        return Err("duplicate compaction id");
    }
    Ok(())
}

async fn decode(admin: &Admin, last: u64) -> Result<Tracker, Box<dyn Error>> {
    let mut tracker = Tracker::default();
    for id in 1..=last {
        let snapshot = admin
            .read_compactions(Some(id))
            .await?
            .ok_or("missing compactions revision")?;
        if snapshot.id() != id {
            return Err("wrong compactions revision".into());
        }
        let mut current = BTreeMap::new();
        for item in snapshot.recent_compactions() {
            insert_compaction(
                &mut current,
                item.id().to_string(),
                format!("{:?}", item.status()),
            )?;
        }
        tracker.observe(current)?;
    }
    Ok(tracker)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let root = args.next().ok_or("expected capture directory")?;
    let last: u64 = args
        .next()
        .ok_or("expected last captured revision")?
        .to_str()
        .ok_or("revision encoding")?
        .parse()?;
    if args.next().is_some() || last > 4096 {
        return Err("invalid capture range".into());
    }
    let store = Arc::new(LocalFileSystem::new_with_prefix(root)?);
    let admin = Admin::builder("fixture", store).build();
    let tracker = decode(&admin, last).await?;
    println!(
        "{}",
        serde_json::json!({
            "revisions": last,
            "running_to_scheduled": tracker.releases,
            "repeated_running_claims": tracker.repeated_claims,
            "terminal_failures": tracker.terminal_failures
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn map(s: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("job".into(), s.into())])
    }
    #[test]
    fn counts_retry_only_after_a_prior_running_claim() {
        let mut t = Tracker::default();
        for status in [
            "Scheduled",
            "Running",
            "Running",
            "Scheduled",
            "Running",
            "Completed",
        ] {
            t.observe(map(status)).unwrap();
        }
        assert_eq!(
            (t.releases, t.repeated_claims, t.terminal_failures),
            (1, 1, 0)
        );
        t.observe(BTreeMap::new()).unwrap();
        t.observe(map("Running")).unwrap();
        assert!(t.observe(BTreeMap::new()).is_err());
    }

    #[test]
    fn duplicate_identifier_is_rejected() {
        let mut current = BTreeMap::new();
        insert_compaction(&mut current, "job".into(), "Running".into()).unwrap();
        assert!(insert_compaction(&mut current, "job".into(), "Scheduled".into()).is_err());
    }

    #[tokio::test]
    async fn missing_revision_is_rejected() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let admin = Admin::builder("fixture", store).build();
        assert!(decode(&admin, 1).await.is_err());
    }
}
