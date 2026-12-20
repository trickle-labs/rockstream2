//! Opt-in benchmark counter for pinned SlateDB retry notifications.
//!
//! No log arguments are formatted or stored. The two line numbers are specific
//! to SlateDB 0.18.1; an unexpected INFO site makes the sample unusable.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use log::{Level, LevelFilter, Log, Metadata, Record};
use serde_json::{Value, json};

const TARGET: &str = "slatedb::retrying_object_store";
const OBJECT_SITE: u32 = 108;
const MULTIPART_SITE: u32 = 236;

struct Counter {
    object: AtomicU64,
    multipart: AtomicU64,
    unknown: AtomicBool,
    incomplete: AtomicBool,
}

impl Counter {
    const fn new() -> Self {
        Self {
            object: AtomicU64::new(0),
            multipart: AtomicU64::new(0),
            unknown: AtomicBool::new(false),
            incomplete: AtomicBool::new(false),
        }
    }

    fn snapshot(&self) -> Result<Value, &'static str> {
        self.snapshot_with(|| {})
    }

    fn snapshot_with(&self, between: impl FnOnce()) -> Result<Value, &'static str> {
        if self.unknown.load(Ordering::Relaxed) || self.incomplete.load(Ordering::Relaxed) {
            return Err("retry notification accounting incomplete");
        }
        let object = self.object.load(Ordering::Relaxed);
        let multipart = self.multipart.load(Ordering::Relaxed);
        between();
        if self.unknown.load(Ordering::Relaxed) || self.incomplete.load(Ordering::Relaxed) {
            return Err("retry notification accounting incomplete");
        }
        Ok(json!({"scheduled_object": object, "scheduled_multipart": multipart}))
    }

    fn increment(&self, count: &AtomicU64, attempts: usize) {
        for _ in 0..attempts {
            let current = count.load(Ordering::Relaxed);
            let Some(next) = current.checked_add(1) else {
                self.incomplete.store(true, Ordering::Relaxed);
                return;
            };
            if count
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
        self.incomplete.store(true, Ordering::Relaxed);
    }
}

impl Log for Counter {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == TARGET && metadata.level() == Level::Info
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let count = match record.line() {
            Some(OBJECT_SITE) => &self.object,
            Some(MULTIPART_SITE) => &self.multipart,
            _ => {
                self.unknown.store(true, Ordering::Relaxed);
                return;
            }
        };
        self.increment(count, 16);
    }

    fn flush(&self) {}
}

static COUNTER: Counter = Counter::new();
static ACTIVE: AtomicBool = AtomicBool::new(false);

pub(super) fn initialize() -> Result<bool, &'static str> {
    match std::env::var("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") {
        Err(std::env::VarError::NotPresent) => return Ok(false),
        Ok(value) if value == "confirmed" => {}
        _ => return Err("invalid retry notification option"),
    }
    if log::STATIC_MAX_LEVEL < LevelFilter::Info {
        return Err("retry notifications compiled out");
    }
    install()?;
    Ok(true)
}

fn install() -> Result<(), &'static str> {
    log::set_logger(&COUNTER).map_err(|_| "retry notification logger already installed")?;
    log::set_max_level(LevelFilter::Info);
    ACTIVE.store(true, Ordering::Relaxed);
    Ok(())
}

pub(super) fn snapshot() -> Result<Option<Value>, &'static str> {
    if ACTIVE.load(Ordering::Relaxed) {
        COUNTER.snapshot().map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;

    struct Secret;
    impl fmt::Display for Secret {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("log arguments must never be formatted")
        }
    }

    #[test]
    fn filters_sites_and_never_formats_arguments() {
        let counter = Counter::new();
        counter.log(
            &Record::builder()
                .args(format_args!("{}", Secret))
                .level(Level::Info)
                .target(TARGET)
                .line(Some(OBJECT_SITE))
                .build(),
        );
        counter.log(
            &Record::builder()
                .args(format_args!("{}", Secret))
                .level(Level::Info)
                .target(TARGET)
                .line(Some(MULTIPART_SITE))
                .build(),
        );
        counter.log(
            &Record::builder()
                .args(format_args!("{}", Secret))
                .level(Level::Debug)
                .target(TARGET)
                .line(Some(OBJECT_SITE))
                .build(),
        );
        counter.log(
            &Record::builder()
                .args(format_args!("{}", Secret))
                .level(Level::Info)
                .target("unrelated")
                .line(Some(OBJECT_SITE))
                .build(),
        );
        assert_eq!(
            counter.snapshot().unwrap(),
            json!({"scheduled_object": 1, "scheduled_multipart": 1})
        );
    }

    #[test]
    fn unknown_site_and_overflow_refuse_snapshot() {
        let counter = Counter::new();
        counter.log(
            &Record::builder()
                .args(format_args!("ignored"))
                .level(Level::Info)
                .target(TARGET)
                .line(Some(1))
                .build(),
        );
        assert!(counter.snapshot().is_err());
        let counter = Counter::new();
        counter.object.store(u64::MAX, Ordering::Relaxed);
        counter.log(
            &Record::builder()
                .args(format_args!("ignored"))
                .level(Level::Info)
                .target(TARGET)
                .line(Some(OBJECT_SITE))
                .build(),
        );
        assert!(counter.snapshot().is_err());
    }

    #[test]
    fn logger_install_conflict_is_an_error() {
        assert!(install().is_ok());
        assert_eq!(
            install(),
            Err("retry notification logger already installed")
        );
    }

    #[test]
    fn contention_is_bounded_and_loss_is_not_reported_as_complete() {
        let counter = std::sync::Arc::new(Counter::new());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let counter = counter.clone();
                std::thread::spawn(move || {
                    for _ in 0..1_000 {
                        counter.increment(&counter.object, 16);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        if let Ok(snapshot) = counter.snapshot() {
            assert_eq!(snapshot["scheduled_object"], 8_000);
        }
        let exhausted = Counter::new();
        exhausted.increment(&exhausted.object, 0);
        assert!(exhausted.snapshot().is_err());
    }

    #[test]
    fn snapshot_rechecks_failure_after_reading_counters() {
        let counter = Counter::new();
        assert!(
            counter
                .snapshot_with(|| counter.incomplete.store(true, Ordering::Relaxed))
                .is_err()
        );
        let counter = Counter::new();
        assert!(
            counter
                .snapshot_with(|| counter.unknown.store(true, Ordering::Relaxed))
                .is_err()
        );
    }
}
