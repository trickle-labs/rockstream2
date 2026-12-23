//! MS-140. Only the trusted supervisor owns stdin. Each forwarded application
//! request authenticates separately and cannot select the administrative parser.
use super::identity::ApplicationIdentity;
use super::state::Target;
static PRINCIPALS: OnceLock<ApplicationIdentity> = OnceLock::new();
static TARGET: OnceLock<Target> = OnceLock::new();
pub(super) fn target() -> Target {
    TARGET.get().copied().unwrap_or(Target::Sales)
}
use super::{Authority, BatchKind, Outcome, State, bounded, online};
use ring::hmac;
use serde_json::{Value, json};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

static KEY: OnceLock<hmac::Key> = OnceLock::new();

pub(super) fn enabled() -> bool {
    KEY.get().is_some()
}

#[cfg(test)]
pub(super) fn test_key() {
    TEST_KEY.get_or_init(|| hmac::Key::new(hmac::HMAC_SHA256, &[0x5a; 32]));
}

#[cfg(test)]
static TEST_KEY: OnceLock<hmac::Key> = OnceLock::new();

pub(super) fn delivery_key() -> Outcome<&'static hmac::Key> {
    #[cfg(test)]
    if let Some(key) = TEST_KEY.get() {
        return Ok(key);
    }
    KEY.get()
        .ok_or_else(|| "missing subscription configuration".into())
}

pub(super) fn configure(query: Option<rock_sql::ApplicationQuery>) -> Outcome<()> {
    let Some(path) = std::env::var_os("ROCKSTREAM_NATIVE_MS140") else {
        return Ok(());
    };
    if !cfg!(all(debug_assertions, feature = "test-publication-gate")) || query.is_none() {
        return Err("invalid subscription profile".into());
    }
    let target = match std::env::var("ROCKSTREAM_NATIVE_TARGET").as_deref() {
        Ok("sales") => Target::Sales,
        Ok("group") => Target::Group,
        Ok("view") => Target::View,
        _ => return Err("missing delivery target".into()),
    };
    TARGET
        .set(target)
        .map_err(|_| "duplicate subscription initialization")?;
    PRINCIPALS
        .set(ApplicationIdentity::load()?)
        .map_err(|_| "duplicate identity configuration")?;
    use rustix::fs::{Mode, OFlags, open};
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let mut file = std::fs::File::from(open(path, flags, Mode::empty())?);
    let meta = file.metadata()?;
    if !meta.is_file() || meta.mode() & 0o777 != 0o600 || meta.len() != 32 {
        return Err("invalid subscription configuration".into());
    }
    let mut bytes = [0u8; 32];
    file.read_exact(&mut bytes)?;
    let origin = std::env::var("ROCKSTREAM_NATIVE_CLOCK_ORIGIN_MS")?.parse::<u64>()?;
    ORIGIN.set(origin).map_err(|_| "duplicate clock")?;
    now()?;
    // A replacement without the original custody parameters cannot reopen the sealed head.
    let master = hmac::Key::new(hmac::HMAC_SHA256, &bytes);
    let scoped = hmac::sign(&master, &origin.to_be_bytes());
    KEY.set(hmac::Key::new(hmac::HMAC_SHA256, scoped.as_ref()))
        .map_err(|_| "subscription configuration already set".into())
}

// The same supervisor measures one UTC origin against the host clock and
// supplies it across all workers, including inspection and drain. Lease time
// is independent of subsequent UTC steps. Clock disagreement stops the owner.
static ORIGIN: OnceLock<u64> = OnceLock::new();

fn supervised_ms(origin: u64, elapsed: u64, wall: u64) -> Outcome<u64> {
    let lease = origin
        .checked_add(elapsed)
        .ok_or("delivery clock overflow")?;
    if lease.abs_diff(wall) > 100 {
        return Err("delivery clock uncertain".into());
    }
    Ok(lease)
}

#[test]
fn expiry_cannot_reverse_across_a_cold_clock_step() -> Outcome<()> {
    // Even a small backwards wall-clock adjustment cannot move a lease backwards.
    let t = 1_800_000_000_000;
    for duration in [20_000, 60_000, 120_000] {
        let expired = supervised_ms(t, duration, t + duration)?;
        assert!(supervised_ms(t, duration + 1, expired - 1000).is_err());
        assert!(supervised_ms(t, duration + 1, expired - 50)? > expired);
    }
    assert!(supervised_ms(t, 0, t + 101).is_err());
    assert!(supervised_ms(u64::MAX, 1, 0).is_err());
    Ok(())
}

fn lease_time() -> Outcome<u64> {
    let wall = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let Some(&origin) = ORIGIN.get() else {
        if enabled() {
            return Err("missing delivery clock".into());
        }
        return Ok(wall);
    };
    let ticks = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    let elapsed = u64::try_from(ticks.tv_sec)?
        .checked_mul(1000)
        .and_then(|s| s.checked_add(u64::try_from(ticks.tv_nsec).ok()? / 1_000_000))
        .ok_or("invalid delivery clock")?;
    supervised_ms(origin, elapsed, wall)
}

pub(super) fn now() -> Outcome<u64> {
    use std::sync::Mutex;
    static FLOOR: Mutex<u64> = Mutex::new(0);
    let mut floor = FLOOR.lock().map_err(|_| "unknown delivery clock")?;
    let ms = lease_time()?;
    if *floor > ms {
        return Err("delivery clock regression".into());
    }
    *floor = ms;
    Ok(ms)
}

// After the terminal write only a new ordinary grant may pay for the
// checkpoint. Never refresh this grant during a pending build.
pub(super) async fn barrier(a: &Authority) -> Outcome<()> {
    a.admit().await?;
    online::checkpoint(&a.db).await?;
    let written = a.db.snapshot()?.seq();
    let flushed = a.db.manifest().last_l0_seq();
    if written.checked_sub(flushed).is_none_or(|n| n > 3) {
        return Err("unfunded delivery checkpoint".into());
    }
    a.check()
}

pub(super) async fn request(a: &Authority, s: &mut State, cmd: &str) -> Outcome<Value> {
    let (result, changed) = s.delivery_request(cmd, now()?)?;
    if changed {
        bounded("delivery admission", barrier(a)).await?;
        s.begin_delivery()?;
        let batch = s.control_batch()?;
        bounded("delivery commit", a.commit(batch, BatchKind::Delivery, 1)).await?;
    }
    a.check()?;
    if serde_json::to_vec(&result)?.len() > 8192 {
        return Err("delivery frame capacity".into());
    }
    if result.get("token").is_some() {
        let release = now()?;
        if !s.check_release(cmd, release)? {
            // Re-evaluate only the same read or exact registration retry, now expired.
            let (expired, changed) = s.delivery_request(cmd, release)?;
            if changed || expired["error"] != "RS_CURSOR_EXPIRED" {
                return Err("inconsistent delivery expiry".into());
            }
            return Ok(expired);
        }
    }
    if result["status"] == "protected" && !s.pin_release_valid(now()?)? {
        return Ok(json!({"error":"RS_SNAPSHOT_EXPIRED"}));
    }
    Ok(result)
}

// Static reservation for one turn. Charge 20 full head passes (encoders,
// seal, copies, comparisons), 64 edits at the existing three-level tree
// charge and 512 KiB for parsing, tokens and page construction.
pub(super) const TURN_WORK: usize = 3_000_000;
const _: () = {
    use super::{DELIVERY_LIMITS, LIMITS, state::lifecycle::ONLINE_HEAD};
    assert!(
        20 * ONLINE_HEAD
            + 64 * (33 * 32 + 3 * 12 * 64 + 512)
            + (512 << 10)
            + super::state::direct::RECEIPT_WORK
            <= TURN_WORK
    );
    assert!(2 * DELIVERY_LIMITS.work + 8_000_000 + 7_929_856 + TURN_WORK <= LIMITS.work);
    assert!(2 * DELIVERY_LIMITS.bytes + (12 << 20) + (4 << 20) <= LIMITS.bytes);
    assert!(2 * DELIVERY_LIMITS.state_rows + 1024 + 512 <= LIMITS.state_rows);
    assert!(2 * DELIVERY_LIMITS.output_rows + 512 + 384 <= LIMITS.output_rows);
};

use std::time::{Duration, Instant};

/// Ready acknowledgements stay private and unconfirmed until an ordinary
/// grant pays for them. A crash loses only the hint. The client retries.
#[derive(Default)]
pub(super) struct Turns {
    ready: [Option<String>; 3],
    grace: [Option<Instant>; 3],
}

impl Turns {
    pub(super) async fn handle(
        &mut self,
        a: &Authority,
        s: &mut State,
        cmd: &str,
    ) -> Outcome<Value> {
        let normalized;
        let cmd = if let Some(application) = cmd.strip_prefix("app ") {
            let mut fields = application.splitn(3, ' ');
            let denied = || Ok(json!({"error":"denied"}));
            let Some(i) = fields.next().and_then(|x| x.parse::<u8>().ok()) else {
                return denied();
            };
            let (Some(password), Some(body)) = (fields.next(), fields.next()) else {
                return denied();
            };
            let identities = PRINCIPALS.get().ok_or("missing application identity")?;
            let Some(actor) = identities.authenticate(i, password.as_bytes()) else {
                return denied();
            };
            if !s.authorized(identities, &actor) {
                return denied();
            }
            normalized = format!("sub {} {body}", actor.id().slot());
            &normalized
        } else {
            cmd
        };
        let result = request(a, s, cmd).await?;
        if result["status"] != "pending" {
            return Ok(result);
        }
        if result["terminal"] == true {
            online::cancel(a, s, super::state::lifecycle::Reason::Capacity).await?;
            return request(a, s, cmd).await;
        }
        let index = usize::try_from(result["slot"].as_u64().ok_or("missing pending slot")?)?;
        let ready = self.ready.get_mut(index).ok_or("bad pending slot")?;
        if ready.as_ref().is_some_and(|held| held != cmd) {
            return Ok(json!({"error":"acknowledgement pending"}));
        }
        *ready = Some(cmd.to_owned());
        Ok(json!({"status":"pending"}))
    }

    pub(super) async fn settle(&mut self, a: &Authority, s: &mut State) -> Outcome<()> {
        if s.pending() {
            return Ok(());
        }
        let mut acknowledged = [false; 3];
        for (index, held) in self.ready.iter_mut().enumerate() {
            if let Some(ack) = held.take() {
                let result = request(a, s, &ack).await?;
                if result["status"] == "acked" {
                    acknowledged[index] = s.lag_three(index, now()?)?;
                } else if result["error"].is_null() {
                    return Err("unresolved delivery control".into());
                }
            }
        }
        // Another durable acknowledgement may block this owner for longer than
        // the response window. No subscriber can pull until all writes return.
        self.start_grace(acknowledged, Instant::now())
    }

    fn start_grace(&mut self, acknowledged: [bool; 3], settled: Instant) -> Outcome<()> {
        for (grant, done) in self.grace.iter_mut().zip(acknowledged) {
            if done {
                *grant = Some(
                    settled
                        .checked_add(Duration::from_secs(2))
                        .ok_or("delivery clock overflow")?,
                );
            }
        }
        Ok(())
    }

    pub(super) fn responding(&self, at: Instant) -> bool {
        self.grace.iter().flatten().any(|until| at < *until)
    }

    pub(super) async fn before_input(&mut self, a: &Authority, s: &mut State) -> Outcome<bool> {
        if !s.delivering() {
            return Ok(true);
        }
        if s.pending() {
            for (index, held) in self.ready.iter().enumerate() {
                if held.is_some() && s.lag_three(index, now()?)? {
                    online::cancel(a, s, super::state::lifecycle::Reason::Capacity).await?;
                    break;
                }
            }
        }
        self.settle(a, s).await?;
        for (index, until) in self.grace.iter_mut().enumerate() {
            if until.is_some_and(|t| Instant::now() < t) && s.lag_three(index, now()?)? {
                return Ok(false);
            }
            *until = None;
        }
        Ok(true)
    }
}

#[test]
fn later_commit_does_not_consume_first_subscribers_response_window() -> Outcome<()> {
    let mut turns = Turns::default();
    let first = Instant::now();
    let last = first.checked_add(Duration::from_secs(3)).unwrap();
    turns.start_grace([true, true, false], last)?;
    let until = last.checked_add(Duration::from_secs(2));
    assert_eq!(turns.grace, [until, until, None]);
    assert!(turns.responding(last));
    assert!(turns.responding(last + Duration::from_millis(1999)));
    assert!(!turns.responding(last + Duration::from_secs(2)));
    Ok(())
}

#[cfg(test)]
pub(super) fn test_view_target() {
    TARGET.set(Target::View).unwrap();
}
