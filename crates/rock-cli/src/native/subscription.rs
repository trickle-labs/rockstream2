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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

const GRANT_LIFETIME: Duration = Duration::from_secs(60);

fn grant_time() -> Outcome<Duration> {
    use rustix::time::{ClockId, DynamicClockId, clock_gettime_dynamic};

    // Linux's monotonic clock excludes suspension. Darwin's includes it.
    let clock = if cfg!(target_os = "macos") {
        DynamicClockId::Known(ClockId::Monotonic)
    } else {
        #[cfg(target_os = "linux")]
        {
            DynamicClockId::Boottime
        }
        #[cfg(not(target_os = "linux"))]
        return Err("no suspend-aware subscription clock".into());
    };
    let ticks = clock_gettime_dynamic(clock)?;
    let nanos = u32::try_from(ticks.tv_nsec)?;
    if nanos >= 1_000_000_000 {
        return Err("invalid subscription clock".into());
    }
    Ok(Duration::new(u64::try_from(ticks.tv_sec)?, nanos))
}

#[derive(Clone, Copy)]
struct Grant {
    generation: u64,
    deadline: Duration,
}

#[derive(Default)]
pub(super) struct Grants {
    epoch: u64,
    last: Duration,
    uncertain: bool,
    slots: [Option<Grant>; 3],
}

impl Grants {
    fn sample(&mut self, epoch: u64, sample: Outcome<Duration>) {
        if self.epoch != epoch {
            *self = Self {
                epoch,
                ..Self::default()
            };
        }
        let sample = sample.ok().filter(|now| {
            !self.uncertain && *now >= self.last && now.checked_add(GRANT_LIFETIME).is_some()
        });
        if let Some(now) = sample {
            self.last = now;
        } else {
            self.uncertain = true;
            self.slots.fill(None);
        }
    }

    pub(super) fn reliable(&self) -> bool {
        self.epoch != 0 && !self.uncertain
    }

    pub(super) fn valid(&self, index: usize, generation: u64) -> bool {
        self.reliable()
            && self.slots[index]
                .is_some_and(|grant| grant.generation == generation && self.last < grant.deadline)
    }

    fn select(&mut self, index: usize, generation: u64) -> Outcome<()> {
        let deadline = self
            .last
            .checked_add(GRANT_LIFETIME)
            .ok_or("subscription clock overflow")?;
        let slot = self
            .slots
            .get_mut(index)
            .ok_or("invalid subscription slot")?;
        if slot.is_some_and(|grant| grant.generation >= generation) {
            return Err("subscription generation already granted".into());
        }
        *slot = Some(Grant {
            generation,
            deadline,
        });
        Ok(())
    }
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

pub(super) fn sample_grants(a: &Authority, s: &mut State) {
    if s.ms147() {
        s.subscription_grants.sample(a.epoch, grant_time());
    }
}

pub(super) async fn request(a: &Authority, s: &mut State, cmd: &str) -> Outcome<Value> {
    request_with_clock(a, s, cmd, grant_time).await
}

pub(super) async fn request_with_clock(
    a: &Authority,
    s: &mut State,
    cmd: &str,
    mut clock: impl FnMut() -> Outcome<Duration>,
) -> Outcome<Value> {
    a.check()?;
    let immutable = s.ms147() && cmd.starts_with("sub ");
    if immutable {
        s.subscription_grants.sample(a.epoch, clock());
    }
    let (result, changed) = s.delivery_request_at(cmd, now()?, immutable)?;
    if changed {
        if !a.admit_ms147_control()? {
            return Err("MS-147 recovery version reserve".into());
        }
        bounded("delivery admission", barrier(a)).await?;
        s.begin_delivery()?;
        let (batch, rows, head_bytes, put_bytes) = s.control_batch_measured()?;
        bounded(
            "delivery commit",
            a.commit(batch, BatchKind::Delivery, rows),
        )
        .await?;
        a.record_control_bytes(head_bytes, put_bytes)?;
    }
    a.check()?;
    if serde_json::to_vec(&result)?.len() > 8192 {
        return Err("delivery frame capacity".into());
    }
    if immutable && result["status"] == "registered" {
        let index = cmd
            .split(' ')
            .nth(1)
            .ok_or("missing subscription slot")?
            .parse::<usize>()?;
        let generation = result["generation"]
            .as_u64()
            .ok_or("missing subscription generation")?;
        if changed {
            s.subscription_grants.select(index, generation)?;
        }
        s.subscription_grants.sample(a.epoch, clock());
        if !s.subscription_grants.valid(index, generation) {
            let (expired, changed) = s.delivery_request_at(cmd, now()?, true)?;
            if changed || expired["error"] != "RS_CURSOR_EXPIRED" {
                return Err("inconsistent subscription expiry".into());
            }
            return Ok(expired);
        }
    }
    if !immutable && result.get("token").is_some() {
        let release = now()?;
        if !s.check_release(cmd, release)? {
            // Re-evaluate only the same read or exact registration retry, now expired.
            let (expired, changed) = s.delivery_request_at(cmd, release, false)?;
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
            + ONLINE_HEAD + ONLINE_HEAD / 2 // failed unsigned head and delivery record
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

/// Ready acknowledgements stay private and unconfirmed until an ordinary
/// grant pays for them. A crash loses only the hint. The client retries.
#[derive(Default)]
pub(super) struct Turns {
    // A crash can lose a pending Ack or its durable reply. Carry the possible
    // obligation through lag 0..2, never across a new registration.
    recovered: [Option<u64>; 3],
    ready: [Option<String>; 3],
    grace: [Option<Instant>; 3],
    graced: [Option<u64>; 3],
}

fn ack_identity(cmd: &str) -> Outcome<(usize, u64)> {
    let mut fields = cmd.split(' ');
    if fields.next() != Some("sub") {
        return Err("invalid acknowledgement command".into());
    }
    let index = fields
        .next()
        .and_then(|slot| slot.parse::<usize>().ok())
        .ok_or("invalid acknowledgement slot")?;
    fields.next().ok_or("invalid acknowledgement generation")?;
    let request_id = fields
        .next()
        .and_then(|request| request.parse::<u64>().ok())
        .ok_or("invalid acknowledgement request")?;
    if fields.next() != Some("ack") {
        return Err("invalid acknowledgement command".into());
    }
    Ok((index, request_id))
}

impl Turns {
    pub(super) fn on_ready(s: &State) -> Self {
        let mut turns = Self::default();
        if s.ms147() {
            turns.recovered = s.live_generations();
        }
        turns
    }

    fn awaiting_retry(&self, s: &State, index: usize) -> bool {
        self.recovered[index].is_some() && self.recovered[index] == s.live_generations()[index]
    }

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
        if s.ms147() && cmd.ends_with(" register") && self.ready.iter().any(Option::is_some) {
            self.settle(a, s).await?;
        }
        let revision = s.delivery_revision();
        let started = Instant::now();
        let result = request(a, s, cmd).await?;
        if s.delivery_revision() != revision {
            self.exclude_blocking_turn(started, Instant::now())?;
        }
        if result["status"] == "acked" && (!s.ms147() || s.delivery_revision() != revision) {
            let (index, request_id) = ack_identity(cmd)?;
            self.acknowledged(s, index, request_id, Instant::now(), now()?)?;
        }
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

    pub(super) async fn settle(&mut self, a: &Authority, s: &mut State) -> Outcome<bool> {
        if s.pending() {
            return Ok(false);
        }
        let mut acknowledged = [false; 3];
        let blocked = (s.ms147() && self.ready.iter().any(Option::is_some)).then(Instant::now);
        for index in 0..self.ready.len() {
            if let Some(ack) = self.ready[index].take() {
                let revision = s.delivery_revision();
                let result = request(a, s, &ack).await?;
                if result["status"] == "acked" {
                    let (ack_slot, request_id) = ack_identity(&ack)?;
                    if ack_slot != index {
                        return Err("invalid acknowledgement slot".into());
                    }
                    if !s.ms147() || revision != s.delivery_revision() {
                        acknowledged[index] = self.observe_ack(s, index, request_id, now()?)?;
                    }
                } else if result["error"].is_null() {
                    return Err("unresolved delivery control".into());
                }
            }
        }
        if let Some(start) = blocked {
            self.exclude_blocking_turn(start, Instant::now())?;
        }
        // Pending resolution can itself publish a terminal batch. Only an
        // ordinary checkpoint can make the retry window serviceable.
        if self.recovered.iter().any(Option::is_some) {
            let mut checkpoint = false;
            let ms = now()?;
            for (i, arm) in acknowledged.iter_mut().enumerate() {
                if !self.awaiting_retry(s, i) {
                    self.recovered[i] = None;
                } else {
                    let lag_three = s.lag_three(i, ms)?;
                    if lag_three || s.sealed_retirement_due(i, ms) {
                        self.recovered[i] = None;
                        *arm = true;
                        checkpoint |= lag_three;
                    }
                }
            }
            if checkpoint {
                let start = Instant::now();
                bounded("cold acknowledgement admission", barrier(a)).await?;
                self.exclude_blocking_turn(start, Instant::now())?;
            }
        }
        // Another durable acknowledgement may block this owner for longer than
        // the response window. No subscriber can pull until all writes return.
        self.start_grace(acknowledged, Instant::now())?;
        Ok(acknowledged.contains(&true))
    }

    // Only serviceable time counts toward the response opportunity. Lease
    // expiry and the hard lifetime still run during another slot's write.
    pub(super) fn exclude_blocking_turn(&mut self, start: Instant, end: Instant) -> Outcome<()> {
        for until in self.grace.iter_mut().flatten() {
            if *until > start {
                *until = end
                    .checked_add(*until - start)
                    .ok_or("delivery clock overflow")?;
            }
        }
        Ok(())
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

    fn observe_ack(&mut self, s: &State, index: usize, request_id: u64, ms: u64) -> Outcome<bool> {
        let graced = self
            .graced
            .get_mut(index)
            .ok_or("bad acknowledgement slot")?;
        self.recovered[index] = None;
        let newly_seen = *graced != Some(request_id);
        *graced = Some(request_id);
        if newly_seen {
            s.lag_three(index, ms)
        } else {
            Ok(false)
        }
    }

    pub(super) fn acknowledged(
        &mut self,
        s: &State,
        index: usize,
        request_id: u64,
        at: Instant,
        ms: u64,
    ) -> Outcome<()> {
        if self.observe_ack(s, index, request_id, ms)? {
            let mut acknowledged = [false; 3];
            acknowledged[index] = true;
            self.start_grace(acknowledged, at)?;
        } else if !s.lag_three(index, ms)? {
            self.grace[index] = None;
        }
        Ok(())
    }

    pub(super) fn protecting_retirement(&self, s: &State, at: Instant) -> bool {
        self.responding(at)
            || s.target_sealed() && (0..self.recovered.len()).any(|i| self.awaiting_retry(s, i))
    }

    pub(super) fn responding(&self, at: Instant) -> bool {
        self.grace.iter().flatten().any(|until| at < *until)
    }

    pub(super) fn input_allowed(&mut self, s: &State, at: Instant, ms: u64) -> Outcome<bool> {
        for (index, until) in self.grace.iter_mut().enumerate() {
            if until.is_some_and(|t| at < t)
                && (s.lag_three(index, ms)? || s.sealed_retirement_due(index, ms))
            {
                return Ok(false);
            }
            *until = None;
        }
        Ok(true)
    }

    pub(super) async fn before_input(&mut self, a: &Authority, s: &mut State) -> Outcome<bool> {
        if !s.delivering() {
            return Ok(true);
        }
        if s.pending() {
            for (index, held) in self.ready.iter().enumerate() {
                if (held.is_some() || self.awaiting_retry(s, index))
                    && s.lag_three(index, now()?)?
                {
                    online::cancel(a, s, super::state::lifecycle::Reason::Capacity).await?;
                    break;
                }
            }
        }
        let armed = self.settle(a, s).await?;
        self.after_settle(s, armed, Instant::now())
    }

    pub(super) fn after_settle(&mut self, s: &State, armed: bool, at: Instant) -> Outcome<bool> {
        // Settlement can create grace after the inbox poll. Even if we
        // resume past its deadline, poll once more before crossing it.
        if armed && s.ms147() {
            return Ok(false);
        }
        self.input_allowed(s, at, now()?)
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
    // A second slot's 2.1s renewal starts with 100ms remaining.
    turns.exclude_blocking_turn(
        last + Duration::from_millis(1900),
        last + Duration::from_secs(4),
    )?;
    assert!(turns.responding(last + Duration::from_millis(4099)));
    assert!(!turns.responding(last + Duration::from_millis(4100)));
    turns.exclude_blocking_turn(
        last + Duration::from_millis(4100),
        last + Duration::from_secs(7),
    )?;
    assert!(!turns.responding(last + Duration::from_secs(7)));
    Ok(())
}

#[cfg(test)]
pub(super) fn test_view_target() {
    TARGET.set(Target::View).unwrap();
}

#[test]
fn immutable_grant_clock_loss_is_sticky_within_incarnation() -> Outcome<()> {
    let mut grants = Grants::default();
    let sample = |seconds| Ok(Duration::from_secs(seconds));
    grants.sample(1, sample(50));
    grants.select(0, 7)?;
    assert!(grants.valid(0, 7));
    grants.sample(1, sample(110));
    assert!(!grants.valid(0, 7));

    // A healthy value after a regression or failure cannot resume access.
    for bad in [sample(109), Err("lost elapsed clock".into())] {
        grants.sample(1, bad);
        grants.sample(1, sample(200));
        assert!(!grants.reliable());
        assert!(!grants.valid(0, 7));
    }
    for (epoch, now) in [(2, 0), (3, 1_000_000)] {
        grants.sample(epoch, sample(now));
        assert!(grants.reliable());
        assert!(!grants.valid(0, 7));
    }
    Ok(())
}
