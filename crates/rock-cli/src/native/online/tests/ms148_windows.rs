//! Stock SlateDB on one in-memory object store. No HTTP or PostgreSQL.
use super::*;
use crate::native::online;
use slatedb::{SstReader, ValueDeletable, WalReader};
use std::{collections::BTreeSet, time::Instant};

#[path = "ms148_store.rs"]
mod meter;
use meter::Store;

#[path = "ms148_acks.rs"]
mod acks;

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[path = "ms153a0.rs"]
mod ms153a0;

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[path = "ms153a1.rs"]
mod ms153a1;

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[path = "ms153a2.rs"]
mod ms153a2;

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[path = "ms153a_preventive.rs"]
mod ms153a_preventive;

#[tokio::test]
#[ignore = "MS-148 preregistered component history"]
async fn ms148_windows() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms148_windows")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("windows");
                for name in ["MS148_ROWS", "MS148_ARM", "MS148_SERVICE"] {
                    cmd.env(name, std::env::var(name)?);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                // Return through with_ms147_env so a failed witness also cleans up.
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("window child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    assert!(std::env::var_os("ROCKSTREAM_NATIVE_FAULT").is_none());
    let n = std::env::var("MS148_ROWS")?.parse()?;
    let mode = std::env::var("MS148_SERVICE")?;
    let arm = std::env::var("MS148_ARM")?;
    assert!(matches!(arm.as_str(), "ordinary" | "lifecycle"));
    match mode.as_str() {
        "uninterrupted" | "resume-limit" | "supervised" | "preflight" => (),
        "replay1" | "replay3" => assert!(arm == "ordinary" && n == 1024),
        "replay-check" | "replay-check3" => assert_eq!(arm, "ordinary"),
        _ => panic!("unsupported history"),
    }
    assert!(matches!(n, 32 | 256 | 1024));
    let mut run = Run {
        n,
        store: Arc::new(Store::default()),
        start: Instant::now(),
        seq: 0,
        handles: 0,
        failed_at_open: [0, 0],
        charged: BTreeSet::new(),
        left: 8192,
        cut: 1,
        generation: 0,
        client: Client::default(),
        episodes: 0,
        window: 1,
        debits: 0,
        events: 0,
        trace_bytes: 0,
    };
    run.log("start", json!({"n":n,"mode":mode,"arm":arm}));
    let store = run.store.clone();
    let result = tokio::time::timeout(
        Duration::from_secs(
            if matches!(
                mode.as_str(),
                "preflight" | "replay-check" | "replay-check3"
            ) {
                120
            } else {
                5400
            },
        ),
        MEMORY.scope(
            store.clone(),
            Box::pin(run.history(arm == "lifecycle", &mode)),
        ),
    )
    .await?;
    run.log(
        "final",
        json!({"result":result.as_ref().map_err(ToString::to_string),"stats":store.stats()}),
    );
    result?;
    Ok(())
}

struct Run {
    n: usize,
    store: Arc<Store>,
    start: Instant,
    seq: u64,
    handles: usize,
    failed_at_open: [u64; 2],
    charged: BTreeSet<(u64, Vec<u8>)>,
    left: usize,
    cut: u64,
    generation: u64,
    client: Client,
    episodes: usize,
    window: usize,
    debits: usize,
    events: usize,
    trace_bytes: usize,
}

// Sample confirmed before inventory and dispatched afterwards, just like the
// grant. Count concurrent PUTs conservatively even when they became visible.
#[derive(serde::Serialize)]
struct Exposure {
    size: [u64; 2],
    confirmed: [u64; 2],
    dispatched: [u64; 2],
    effective: [u64; 2],
}

impl Exposure {
    fn new(size: (usize, u64), before: &Value, after: &Value) -> Outcome<Self> {
        let confirmed: [u64; 2] = serde_json::from_value(before["budget"]["confirmed"].clone())?;
        let dispatched: [u64; 2] = serde_json::from_value(after["budget"]["dispatched"].clone())?;
        let size = [u64::try_from(size.0)?, size.1];
        let effective = std::array::from_fn(|i| {
            size[i]
                .checked_add(dispatched[i].checked_sub(confirmed[i]).unwrap())
                .unwrap()
        });
        Ok(Self {
            size,
            confirmed,
            dispatched,
            effective,
        })
    }

    fn pressure(&self) -> bool {
        self.effective[0] >= 384 || self.effective[1] >= 80 << 20
    }

    fn prebuild(&self, preflight: bool) -> bool {
        self.effective[0] > if preflight { 18 } else { 60 } || self.effective[1] >= 28 << 20
    }

    fn settled(&self) -> bool {
        self.effective[0] <= 64 && self.effective[1] <= 8 << 20
    }
}

struct Writer {
    a: Authority,
    s: State,
    e: Engine<'static>,
    maintenance: db::Maintenance,
    monitored: Instant,
    monitor_failed: bool,
    turns: subscription::Turns,
}

impl Writer {
    async fn ready(a: Authority, s: State, e: Engine<'static>) -> Outcome<Self> {
        assert!(!s.pending());
        a.check_ms147_sequence(recovery_tail::ms147_data_rows())?;
        bounded("initial WAL admission", a.admit()).await?;
        let turns = subscription::Turns::on_ready(&s);
        Ok(Self {
            a,
            s,
            e,
            turns,
            maintenance: Default::default(),
            monitored: Instant::now(),
            monitor_failed: false,
        })
    }
}

// Cut 1 is the seed. Pair 16 moves order 101 to customer 2 and back.
fn orders(cut: u64) -> [(i64, i64, i64); 3] {
    [
        (
            101,
            if cut.is_multiple_of(32) { 2 } else { 1 },
            if cut.is_multiple_of(2) { 300 } else { 200 },
        ),
        (102, 1, 2000),
        (103, 2, 700),
    ]
}
fn changing(cut: u64) -> Row {
    let (id, customer, cents) = orders(cut)[0];
    Row::O(id, customer, cents)
}

fn sales_rows(cut: u64) -> Vec<(&'static str, i64, String)> {
    [(1, "North"), (2, "South")]
        .into_iter()
        .map(|(id, r)| {
            let cents: Vec<_> = orders(cut)
                .into_iter()
                .filter_map(|(_, c, x)| (c == id).then_some(x))
                .collect();
            (
                r,
                i64::try_from(cents.len()).unwrap(),
                cents.iter().sum::<i64>().to_string(),
            )
        })
        .collect()
}

#[derive(Default)]
struct Client {
    generation: u64,
    request: u64,
    registered: Option<Instant>,
    token: String,
    binding: String,
}

enum Update {
    Complete,
    AckPressure { prior_token: String },
}

fn source_images(n: usize, cut: u64) -> impl Iterator<Item = Row> {
    let n = i64::try_from(n).unwrap();
    [Row::C(1, "North".into()), Row::C(2, "South".into())]
        .into_iter()
        .chain((9..9 + n - 5).map(|id| Row::C(id, format!("R{id:031}"))))
        .chain(orders(cut).map(|(id, c, x)| Row::O(id, c, x)))
}

fn check_ms148_lineage(s: &State, n: usize, cut: u64, expected_seq: Option<u64>) -> Value {
    let receipt = if cut == 1 {
        json!([1, 0, []])
    } else {
        json!([cut, cut, [upd(changing(cut - 1), changing(cut))]])
    };
    let lineage = s.lineage();
    let seq = expected_seq.unwrap_or_else(|| lineage["sequence"].as_u64().unwrap());
    assert!(seq >= 1, "lineage sequence must be >= 1, got {seq}");
    assert_eq!(
        lineage,
        json!({
            "source":SOURCE,"mapping":1,"sequence":seq,"cut":cut,"floor":cut,
            "receipt":receipt,"images":source_images(n, cut).collect::<Vec<_>>(),
            "gap":null,"gaps":[],"orders_source":SOURCE,"r3_source":SOURCE,
        })
    );
    lineage
}

fn check_ms148_state(s: &State, n: usize, cut: u64, generation: u64) -> Value {
    let mut observed = json!({});
    assert_eq!(s.cut, SourceEnd(cut));
    assert_eq!(s.source_rows(), n);
    let sales = sales_rows(cut);
    let counts: Vec<_> = sales.iter().map(|(r, n, _)| (r, n)).collect();
    let sums: Vec<_> = sales.iter().map(|(r, _, x)| (r, x)).collect();
    let paired = orders(cut).map(|(id, _, x)| (id, x, x));
    for (query, rows) in [
        ("sales", json!(sales)),
        ("orders", json!(paired)),
        ("r2", json!(counts)),
        ("r3", json!(sums)),
        ("r4", json!(counts)),
        ("r5", json!(sums)),
    ] {
        let result = s.read(query);
        assert_eq!(result["source"], SOURCE, "{query}");
        assert_eq!(result["status"], "active");
        assert_eq!(result["cut"], cut);
        assert_eq!(result["rows"], rows, "{query}");
        observed[query] = result;
    }
    let view = s.read("view");
    if generation == 0 {
        assert_eq!(view, json!({"error":"absent"}));
    } else {
        assert_eq!(view["generation"], generation);
        assert_eq!(view["cut"], cut);
        assert_eq!(view["rows"], json!([[["North"], 1], [["South"], 1]]));
    }
    observed["view"] = view;
    observed
}

impl Run {
    fn log(&mut self, event: &str, data: Value) {
        self.events += 1;
        let line = json!({
            "i":self.events, "us":self.start.elapsed().as_micros(), "event":event,
            "cut":self.cut, "seq":self.seq, "left":self.left, "window":self.window,
            "debits":self.debits, "episode":self.episodes, "data":data,
        })
        .to_string();
        self.trace_bytes += line.len() + 1;
        assert!(self.events <= 100_000 && self.trace_bytes <= 64 << 20);
        eprintln!("{line}");
    }

    fn exposure(&self, w: &Writer) -> Outcome<Exposure> {
        let before = w.a.ms148_telemetry(&w.s)?;
        Exposure::new(self.store.size(), &before, &w.a.ms148_telemetry(&w.s)?)
    }

    fn images(&self) -> impl Iterator<Item = Row> {
        source_images(self.n, self.cut)
    }

    fn lineage(&self, s: &State) -> Value {
        check_ms148_lineage(s, self.n, self.cut, Some(self.cut))
    }

    fn check(&self, s: &State) -> Value {
        check_ms148_state(s, self.n, self.cut, self.generation)
    }

    // Count physical keys at the committed sequence, independently of State::wal_rows.
    async fn write(&mut self, a: &Authority, kind: &str) -> Outcome<()> {
        let file = WalReader::new(MS147_PATH, self.store.inner.clone())
            .list(..)
            .await?
            .pop()
            .ok_or("missing WAL")?;
        let mut iter = file.iterator().await?;
        let mut keys = BTreeSet::new();
        let mut classes = BTreeMap::new();
        self.seq += 1;
        assert_eq!(a.db.snapshot()?.seq(), self.seq);
        while let Some(row) = iter.next().await? {
            assert_eq!(row.seq, self.seq);
            let class = match (&row.key[..], row.value) {
                (b"owner", ValueDeletable::Value(_)) => "owner",
                (b"0head", ValueDeletable::Value(_)) => "head",
                (b"catalog", ValueDeletable::Value(_)) => "catalog",
                ([b'B', ..], ValueDeletable::Tombstone) => "retire",
                ([b'B', ..], ValueDeletable::Value(_)) => "build",
                ([b'O', ..], ValueDeletable::Value(_)) => "order",
                ([b'C', ..], ValueDeletable::Value(_)) => "customer",
                ([b'S', ..], ValueDeletable::Value(_)) => "sales",
                ([b'P', ..], ValueDeletable::Value(_)) => "paired",
                _ => return Err("unexpected WAL row".into()),
            };
            if class != "owner" {
                assert!(
                    self.charged.len() < 8192 && self.charged.insert((row.seq, row.key.to_vec()))
                );
            }
            assert!(keys.insert(row.key) && keys.len() <= 1185);
            *classes.entry(class).or_insert(0usize) += 1;
        }
        let rows = keys.len() - classes.get("owner").copied().unwrap_or(0);
        assert_eq!(
            classes.contains_key("owner"),
            matches!(kind, "seed" | "owner")
        );
        assert_eq!(classes.contains_key("head"), kind != "owner");
        match kind {
            "seed" => assert_eq!(rows, self.n + 7),
            "owner" => assert_eq!(rows, 0),
            "data" => {
                assert_eq!((classes["order"], classes["paired"]), (1, 1));
                assert_eq!(
                    classes["sales"],
                    if self.cut.is_multiple_of(32) || (self.cut - 1).is_multiple_of(32) {
                        2
                    } else {
                        1
                    }
                );
                assert_eq!(rows, 3 + classes["sales"]);
                self.debits += rows;
            }
            "build" => assert_eq!((classes["build"], rows), (self.n, self.n + 1)),
            "activate" | "cancel" => assert_eq!((classes["retire"], rows), (self.n, self.n + 1)),
            _ => assert_eq!(rows, 1),
        }
        self.left = self.left.checked_sub(rows).ok_or("version overdraft")?;
        assert_eq!(self.left + self.charged.len(), 8192);
        assert_eq!(self.left, a.ms148_ledger().remaining());
        self.log(
            kind,
            json!({
                "wal":file.id,"charges":classes,"epoch":a.epoch,"store":self.store.size(),
                "keys":keys.iter().map(|key|&key[..]).collect::<Vec<_>>(),
            }),
        );
        Ok(())
    }

    async fn request(&mut self, w: &mut Writer, action: &str) -> Outcome<Value> {
        let request = self
            .client
            .request
            .checked_add(1)
            .ok_or("client request overflow")?;
        let mut cmd = format!("sub 0 {} {} {action}", self.client.generation, request);
        if action == "ack" {
            cmd.push(' ');
            cmd.push_str(&self.client.token);
        }
        let result = w.turns.handle(&w.a, &mut w.s, &cmd).await?;
        assert!(result.get("error").is_none(), "{action}: {result}");
        self.write(
            &w.a,
            if action == "cancel" {
                "unsubscribe"
            } else {
                action
            },
        )
        .await?;
        self.client.request = request;
        Ok(result)
    }

    async fn register(&mut self, w: &mut Writer) -> Outcome<()> {
        let old = self.client.generation;
        if old == 0 {
            assert_eq!(
                subscription::request(&w.a, &mut w.s, "grant 0 1 1").await?["status"],
                "granted"
            );
            self.write(&w.a, "grant").await?;
        } else {
            assert_eq!(self.request(w, "cancel").await?["status"], "cancelled");
        }
        self.client.registered = Some(Instant::now());
        let frame = self.request(w, "register").await?;
        assert_eq!(frame["status"], "registered");
        self.client.generation += 1;
        assert_eq!(frame["generation"], self.client.generation);
        assert_eq!(
            subscription::request(&w.a, &mut w.s, &format!("sub 0 {old} 0 status")).await?["error"],
            "invalid identity"
        );
        self.client.token = frame["token"].as_str().unwrap().to_owned();
        let binding = frame["binding"].as_str().unwrap();
        let tag = binding.strip_prefix("v1.sales.").unwrap();
        assert!(tag.len() == 64 && tag.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(binding, self.client.binding);
        self.client.binding = binding.to_owned();
        self.pull(w, true).await?;
        assert_eq!(self.request(w, "ack").await?["status"], "acked");
        self.log(
            "client",
            json!({"stale":old,"generation":self.client.generation,"request":self.client.request}),
        );
        Ok(())
    }

    async fn pull(&mut self, w: &mut Writer, snapshot: bool) -> Outcome<()> {
        let mut expected = BTreeMap::new();
        if !snapshot {
            for row in sales_rows(self.cut - 1) {
                expected.insert(row, -1);
            }
        }
        for row in sales_rows(self.cut) {
            *expected.entry(row).or_default() += 1;
        }
        let expected: Vec<_> = expected
            .into_iter()
            .filter_map(|((r, n, x), weight)| (weight != 0).then_some((r, n, x, weight)))
            .collect();
        let mut frames = Vec::with_capacity(3);
        for (ordinal, kind) in ["begin", "rows", "end"].into_iter().enumerate() {
            let cmd = format!(
                "sub 0 {} 0 pull {}",
                self.client.generation, self.client.token
            );
            let mut frame = w.turns.handle(&w.a, &mut w.s, &cmd).await?;
            assert_eq!(frame["binding"], self.client.binding);
            assert_eq!(frame["member"], json!((ordinal == 1).then_some("sales")));
            assert_eq!(frame["last"], ordinal == 1);
            assert_eq!(frame["kind"], kind, "cut {}", self.cut);
            assert_eq!(frame["ordinal"], ordinal);
            assert_eq!(frame["snapshot"], snapshot);
            assert_eq!(frame["cut"], self.cut);
            assert_eq!(frame["sequence"], self.cut);
            assert_eq!(frame["xid"], if self.cut == 1 { 0 } else { self.cut });
            assert_eq!(
                frame["rows"],
                if ordinal == 1 {
                    json!(expected)
                } else {
                    json!([])
                }
            );
            self.client.token = frame["token"].as_str().unwrap().to_owned();
            frame.as_object_mut().unwrap().remove("token");
            frames.push(frame);
        }
        self.log(
            "delivery",
            json!({"generation":self.client.generation,
            "binding":self.client.binding,"frames":frames}),
        );
        Ok(())
    }

    async fn update(
        &mut self,
        w: &mut Writer,
        offered: Instant,
        loss_target: Option<usize>,
    ) -> Outcome<Update> {
        let start = Instant::now();
        if w.monitored.elapsed() >= Duration::from_secs(1) && !w.turns.responding(Instant::now()) {
            if let Err(err) = bounded("maintenance", w.a.monitor(&mut w.maintenance)).await {
                // Refresh can refuse the offer before its ordinary admission check.
                w.monitor_failed = true;
                self.log(
                    "monitor_failed",
                    json!({"error":err.to_string(),"stats":self.store.stats()}),
                );
                return Err(err);
            }
            w.monitored = Instant::now();
            self.log(
                "monitor",
                json!({"size":self.store.size(),"stats":self.store.stats()}),
            );
        }
        w.turns.settle(&w.a, &mut w.s).await?;
        assert!(w.turns.before_input(&w.a, &mut w.s).await?);
        if !w.a.admit_ms147_ordinary_data()? {
            return Err("MS-147 recovery version reserve".into());
        }
        bounded("source admission", subscription::barrier(&w.a)).await?;
        let next = self.cut + 1;
        let input = tx(next, vec![upd(changing(self.cut), changing(next))]);
        let batch = w.s.apply_bound(&mut w.e, &input, SOURCE, 1)?;
        bounded(
            "authority.commit",
            w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows()),
        )
        .await?;
        // Keep the crossing WAL durable but uncheckpointed on the loss arm.
        // Reconcile this prediction against the physical charge below.
        let interrupt = loss_target.is_some_and(|limit| self.debits + w.s.wal_rows() >= limit);
        if !interrupt {
            bounded("source checkpoint", checkpoint(&w.a.db)).await?;
        }
        let publish = start.elapsed();
        self.cut = next;
        self.write(&w.a, "data").await?;
        assert_eq!(
            interrupt,
            loss_target.is_some_and(|limit| self.debits >= limit)
        );
        let observed = self.check(&w.s);
        let mut update = Update::Complete;
        if self.client.registered.is_some() {
            let prior_token = self.client.token.clone();
            self.pull(w, false).await?;
            let revision = w.s.delivery_revision();
            match self.request(w, "ack").await {
                Ok(reply) => assert_eq!(reply["status"], "acked"),
                Err(err) if err.to_string() == "storage pressure" => {
                    // The slot changed only in memory. Never use it as proof of an Ack.
                    assert_eq!(w.s.delivery_revision(), revision.checked_add(1).unwrap());
                    update = Update::AckPressure { prior_token };
                }
                Err(err) => return Err(err),
            }
        }
        let mut record = json!({
            "offered_us":offered.duration_since(self.start).as_micros(),
            "blocked_us":start.duration_since(offered).as_micros(),
            "generation":self.generation, "results":observed,
            "publish_us":publish.as_micros(),"elapsed_us":start.elapsed().as_micros(),
            "kernel":[w.e.sales.last_work(),w.e.filtered.as_ref().unwrap().last_work()],
            "client":self.client.generation,"request":self.client.request,
        });
        if matches!(update, Update::AckPressure { .. }) {
            record["request"] = json!(self.client.request.checked_add(1).unwrap());
            self.refusal(w, "ack", next, "storage pressure", record)
                .await?;
        } else {
            record["telemetry"] = w.a.ms148_telemetry(&w.s)?;
            self.log("complete", record);
        }
        Ok(update)
    }

    async fn refusal(
        &mut self,
        w: &Writer,
        action: &str,
        offered: u64,
        error: &str,
        mut record: Value,
    ) -> Outcome<()> {
        assert_eq!(w.a.db.snapshot()?.seq(), self.seq);
        assert_eq!(w.a.ms148_ledger().remaining(), self.left);
        let last = WalReader::new(MS147_PATH, self.store.inner.clone())
            .list(..)
            .await?
            .pop()
            .ok_or("missing WAL")?;
        let observation = self.exposure(w)?;
        record["observation"] = json!(observation);
        record["wal"] = json!(last.id);
        record["action"] = json!(action);
        record["offered"] = json!(offered);
        record["error"] = json!(error);
        record["telemetry"] = w.a.ms148_telemetry(&w.s)?;
        self.log("refused", record);
        if error == "storage pressure" {
            assert!(observation.effective[0] >= 1536 || observation.effective[1] >= 160 << 20);
        }
        Ok(())
    }

    async fn block(&mut self, w: &mut Writer, phase: usize) -> Outcome<()> {
        let mut op = u64::try_from((self.window - 1) * 4 + phase + 1)?;
        if phase == 2 {
            let drop = Control::Drop(op, self.generation, w.s.cut);
            assert_eq!(command(&w.a, &mut w.s, drop).await?["status"], "dropped");
            self.generation = 0;
            self.write(&w.a, "drop").await?;
            self.check(&w.s);
            op += 1;
        }
        let start = Instant::now();
        let begin = Control::Build(op, self.generation, w.s.cut);
        if command(&w.a, &mut w.s, begin).await?["status"] == "rejected" {
            assert!(!w.s.pending());
            return Err("build admission".into());
        }
        self.write(&w.a, "build").await?;
        assert_eq!(count_live_b_keys(&w.a.db).await?, self.n);
        let activate = Control::Activate(op, w.s.cut);
        if phase == 1 {
            assert_eq!(
                command(&w.a, &mut w.s, Control::Cancel(op)).await?["reason"],
                "operator"
            );
            self.write(&w.a, "cancel").await?;
            assert_eq!(
                command(&w.a, &mut w.s, activate).await?["status"],
                "rejected"
            );
        } else {
            for _ in 0..36 {
                if !w.s.needs_step() {
                    break;
                }
                online::tick(&w.a, &mut w.s).await?;
            }
            assert_eq!(w.s.status()["status"], "verified");
            assert_eq!(command(&w.a, &mut w.s, activate).await?["status"], "active");
            self.generation = op;
            self.write(&w.a, "activate").await?;
        }
        assert!(start.elapsed() < Duration::from_secs(20));
        assert!(!w.s.pending());
        assert_eq!(count_live_b_keys(&w.a.db).await?, 0);
        self.check(&w.s);
        self.log("lifecycle",json!({"op":op,"phase":phase,"generation":self.generation,"us":start.elapsed().as_micros()}));
        Ok(())
    }

    async fn inspect_closed(
        &mut self,
        interrupted: bool,
    ) -> Outcome<(recovery_tail::Verified, usize)> {
        // InMemory responds synchronously with no provider-side retries. After close
        // and drop the task-local store must have no surviving engine handles.
        assert_eq!(Arc::strong_count(&self.store), self.handles);
        let store = &self.store.inner;
        let admin = Admin::builder(MS147_PATH, store.clone()).build();
        let head = admin.read_manifest(None).await?.unwrap();
        let (v, left) =
            recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &head, None).await?;
        assert_eq!(v.seq, self.seq);
        assert_eq!(v.files != 0, interrupted);
        assert!(v.files <= 4);
        let reader = SstReader::new(MS147_PATH, store.clone(), None, None);
        let mut selected = BTreeSet::new();
        let mut heads = 0;
        for view in head.all_sst_views() {
            let file = reader.open(view.sst.id.value()).await?;
            for i in 0..file.index().await?.len() {
                for row in file.read_block(i).await? {
                    if row.key != b"owner"[..] {
                        heads += usize::from(row.key == b"0head"[..]);
                        assert!(
                            selected.insert((row.seq, row.key.to_vec())) && selected.len() <= 8192
                        );
                    }
                }
            }
        }
        // The interruption is on ordinary data, beyond the last four-write
        // checkpoint. No fence, owner or overlapping files are expected.
        let mut suffix = Vec::new();
        let wal = WalReader::new(MS147_PATH, store.clone());
        for i in 1..=u64::try_from(v.files)? {
            let id = head.replay_after_wal_id() + i;
            let seq = head.last_l0_seq() + i;
            let mut iter = wal.get(id).iterator().await?;
            let mut keys = Vec::new();
            while let Some(row) = iter.next().await? {
                assert_eq!(row.seq, seq);
                assert!(matches!(row.value, ValueDeletable::Value(_)));
                assert!(keys.len() < 5 && selected.insert((seq, row.key.to_vec())));
                keys.push(row.key.to_vec());
            }
            let expected: Vec<_> = self
                .charged
                .iter()
                .filter(|(s, _)| *s == seq)
                .map(|(_, key)| key.clone())
                .collect();
            assert!(!keys.is_empty() && keys == expected);
            suffix.push((id, seq, keys));
        }
        assert_eq!(head.last_l0_seq() + u64::try_from(v.files)?, self.seq);
        assert!(selected.is_subset(&self.charged));
        assert_eq!(selected.len() + left, 8192);
        assert!(heads <= 128 && self.left <= left);
        self.charged = selected;
        self.log("closed",json!({"selected":self.charged.len(),"heads":heads,"verified":left,
            "survivors":self.charged,"handles":self.handles,"stats":self.store.stats(),
            "manifest":head.id(),"l0":head.l0().len(),"runs":head.compacted().len(),"replay_after":head.replay_after_wal_id(),
            "files":v.files,"suffix":suffix,"epoch":v.epoch,"tail":v.ready_tail,"continuation":format!("{:?}",v.continuation),
            "inventory":self.store.inventory().await?}));
        Ok((v, left))
    }

    async fn close(
        &mut self,
        w: Writer,
        interrupted: bool,
    ) -> Outcome<(recovery_tail::Verified, usize)> {
        let start = Instant::now();
        if interrupted {
            // Component loss model: exclude the writer and join workers without
            // flushing their memtable. Only the object store reaches recovery.
            w.a.check()?;
            bounded("interrupt", async {
                w.a.db
                    .close_with_options(slatedb::config::CloseOptions { flush_type: None })
                    .await?;
                Ok(())
            })
            .await?;
        } else {
            bounded("close", w.a.close()).await?;
        }
        self.log(
            "released",
            json!({
                "us":start.elapsed().as_micros(),"telemetry":w.a.ms148_telemetry(&w.s)?,
                "control":w.a.control_stats(),"stats":self.store.stats(),
            }),
        );
        drop(w);
        self.inspect_closed(interrupted).await
    }

    async fn retry_cut(&mut self, w: &mut Writer) -> Outcome<()> {
        let input = tx(
            self.cut,
            vec![upd(changing(self.cut - 1), changing(self.cut))],
        );
        assert!(w.a.admit_ms147_ordinary_data()?);
        bounded("retry admission", subscription::barrier(&w.a)).await?;
        let batch = w.s.apply_bound(&mut w.e, &input, SOURCE, 1)?;
        assert!(batch.is_empty() && w.s.batch_rows() == 0 && w.s.wal_rows() == 0);
        bounded(
            "retry commit",
            w.a.commit_with_wal_rows(batch, BatchKind::Data, 0, 0),
        )
        .await?;
        assert_eq!(w.a.db.snapshot()?.seq(), self.seq);
        assert_eq!(w.a.ms148_ledger().remaining(), self.left);
        self.log(
            "duplicate",
            json!({"telemetry":w.a.ms148_telemetry(&w.s)?,
            "results":self.check(&w.s),"lineage":self.lineage(&w.s)}),
        );
        Ok(())
    }

    async fn service(&mut self, w: Writer, reason: &str, build: bool) -> Outcome<Writer> {
        self.episodes += 1;
        assert!(self.episodes <= 24);
        let started = Instant::now();
        let offered = if reason == "ack" {
            self.cut
        } else {
            self.cut + 1
        };
        self.log("stop",json!({"reason":reason,"offered":offered,
            "telemetry":w.a.ms148_telemetry(&w.s)?,"stats":self.store.stats(),"engine":w.e.counters.json()}));
        let interrupted = reason == "interruption";
        let (v, mut left) = self.close(w, interrupted).await?;
        if recovery_budget::Budget::continuation_requires_drain(v.continuation, v.ready_tail) {
            let drain_start = Instant::now();
            let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            bounded(
                "drain",
                db::drain(
                    Supervisor::explicit(0, "test", QUERY).dispatch()?,
                    &mut engine,
                    Some(5),
                ),
            )
            .await?;
            // Exclusive drain advances the owner sequence via SST even with zero WAL files.
            self.seq += 1;
            self.log(
                "drain",
                json!({"us":drain_start.elapsed().as_micros(),"work":engine.counters.work_spent()}),
            );
            // A replay flush may coalesce older versions from this WAL suffix.
            // Never attribute disappearance of earlier selected SST rows to it.
            let boundary = v.seq.checked_sub(u64::try_from(v.files)?).unwrap();
            let prefix: Vec<_> = self
                .charged
                .iter()
                .filter(|(seq, _)| *seq <= boundary)
                .cloned()
                .collect();
            let (drained, after) = self.inspect_closed(false).await?;
            assert_eq!(drained.epoch, v.epoch + 1);
            assert!(prefix.iter().all(|row| self.charged.contains(row)));
            left = after;
        }
        self.failed_at_open = self.store.failed();
        let open_start = Instant::now();
        let mut e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
        let a = bounded("open", Box::pin(open(&mut e, false))).await?;
        let storage = open_start.elapsed();
        self.log(
            "opened",
            json!({"us":storage.as_micros(),"work":e.counters.work_spent(),"epoch":a.epoch}),
        );
        assert_eq!(a.ms148_ledger().remaining(), left);
        self.left = left;
        let restore_start = Instant::now();
        let mut s = bounded(
            "State::restore",
            State::restore_overlap_ms146(&a.db, &mut e, 5, FORMAT),
        )
        .await?;
        let restore_us = restore_start.elapsed().as_micros();
        let lineage = self.lineage(&s);
        let results = self.check(&s);
        let work = e.counters.work_spent();
        activate(&a, &mut s, &mut e, work).await?;
        recover(&a, &mut s).await?;
        self.write(&a, "owner").await?;
        let mut w = Writer::ready(a, s, e).await?;
        assert!(w.a.admit_ms147_ordinary_data()? && (!build || w.a.admit_ms147_build(self.n)?));
        if self.client.registered.is_some() && reason != "ack" {
            let cmd = format!(
                "sub 0 {} 0 pull {}",
                self.client.generation, self.client.token
            );
            assert_eq!(
                w.turns.handle(&w.a, &mut w.s, &cmd).await?["status"],
                "current"
            );
        }
        if interrupted {
            assert_eq!(self.check(&w.s), results);
        }
        let ready = open_start.elapsed();
        assert!(ready < Duration::from_secs(20));
        self.log(
            "resumed",
            json!({"work":work,"retry":RETRY,"work_cap":MS147_RECOVERY_WORK,
            "open_us":ready.as_micros(),"restore_us":restore_us,"us":started.elapsed().as_micros(),
            "lineage":lineage,"results":results,"build":build,
            "telemetry":w.a.ms148_telemetry(&w.s)?}),
        );
        if interrupted {
            self.retry_cut(&mut w).await?;
        }
        let exposure = self.exposure(&w)?;
        self.settle(&mut w, "reopen", exposure).await?;
        Ok(w)
    }

    async fn retry_ack(&mut self, w: &mut Writer, prior_token: String) -> Outcome<()> {
        let cmd = format!("sub 0 {} 0 status", self.client.generation);
        let cursor = w.turns.handle(&w.a, &mut w.s, &cmd).await?;
        assert_eq!(
            cursor,
            json!({
                "status":"Tail","generation":self.client.generation,
                "request":self.client.request,"last":self.cut - 1,
            })
        );
        self.log("cursor", cursor);
        // The consumer retains both tokens. Neither participated in reconstruction.
        let refused = std::mem::replace(&mut self.client.token, prior_token);
        self.pull(w, false).await?;
        assert!(self.client.token == refused, "different redelivery");
        assert_eq!(self.request(w, "ack").await?["status"], "acked");
        self.log(
            "retried",
            json!({
                "client":self.client.generation,"request":self.client.request,
                "telemetry":w.a.ms148_telemetry(&w.s)?,
            }),
        );
        Ok(())
    }

    async fn settle(&mut self, w: &mut Writer, reason: &str, observed: Exposure) -> Outcome<()> {
        let start = Instant::now();
        self.log("pause", json!({"reason":reason,"observation":observed}));
        // Quiesce through checkpoint expiry, then run ordinary monitoring at its one-second cadence.
        for pass in 1..=6 {
            tokio::time::sleep(Duration::from_millis(1020)).await;
            bounded("monitor", w.a.monitor(&mut w.maintenance)).await?;
            w.monitored = Instant::now();
            self.log("monitor",json!({"reason":reason,"pass":pass,"size":self.store.size(),"stats":self.store.stats()}));
            if pass >= 3
                && w.a.db.manifest().l0().len() < 4
                && w.a.db.manifest().checkpoints().is_empty()
            {
                break;
            }
        }
        let before = w.a.ms148_telemetry(&w.s)?;
        let refs = w.a.references().await?;
        let size = self.store.size();
        let files = self.store.inventory().await?;
        let eligible = self.store.eligible(&refs).await?;
        let after = w.a.ms148_telemetry(&w.s)?;
        for field in ["dispatched", "confirmed"] {
            assert_eq!(
                before["budget"][field], after["budget"][field],
                "unstable inventory"
            );
        }
        let observation = Exposure::new(size, &before, &after)?;
        let failed = self.store.failed();
        for (i, total) in failed.into_iter().enumerate() {
            assert_eq!(
                observation.dispatched[i] - observation.confirmed[i],
                total.checked_sub(self.failed_at_open[i]).unwrap(),
                "unreconciled PUT exposure"
            );
        }
        let [objects, bytes] = observation.effective;
        self.log(
            "settled",
            json!({"reason":reason,"us":start.elapsed().as_micros(),"observation":observation,"historical":objects<18 && bytes<13<<18,
            "telemetry":after,"failed_at_open":self.failed_at_open,
           "files":files,"eligible":eligible,"stats":self.store.stats(),"refs":refs}),
        );
        assert!(eligible.is_empty() && observation.settled());
        assert!(u64::try_from(self.left)? <= refs["verified_remaining"].as_u64().unwrap());
        Ok(())
    }

    async fn history(&mut self, client: bool, mode: &str) -> Outcome<&'static str> {
        self.handles = Arc::strong_count(&self.store);
        let rows = self.images().map(ins).collect();
        let started = Instant::now();
        let mut w = tokio::time::timeout(Duration::from_secs(20), async {
            let (a, s, e) = fresh(ApplicationQuery::Semi, rows).await?;
            self.write(&a, "seed").await?;
            Writer::ready(a, s, e).await
        })
        .await??;
        let ready = started.elapsed();
        assert!(ready < Duration::from_secs(20));
        self.log(
            "ready",
            json!({"us":ready.as_micros(),"lineage":self.lineage(&w.s),
             "results":self.check(&w.s),"telemetry":w.a.ms148_telemetry(&w.s)?}),
        );
        let preflight = matches!(mode, "preflight" | "replay-check" | "replay-check3");
        let replay = match mode {
            "replay1" => Some(1),
            "replay3" | "replay-check3" => Some(3),
            "replay-check" => Some(2), // reaches Low/896 with a nonempty suffix
            _ => None,
        };
        let resume_limit = mode == "resume-limit";
        let supervised = !resume_limit && mode != "uninterrupted";
        let offsets = if preflight {
            [0, 48, 96]
        } else {
            [0, 2731, 5462]
        };
        let target = if preflight { 128 } else { 8192 };
        let mut phase = 0;
        let mut previous_merge = None;
        let mut previous_deletes = 0;
        let mut end = None;
        let mut offered = Instant::now();
        for _ in 0..30_000 {
            let build = client && phase < 3 && self.debits >= offsets[phase] && end.is_none();
            let telemetry = w.a.ms148_telemetry(&w.s)?;
            let ids = &telemetry["budget"]["spendable"];
            // Include a possible three-control rotation and Drop ahead of Build.
            let controls = 3 + usize::from(phase == 2);
            if supervised
                && (self.left <= 1024
                    || build && self.left < 2 * self.n + 781 + controls
                    || ids["wal"].as_u64().unwrap() < 8
                    || ids["sequence"].as_u64().unwrap() < 135)
            {
                w = self.service(w, "projection", build).await?;
            }
            if supervised {
                let observation = self.exposure(&w)?;
                if observation.pressure() {
                    self.settle(&mut w, "pressure", observation).await?;
                }
            }
            if client
                && self.client.registered.is_none_or(|at| {
                    at.elapsed() >= Duration::from_secs(if preflight { 6 } else { 30 })
                })
            {
                self.register(&mut w).await?;
            }
            if build {
                if supervised {
                    let observation = self.exposure(&w)?;
                    if observation.prebuild(preflight) {
                        self.settle(&mut w, "prebuild", observation).await?;
                    }
                }
                if let Err(err) = self.block(&mut w, phase).await {
                    self.log("refused",json!({"action":"build","error":err.to_string(),"telemetry":w.a.ms148_telemetry(&w.s)?}));
                    if supervised || resume_limit || err.to_string() != "build admission" {
                        return Err(err);
                    }
                    break;
                }
                phase += 1;
            }
            let prior = self.cut;
            let interrupt = replay == Some(self.window);
            match self
                .update(&mut w, offered, interrupt.then_some(target))
                .await
            {
                Ok(Update::Complete) => (),
                Ok(Update::AckPressure { prior_token }) => {
                    if !resume_limit || end.is_some() {
                        return Err("unexpected acknowledgement pressure".into());
                    }
                    w = self.service(w, "ack", false).await?;
                    self.retry_ack(&mut w, prior_token).await?;
                    end = Some(self.cut + 33);
                }
                Err(err) => {
                    if self.cut != prior {
                        return Err(err);
                    }
                    self.refusal(
                        &w,
                        "data",
                        prior + 1,
                        &err.to_string(),
                        json!({
                            "monitor_failed":w.monitor_failed,
                            "offered_us":offered.duration_since(self.start).as_micros()
                        }),
                    )
                    .await?;
                    if supervised
                        || end.is_some()
                        || !matches!(
                            err.to_string().as_str(),
                            "MS-147 recovery version reserve"
                                | "MS-147 sequence identifier reserve"
                                | "MS-147 WAL identifier reserve"
                                | "storage pressure"
                        )
                    {
                        return Err(err);
                    }
                    if !resume_limit {
                        break;
                    }
                    w = self.service(w, "data", false).await?;
                    end = Some(self.cut + 33);
                    // Retry the same offer before any new client rotation.
                    assert!(matches!(
                        self.update(&mut w, offered, None).await?,
                        Update::Complete
                    ));
                }
            }
            offered = Instant::now();
            if let Some(last) = end {
                if self.cut == last {
                    break;
                }
            } else if self.debits >= target {
                assert!(!client || phase == 3);
                if !supervised {
                    return Err("unexpected uninterrupted crossing".into());
                }
                w = self
                    .service(
                        w,
                        if interrupt {
                            "interruption"
                        } else {
                            "crossing"
                        },
                        client && !preflight && self.window < 3,
                    )
                    .await?;
                let merge = w.a.db.manifest().last_compacted_l0_sst_view_id();
                let deletes = self.store.stats()["sst_deletes"].as_u64().unwrap();
                assert!(merge.is_some() && merge != previous_merge && deletes > previous_deletes);
                previous_merge = merge;
                previous_deletes = deletes;
                self.log(
                    "crossing",
                    json!({"merge":merge.map(|id|id.to_string()),"sst_deletes":deletes}),
                );
                if self.window == replay.unwrap_or(if preflight { 1 } else { 3 }) {
                    end = Some(self.cut + if mode == "preflight" { 1 } else { 33 });
                }
                self.window += 1;
                self.debits = 0;
                phase = 0;
            }
        }
        self.check(&w.s);
        self.close(w, false).await?;
        if supervised || resume_limit {
            assert_eq!(end, Some(self.cut));
        }
        Ok(if preflight {
            "preflight"
        } else if replay.is_some() {
            "cold replay"
        } else if supervised {
            "three windows"
        } else {
            "first limit"
        })
    }
}
