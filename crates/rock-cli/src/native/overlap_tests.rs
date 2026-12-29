use super::*;
use crate::w1g_profile;
use serde_json::json;
use slatedb::{Db, object_store::memory::InMemory};
use std::sync::Arc;

#[test]
fn snapshot_capacity_rejects_oversize() {
    assert!(snapshot_fits(&[json!({"rows":[["North", 1]]})]));
    assert!(!snapshot_fits(&[
        json!({"rows":[["x".repeat(MAX_PIN_BYTES)] ]})
    ]));
}

fn transaction(lsn: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: (lsn - 1) as u32,
        lsn: SourceEnd(lsn),
        bytes: 0,
        changes,
    }
}

fn insert(row: Row) -> Change {
    Change {
        note: None,
        old: None,
        new: Some(row),
    }
}

fn update(old: Row, new: Row) -> Change {
    Change {
        note: None,
        old: Some(old),
        new: Some(new),
    }
}

fn engine<'a>(plan: &'a rock_algebra::Plan, schemas: [rock_meta::RelationSchema; 2]) -> Engine<'a> {
    Engine {
        sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(plan, LIMITS).unwrap()),
        schemas,
        counters: counters::Counters::default(),
    }
}

#[test]
fn snapshot_reply_reserves_one_byte_for_the_line_ending() -> Outcome<()> {
    let value = json!("x".repeat(65526));
    assert_eq!(overlap_reply_size(7, &value)?, Some(65535));
    assert_eq!(overlap_reply_size(8, &value)?, None);
    assert_eq!(overlap_reply_size(usize::MAX, &value)?, None);
    Ok(())
}

#[test]
fn single_request_preserves_results_charges_and_pin_ownership() -> Outcome<()> {
    for mode in [1, 2, 5] {
        let (plan, schemas) = w1g_profile()?;
        let mut e = engine(&plan, schemas);
        let mut state = State::new_overlap("a:1".into(), mode);
        let rows = vec![insert(Row::C(1, "North".into())), insert(Row::O(1, 1, 100))];
        let _ = state.apply(&mut e, &transaction(1, rows))?;
        let mut reader = Pin::None;
        let mut single = counters::Counters::default();
        let mut baseline = counters::Counters::default();
        let actual = overlap_snapshot(&mut reader, &state, mode, &mut single)?;
        assert!(matches!(reader, Pin::None));
        let commands = match mode {
            1 => ["sales", "sales", "sales", "sales", "sales", "orders"],
            2 => ["sales", "r2", "sales", "sales", "sales", "orders"],
            _ => ["sales", "r2", "r3", "r4", "r5", "orders"],
        };
        measured_read(&mut reader, &state, "begin", &mut baseline)?;
        let mut expected = Vec::new();
        for cmd in commands {
            expected.push(measured_read(&mut reader, &state, cmd, &mut baseline)?);
        }
        measured_read(&mut reader, &state, "end", &mut baseline)?;
        assert_eq!(actual, Value::Array(expected));
        assert_eq!(single.json(), baseline.json());
        reader.read(&state, "begin");
        let busy = overlap_snapshot(&mut reader, &state, mode, &mut single)?;
        assert_eq!(busy, json!({"error":"already pinned"}));
        assert!(matches!(reader, Pin::Held(..)));
        reader.expire(true);
        let expired = overlap_snapshot(&mut reader, &state, mode, &mut single)?;
        assert_eq!(expired, json!({"error":"expired"}));
        assert!(matches!(reader, Pin::Expired));
    }
    Ok(())
}

#[tokio::test]
async fn negative_boundary_freezes_only_r3_across_restart() -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("negative-overlap", store.clone()).await?;
    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, schemas.clone());
    let mut state = State::new_overlap("a:1".into(), 5);
    let seed = transaction(
        1,
        vec![
            insert(Row::C(1, "North".into())),
            insert(Row::O(1, 1, -5000)),
            insert(Row::O(2, 1, -4999)),
            insert(Row::O(3, 9, -1)),
        ],
    );
    db.write(state.apply(&mut e, &seed)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r3")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("r4")["rows"], json!([]));
    let bad = transaction(2, vec![update(Row::O(2, 1, -4999), Row::O(2, 1, -5000))]);
    db.write(state.apply(&mut e, &bad)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r3"), json!({"error": "quarantined"}));
    let mut reader = Pin::None;
    let reply = overlap_snapshot(&mut reader, &state, 5, &mut e.counters)?;
    assert_eq!(reply, json!({"error":"quarantined"}));
    assert!(matches!(reader, Pin::None));
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("sales")["rows"], json!([["North", 2, "-10000"]]));
    let reversal = transaction(
        3,
        vec![
            update(Row::O(2, 1, -5000), Row::O(2, 1, 1)),
            insert(Row::C(9, "West".into())),
        ],
    );
    db.write(state.apply(&mut e, &reversal)?)
        .await?
        .await_durable()
        .await?;
    db.close().await?;
    let db = Db::open("negative-overlap", store).await?;
    let mut wrong = engine(&plan, schemas.clone());
    assert!(State::restore(&db, &mut wrong).await.is_err());
    assert!(State::restore_overlap(&db, &mut wrong, 2).await.is_err());
    let mut cold = engine(&plan, schemas);
    let mut state = State::restore_overlap(&db, &mut cold, 5).await?;
    assert_eq!(state.read("r3 stale")["cut"], json!(1));
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("r4")["rows"], json!([["North", 1]]));
    let next = transaction(
        4,
        vec![
            update(Row::O(3, 9, -1), Row::O(3, 9, 1)),
            Change {
                note: None,
                old: Some(Row::O(1, 1, -5000)),
                new: None,
            },
        ],
    );
    db.write(state.apply(&mut cold, &next)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r4")["rows"], json!([["North", 1], ["West", 1]]));
    assert_eq!(
        state.read("r5")["rows"],
        json!([["North", "1"], ["West", "1"]])
    );
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    db.close().await?;
    Ok(())
}

#[test]
fn pin_expires_when_r3_newly_quarantines() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, schemas);
    let mut state = State::new_overlap("a:1".into(), 5);
    let seed = transaction(
        1,
        vec![
            insert(Row::C(1, "N".into())),
            insert(Row::O(1, 1, 5000)),
            insert(Row::O(2, 1, 4999)),
        ],
    );
    state.apply(&mut e, &seed)?;
    let mut pin = Pin::None;
    assert_eq!(pin.read(&state, "begin"), json!({"ok": true}));
    let previously_failed = state.r3_failed();
    let overflow = transaction(2, vec![update(Row::O(2, 1, 4999), Row::O(2, 1, 5000))]);
    state.apply(&mut e, &overflow)?;
    pin.expire(!previously_failed && state.r3_failed());
    assert_eq!(pin.read(&state, "r3"), json!({"error": "expired"}));
    assert_eq!(pin.read(&state, "end"), json!({"error": "expired"}));
    assert_eq!(pin.read(&state, "r3"), json!({"error": "quarantined"}));
    assert_eq!(
        pin.read(&state, "sales")["rows"],
        json!([["N", 2, "10000"]])
    );
    Ok(())
}

#[test]
fn delayed_pinned_reply_keeps_its_cut_after_pin_expiry() -> Outcome<()> {
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream,
    };

    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, schemas);
    let mut state = State::new_overlap("a:1".into(), 5);
    state.apply(
        &mut e,
        &transaction(
            1,
            vec![
                insert(Row::C(1, "N".into())),
                insert(Row::O(1, 1, 5000)),
                insert(Row::O(2, 1, 4999)),
            ],
        ),
    )?;

    let mut pin = Pin::None;
    assert_eq!(pin.read(&state, "begin"), json!({"ok": true}));
    let reply = pin.read(&state, "sales");
    assert_eq!(reply["rows"], json!([["N", 2, "9999"]]));
    let mut expected = serde_json::to_vec(&reply)?;
    expected.push(b'\n');

    let (mut writer, mut reader) = UnixStream::pair()?;
    writer.set_nonblocking(true)?;
    let mut filled = 0;
    loop {
        match writer.write(&[0; 4096]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        }
    }
    assert!(filled > expected.len());
    writer.set_nonblocking(false)?;

    let (outbox, replies) = mpsc::sync_channel(1);
    outbox.send(reply).unwrap();
    let (started, wait_for_start) = mpsc::channel();
    let output = thread::spawn(move || {
        let reply = replies.recv().unwrap();
        let mut bytes = serde_json::to_vec(&reply).unwrap();
        bytes.push(b'\n');
        started.send(()).unwrap();
        writer.write_all(&bytes).unwrap();
        bytes
    });
    wait_for_start.recv()?;
    assert!(!output.is_finished());

    state.apply(
        &mut e,
        &transaction(2, vec![update(Row::O(2, 1, 4999), Row::O(2, 1, 4998))]),
    )?;
    assert_eq!(state.read("sales")["rows"], json!([["N", 2, "9998"]]));
    thread::sleep(Duration::from_millis(2100));
    assert!(!output.is_finished());
    assert_eq!(pin.read(&state, "sales"), json!({"error": "expired"}));

    let mut received = vec![0; filled + expected.len()];
    reader.read_exact(&mut received)?;
    assert_eq!(&received[filled..], expected);
    assert_eq!(output.join().unwrap(), expected);
    Ok(())
}

// Measure the pinned client's request sizes independently of the historical
// LIST counts. Keep the endpoint local and retain no request contents.
#[tokio::test]
async fn ms106_list_prefix_bytes_and_continuation() -> Outcome<()> {
    use futures_util::TryStreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let bucket = format!("native-{}", "a".repeat(32));
    let store = crate::silo_store(listener.local_addr()?.port(), &bucket, 1)?;
    let server = async {
        let mut sizes = [0; 7];
        for (index, size) in sizes.iter_mut().enumerate() {
            let (mut socket, _) = listener.accept().await?;
            let mut buf = [0; 4096];
            while !buf[..*size].ends_with(b"\r\n\r\n") {
                let n = socket.read(&mut buf[*size..]).await?;
                assert!(n > 0, "incomplete or oversized LIST request");
                *size += n;
            }
            let line = buf.split(|b| *b == b'\r').next().unwrap();
            assert!(line.starts_with(b"GET /"));
            let query = std::str::from_utf8(line)?;
            assert!(query.contains("list-type=2"));
            assert_eq!(query.contains("continuation-token=next"), index == 6);
            let page = if index == 5 {
                "<IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken>"
            } else {
                "<IsTruncated>false</IsTruncated>"
            };
            let body = format!("<ListBucketResult>{page}</ListBucketResult>");
            let reply = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await?;
        }
        Ok::<_, Box<dyn Error>>(sizes)
    };
    let client = async {
        for dir in ["", "manifest", "wal", "compactions", "compacted", ""] {
            let prefix = (!dir.is_empty()).then(|| format!("ms106-v1/{bucket}/{dir}").into());
            assert!(store.list(prefix.as_ref()).try_next().await?.is_none());
        }
        Ok::<_, Box<dyn Error>>(())
    };
    let (sizes, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(server, client)
    })
    .await??;
    let [root, manifest, wal, compactions, sst, first, next] = sizes;
    assert_eq!(first, root);
    assert_eq!(next, first + "&continuation-token=next".len());
    let extra = [manifest, wal, compactions, sst].map(|bytes| bytes - root);
    assert_eq!(extra, [72, 67, 75, 73]);
    println!("MS106 LIST request bytes {sizes:?}, prefix increments {extra:?}");
    Ok(())
}
