//! Bounded backend epoch check; Rockstream's publication fence remains separate.
use slatedb::{object_store::memory::InMemory, CloseReason, Db, ErrorKind};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn stale_expected_epoch_cannot_open_after_takeover() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let store = Arc::new(InMemory::new());
        let first = Db::builder("fenced-open", store.clone())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(0))
            .build()
            .await
            .unwrap();
        first
            .put("key", "committed")
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();

        let successor = Db::builder("fenced-open", store.clone())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(1))
            .build()
            .await
            .unwrap();
        let stale = Db::builder("fenced-open", store)
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(1))
            .build()
            .await;
        assert!(
            matches!(stale, Err(error) if error.kind() == ErrorKind::Closed(CloseReason::Fenced))
        );
        assert_eq!(
            successor.get("key").await.unwrap().as_deref(),
            Some(b"committed".as_slice())
        );
        successor.close().await.unwrap();
    })
    .await
    .expect("fenced-open regression exceeded its deadline");
}
