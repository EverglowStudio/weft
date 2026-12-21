use super::*;
use std::task::Poll;
use tracing::instrument::WithSubscriber;
use weft_host_logging::{ACTIVE_FILE, Logging};
use weft_storage::items::{ItemReadVersion, ItemSpaceKey};

struct Reader;

impl DerivedNamespace for Reader {
    fn root_access_key(&self, plan: &DerivedPlan) -> CatalogResult<Option<Vec<u8>>> {
        Ok(Some(plan.bytes.clone()))
    }

    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        _: &'a DerivedBinding,
        _: &'a DerivedDirectory,
        after: &'a str,
        _: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        let mut first = true;
        Box::pin(poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if after == "private-failed" {
                return Poll::Ready(Err(CatalogError::Capacity));
            }
            Poll::Ready(Ok(DerivedPage {
                entries: Vec::new(),
                through: "private-next".into(),
                has_more: true,
            }))
        }))
    }
}

#[tokio::test]
async fn separates_poll_and_pending_time_and_skips_fast_continuations() {
    let binding = DerivedBinding {
        generation_id: "private-generation".into(),
        input: DerivedInputVersion {
            space: ItemSpaceKey {
                app_id: "private-app".into(),
                workspace_id: "private-workspace".into(),
            },
            version: ItemReadVersion {
                epoch: "private-epoch".into(),
                change_head: 42,
            },
        },
        plan: DerivedPlan {
            format: 1,
            bytes: b"private-access".to_vec(),
            digest: "private-plan".into(),
            root: DerivedDirectory {
                key: b"private-directory".to_vec(),
            },
        },
    };
    let start = Instant::now();
    let pages = Pages {
        source: Arc::new(Reader),
        view_key: 12,
        generation_key: key(&binding.generation_id),
        reason: "full",
        attempt: 2,
        acquired: start,
        ordinal: AtomicU64::new(0),
        slow_pages: AtomicU64::new(0),
        directories: RandomState::new(),
    };
    assert_eq!(
        pages.root_access_key(&binding.plan).unwrap(),
        Some(binding.plan.bytes.clone())
    );
    let temp = tempfile::tempdir().unwrap();
    let logging = Logging::open(temp.path(), "weft::mount_derived=info").unwrap();
    for (after, elapsed) in [
        ("", 8),
        ("private-fast", 99),
        ("private-slow", 100),
        ("private-failed", 9),
    ] {
        let mut ticks = [0, 1, 3, elapsed - 4, elapsed].into_iter();
        let result = pages
            .read(&binding, &binding.plan.root, after, 128, || {
                start + Duration::from_millis(ticks.next().unwrap())
            })
            .with_subscriber(logging.dispatch())
            .await;
        if after == "private-failed" {
            assert!(matches!(result, Err(CatalogError::Capacity)));
        } else {
            assert_eq!(result.unwrap().through, "private-next");
        }
    }
    let counts = logging.close().await.unwrap();
    assert_eq!((counts.dropped, counts.oversized), (0, 0));
    let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
    assert!(!output.contains("private-"));
    let events: Vec<_> = output
        .lines()
        .map(|line| {
            let record: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(record["redacted_fields"], 0);
            record["fields"].clone()
        })
        .collect();
    let [first, slow, failure] = events.as_slice() else {
        panic!("unexpected events: {events:?}")
    };
    assert_eq!(first["page"], 1);
    assert_eq!(first["slow"], false);
    assert_eq!(slow["page"], 3);
    assert_eq!(slow["slow"], true);
    assert_eq!(slow["continuation"], true);
    assert_eq!(slow["has_more"], true);
    assert_eq!(slow["setup_us"], 1_000);
    assert_eq!(slow["elapsed_us"], 100_000);
    assert_eq!(slow["polls"], 2);
    assert_eq!(slow["poll_us"], 6_000);
    assert_eq!(slow["longest_poll_us"], 4_000);
    assert_eq!(slow["pending_us"], 93_000);
    assert_eq!(slow["longest_gap_us"], 93_000);
    assert!(slow["directory_key"].is_u64());
    assert_eq!(slow["directory_key"], first["directory_key"]);
    assert_eq!(failure["page"], 4);
    assert_eq!(failure["outcome"], "capacity");
    assert!(failure.get("entries").is_none());
}
