use super::*;
use crate::{item_sync::SyncPeerOrigin, proto::weft::peers::v1::PeerIdentity};

fn identity(key: &ItemSpaceKey) -> PeerIdentity {
    PeerIdentity {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        node_id: "node".into(),
        service_generation: "generation".into(),
        ..Default::default()
    }
}

struct DisconnectAfterSixRounds;

impl crate::item_sync::SyncRoundExtension for DisconnectAfterSixRounds {
    fn start(
        &self,
        _: &ItemSpaceKey,
        _: &str,
        _: Option<&str>,
        _: SyncPeerOrigin,
    ) -> Box<dyn crate::item_sync::SyncRoundParticipant> {
        Box::new(RoundsLeft(6))
    }
}

struct RoundsLeft(u8);

impl crate::item_sync::SyncRoundParticipant for RoundsLeft {
    fn step<'a>(
        &'a mut self,
        remote: &'a Client,
    ) -> futures::future::BoxFuture<'a, Result<bool, ConnectError>> {
        Box::pin(async move {
            self.0 -= 1;
            if self.0 == 0 {
                remote.lifetime().cancel();
                // Let the outer select observe cancellation before any further RPC.
                std::future::pending::<()>().await;
            }
            Ok(false)
        })
    }
}

#[tokio::test]
async fn reconnect_after_six_rounds_advances_past_shared_history() {
    let mut rig = Rig::open("sqlite::memory:").await;
    for n in 0..96 {
        publish_file(&rig.source, &rig.key, &format!("shared-{n}")).await;
    }
    for _ in 0..6 {
        rig.step().await.unwrap();
    }
    let shared = rig.target.item_state(rig.key.clone()).await.unwrap();
    assert_eq!(shared.change_head, 96);
    assert!(fully_applied(&shared));
    let mut missing = Vec::new();
    for n in 0..512 {
        missing.push(publish_file(&rig.source, &rig.key, &format!("missing-{n}")).await);
    }
    assert_eq!(missing.last().unwrap().state.head, 608);

    rig.target
        .register_sync_extension(Arc::new(DisconnectAfterSixRounds))
        .unwrap();
    let (publish, _) = watch::channel(PeerStatus::default());
    let mut replay = Replay::default();
    let identity = identity(&rig.key);
    for connection in 0..2 {
        let client = Client::direct(rig.source.clone());
        let stop = CancellationToken::new();
        tokio::time::timeout(
            Duration::from_secs(30),
            cycle_client(
                rig.target.item_access(),
                &client,
                &rig.key,
                &publish,
                &stop,
                ("pair", Some(&identity), SyncPeerOrigin::StoredRoute),
                &mut replay,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(client.lifetime().is_cancelled());
        client.close().await;
        let received = rig.target.item_state(rig.key.clone()).await.unwrap();
        assert_eq!(received.change_head, 96 + connection * 96);
        assert_eq!(received.pending, 0);
    }
    assert_published_file(&rig, &missing[0]).await;
    rig.close().await;
}

#[tokio::test]
async fn reconnect_replays_lost_ack_and_keeps_pending_recovery() {
    let rig = Rig::open("sqlite::memory:").await;
    let identity = identity(&rig.key);
    let peer = ("pair", Some(&identity), SyncPeerOrigin::FixedRoute);
    let mut replay = Replay::default();
    let (pull, _) = replay.connect(peer);
    for n in 0..2 {
        publish_file(&rig.source, &rig.key, &format!("initial-{n}")).await;
    }
    let clients = (&rig.clients.0, &rig.clients.1);
    run(&rig.source, &rig.target, &rig.key, pull, clients)
        .await
        .unwrap();
    let lost = publish_file(&rig.source, &rig.key, "lost").await;
    rig.hooks.lock().unwrap().lose_manifest_ack = true;
    let error = run(&rig.source, &rig.target, &rig.key, pull, clients)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert_eq!(pull.through, 2);
    pull.pending_after = uuid::Uuid::now_v7().to_string();
    rig.trace.clear();

    let (pull, push) = replay.connect(peer);
    assert_eq!(pull.through, 0);
    assert!(push.acknowledged.is_none());
    let (_, target) = run(&rig.source, &rig.target, &rig.key, pull, clients)
        .await
        .unwrap();
    assert_eq!(rig.trace.page_starts(), [1, 2]);
    assert_eq!(rig.trace.sends()[0], format!("M:{}", lost.receipt.batch_id));
    assert!(rig.trace.sends().contains(&"P:".into()));
    assert_eq!(rig.trace.sends().last().unwrap(), "R:128");
    assert_eq!((target.change_head, target.pending), (3, 0));
    assert_published_file(&rig, &lost).await;
    rig.close().await;
}

#[tokio::test]
async fn reconnect_rejects_changed_pairing_node_generation_or_origin() {
    let rig = Rig::open("sqlite::memory:").await;
    let identity = identity(&rig.key);
    let mut other = identity.clone();
    other.node_id.push('2');
    let mut restarted = identity.clone();
    restarted.service_generation.push('2');
    let origin = SyncPeerOrigin::StoredRoute;
    publish_file(&rig.source, &rig.key, "initial").await;
    for changed in [
        ("other", Some(&identity), origin),
        ("pair", Some(&other), origin),
        ("pair", Some(&restarted), origin),
        ("pair", Some(&identity), SyncPeerOrigin::FixedRoute),
        ("pair", None, SyncPeerOrigin::StoredPairing),
    ] {
        let mut replay = Replay::default();
        let (_, push) = replay.connect(("pair", Some(&identity), origin));
        run(
            &rig.source,
            &rig.target,
            &rig.key,
            push,
            (&rig.clients.0, &rig.clients.1),
        )
        .await
        .unwrap();
        assert!(push.acknowledged.is_some());
        let (_, push) = replay.connect(changed);
        assert!(push.acknowledged.is_none());
        assert_eq!(push.through, 0);
    }
    rig.close().await;
}

#[tokio::test]
async fn reconnect_rechecks_both_databases_and_boundary_before_advancing() {
    let rig = Rig::open("sqlite::memory:").await;
    for n in 0..2 {
        publish_file(&rig.source, &rig.key, &format!("initial-{n}")).await;
    }
    let identity = identity(&rig.key);
    let peer = ("pair", Some(&identity), SyncPeerOrigin::StoredRoute);
    let clients = (&rig.clients.0, &rig.clients.1);
    for side in ["source", "target", "boundary"] {
        let mut replay = Replay::default();
        let (pull, _) = replay.connect(peer);
        run(&rig.source, &rig.target, &rig.key, pull, clients)
            .await
            .unwrap();
        let saved = pull.acknowledged.as_mut().unwrap();
        match side {
            "source" => saved.source.head += 1,
            "target" => saved.target.epoch = uuid::Uuid::now_v7().to_string(),
            _ => saved.batch_id = uuid::Uuid::now_v7().to_string(),
        }
        rig.trace.clear();
        let (pull, _) = replay.connect(peer);
        run(&rig.source, &rig.target, &rig.key, pull, clients)
            .await
            .unwrap();
        if side == "boundary" {
            assert_eq!(rig.trace.page_starts(), [1, 0]);
        } else {
            assert_eq!(rig.trace.page_starts(), [0]);
        }
        assert_eq!(
            rig.trace
                .sends()
                .iter()
                .filter(|s| s.starts_with("M:"))
                .count(),
            2
        );
    }
    rig.close().await;
}

#[tokio::test]
async fn reconnect_rejects_replica_change_in_same_epoch_and_discards_checkpoint() {
    let rig = Rig::open("sqlite::memory:").await;
    publish_file(&rig.source, &rig.key, "initial").await;
    let identity = identity(&rig.key);
    let peer = ("pair", Some(&identity), SyncPeerOrigin::StoredRoute);
    let clients = (&rig.clients.0, &rig.clients.1);
    let mut replay = Replay::default();
    let (pull, _) = replay.connect(peer);
    run(&rig.source, &rig.target, &rig.key, pull, clients)
        .await
        .unwrap();
    let (pull, _) = replay.connect(peer);
    let mut changed = rig.target.item_state(rig.key.clone()).await.unwrap();
    changed.peer_id ^= 1;
    let source = rig.source.item_state(rig.key.clone()).await.unwrap();
    let (publish, _) = watch::channel(PeerStatus::default());
    rig.trace.clear();
    let error = direction(clients.0, clients.1, &source, &changed, pull, &publish)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::DataLoss);
    assert!(rig.trace.events().is_empty());
    let (pull, _) = replay.connect(peer);
    run(&rig.source, &rig.target, &rig.key, pull, clients)
        .await
        .unwrap();
    assert_eq!(rig.trace.page_starts(), [0]);
    rig.close().await;
}
