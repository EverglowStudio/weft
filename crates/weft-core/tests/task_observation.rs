//! Run the same contract on Tokio and the JavaScript event loop.
use futures::poll;
use rust_runtime::{CleanupFailure, current_context};
use std::time::Duration;
use tokio::sync::oneshot;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode, client::Client, items::ItemSpaceKey,
    port::Endpoint, task::Owned,
};

#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen::prelude::wasm_bindgen)]
pub async fn deadline_precedes_cancel_ack_and_observers_retain_peer_loss() {
    let (endpoint, mut outgoing) = Endpoint::new(None, 82).unwrap();
    let client = Client::port(endpoint.clone());
    let (expired, deadline) = oneshot::channel();
    let stop = CancellationToken::new();
    let worker_stop = stop.clone();
    let task = Owned::spawn(
        stop.clone(),
        async move {
            let context = current_context().unwrap();
            let mut request = Box::pin(client.item_state(ItemSpaceKey {
                app_id: "port-tests".into(),
                workspace_id: "lost-ack".into(),
            }));
            assert!(poll!(&mut request).is_pending());
            worker_stop.cancelled().await;
            assert!(!context.cancellation_token().is_cancelled());
            let error = weft_core::timeout(Duration::ZERO, request)
                .await
                .unwrap_err();
            expired.send(error.code).unwrap();
            error.code
        },
        || ErrorCode::Internal,
    );
    outgoing.recv().await.unwrap();
    let mut abandoned = Box::pin(task.wait_outcome());
    assert!(poll!(&mut abandoned).is_pending());
    drop(abandoned);
    let token = stop.clone().drop_guard().disarm();
    assert!(!stop.is_cancelled());
    drop(token.drop_guard());
    assert!(stop.is_cancelled());
    assert_eq!(deadline.await.unwrap(), ErrorCode::DeadlineExceeded);
    outgoing.recv().await.unwrap();
    assert_eq!(endpoint.active_calls(), 1);
    assert!(task.completed().is_none());

    endpoint.peer_lost();
    let other = task.clone();
    let (first, second) = tokio::join!(task.wait_outcome(), other.wait_outcome());
    for outcome in [first, second, task.wait_outcome().await] {
        assert_eq!(outcome.business, Ok(ErrorCode::DeadlineExceeded));
        let Err(CleanupFailure::Reported(error)) = outcome.cleanup else {
            panic!("missing cancellation acknowledgement must be reported");
        };
        assert_eq!(
            error.downcast_ref::<ConnectError>().unwrap().code,
            ErrorCode::Unavailable
        );
    }
    assert_eq!(task.completed(), Some(ErrorCode::DeadlineExceeded));
    assert_eq!(endpoint.active_calls(), 0);
    assert!(!endpoint.close().await);
}

#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen::prelude::wasm_bindgen)]
pub async fn proxy_cannot_acknowledge_close_after_losing_upstream_cleanup() {
    let (upstream, mut forwarded) = Endpoint::new(None, 84).unwrap();
    let (proxy, mut replies) = Endpoint::proxy(Client::port(upstream.clone()), 83).unwrap();
    let (caller, mut requests) = Endpoint::new(None, 83).unwrap();
    let client = Client::port(caller.clone());
    let mut query = Box::pin(client.item_state(ItemSpaceKey {
        app_id: "port-tests".into(),
        workspace_id: "proxy-drain".into(),
    }));
    assert!(poll!(&mut query).is_pending());
    proxy.receive(requests.recv().await.unwrap()).unwrap();
    forwarded.recv().await.unwrap();
    assert_eq!(upstream.active_calls(), 1);

    let mut closing = Box::pin(caller.close());
    assert!(poll!(&mut closing).is_pending());
    proxy.receive(requests.recv().await.unwrap()).unwrap();
    // The proxy has forwarded cancellation. Lose that connection before
    // its peer can acknowledge, while the original close is still pending.
    forwarded.recv().await.unwrap();
    assert_eq!(proxy.active_calls(), 1);
    upstream.peer_lost();
    assert!(replies.recv().await.is_none());
    caller.peer_lost();
    assert!(!closing.await);
    assert_eq!(query.await.unwrap_err().code, ErrorCode::Unavailable);
    assert!(!proxy.wait_idle().await);
    for endpoint in [caller, proxy, upstream] {
        assert_eq!(endpoint.active_calls(), 0);
    }
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn local_result_survives_shared_cleanup_failure() {
    use std::{cell::Cell, rc::Rc};

    // A unit task can be stored by a Send + Sync service, even though other
    // tasks in the same realm capture, clean up and return local values.
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<rust_runtime::TaskHandle<()>>();
    assert_send_sync::<Owned<()>>();

    let value = Rc::new(Cell::new(false));
    let result = value.clone();
    let (entered, draining) = oneshot::channel();
    let (ack, confirmation) = oneshot::channel::<()>();
    let task = Owned::observe(
        async move {
            let local = result.clone();
            current_context()
                .unwrap()
                .defer_cleanup_result(async move {
                    entered.send(()).unwrap();
                    let confirmed = confirmation.await;
                    local.set(true);
                    confirmed
                })
                .unwrap();
            result
        },
        || panic!("lost the local result"),
    );
    draining.await.unwrap();
    assert!(task.completed().is_none());
    assert!(!value.get());
    drop(ack);
    let outcome = task.wait_outcome().await;
    assert!(value.get());
    assert!(Rc::ptr_eq(&value, &outcome.business.unwrap()));
    assert!(Rc::ptr_eq(&value, &task.close().await));
    let Err(CleanupFailure::Reported(error)) = outcome.cleanup else {
        panic!("missing acknowledgement failure");
    };
    assert!(error.is::<oneshot::error::RecvError>());
}

#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen::prelude::wasm_bindgen)]
pub async fn cancelled_close_retry_drains_outgoing_after_peer_ack() {
    let (caller, mut requests) = Endpoint::new(None, 85).unwrap();
    let (peer, mut replies) = Endpoint::new(None, 85).unwrap();
    let mut closing = Box::pin(caller.close());
    assert!(poll!(&mut closing).is_pending());
    drop(closing);

    peer.receive(requests.recv().await.unwrap()).unwrap();
    caller.receive(replies.recv().await.unwrap()).unwrap();
    assert!(caller.close().await);
    assert_eq!(
        requests.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    );
}

#[cfg_attr(not(target_arch = "wasm32"), tokio::test)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen::prelude::wasm_bindgen)]
pub async fn simultaneous_close_preserves_reply_until_proxy_cleanup() {
    let (upstream, mut forwarded) = Endpoint::new(None, 86).unwrap();
    let (service, mut confirmations) = Endpoint::new(None, 86).unwrap();
    let (proxy, mut replies) = Endpoint::proxy(Client::port(upstream.clone()), 87).unwrap();
    let (caller, mut requests) = Endpoint::new(None, 87).unwrap();
    let client = Client::port(caller.clone());
    let mut query = Box::pin(client.item_state(ItemSpaceKey {
        app_id: "port-tests".into(),
        workspace_id: "two-way-close".into(),
    }));
    assert!(poll!(&mut query).is_pending());
    proxy.receive(requests.recv().await.unwrap()).unwrap();
    forwarded.recv().await.unwrap();

    let mut closing = Box::pin(proxy.close());
    let mut other = Box::pin(caller.close());
    assert!(poll!(&mut closing).is_pending());
    assert!(poll!(&mut other).is_pending());
    drop(closing);
    caller.receive(replies.recv().await.unwrap()).unwrap();
    proxy.receive(requests.recv().await.unwrap()).unwrap();
    // Deliver the caller's Closed while the proxy still owes it an acknowledgement.
    proxy.receive(requests.recv().await.unwrap()).unwrap();
    let cancel = forwarded.recv().await.unwrap();
    let mut retry = Box::pin(proxy.close());
    assert!(poll!(&mut retry).is_pending());
    assert_eq!(proxy.active_calls(), 1);

    service.receive(cancel).unwrap();
    upstream
        .receive(confirmations.recv().await.unwrap())
        .unwrap();
    assert!(retry.await);
    assert!(replies.is_closed());
    while let Ok(frame) = replies.try_recv() {
        caller.receive(frame).unwrap();
    }
    assert!(other.await);
    assert_eq!(proxy.active_calls(), 0);
    assert!(requests.is_closed());
}
