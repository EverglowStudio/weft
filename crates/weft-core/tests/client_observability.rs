#![cfg(not(target_arch = "wasm32"))]

use futures::{StreamExt, poll};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
    span::{Attributes, Id},
};
use tracing_subscriber::{Layer, Registry, filter::LevelFilter, layer::Context, prelude::*};
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    ErrorCode,
    client::Client,
    port::Endpoint,
    proto::weft::documents::v1::{DocumentKey, EditRequest},
    service::Owner,
};

fn key() -> DocumentKey {
    DocumentKey {
        app_id: "platform".into(),
        workspace_id: "observability".into(),
        document_id: "fixture".into(),
        ..Default::default()
    }
}

#[derive(Debug, PartialEq)]
enum Value {
    Bool(bool),
    Unsigned(u64),
    Float(f64),
    Text(String),
}

#[derive(Debug, Default)]
struct Fields(BTreeMap<String, Value>);

impl Visit for Fields {
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().into(), Value::Bool(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), Value::Unsigned(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().into(), Value::Float(value));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0
            .insert(field.name().into(), Value::Text(value.into()));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().into(), Value::Text(format!("{value:?}")));
    }
}

#[derive(Debug)]
struct Record {
    name: String,
    level: Level,
    fields: Fields,
    parent: Option<String>,
}

#[derive(Clone, Default)]
struct Capture {
    spans: Arc<Mutex<Vec<Record>>>,
    events: Arc<Mutex<Vec<Record>>>,
}

impl Layer<Registry> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, _: &Id, _: Context<'_, Registry>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        self.spans.lock().unwrap().push(Record {
            name: attrs.metadata().name().into(),
            level: *attrs.metadata().level(),
            fields,
            parent: None,
        });
    }
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, Registry>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.events.lock().unwrap().push(Record {
            name: event.metadata().name().into(),
            level: *event.metadata().level(),
            fields,
            parent: ctx.event_span(event).map(|span| span.name().into()),
        });
    }
}

impl Capture {
    fn subscriber(&self, level: LevelFilter) -> impl Subscriber + Send + Sync + 'static {
        Registry::default().with(self.clone()).with(level)
    }

    fn assert_completion(&self, backend: &str, remote_ack: bool, debug: bool) {
        let events = self.events.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        let record = &events[0];
        assert_eq!(record.name, "client.close.completed");
        assert_eq!(record.level, Level::INFO);
        assert_eq!(record.parent.as_deref(), debug.then_some("client.close"));
        let fields = &record.fields.0;
        assert_eq!(
            fields.keys().map(String::as_str).collect::<Vec<_>>(),
            [
                "ack_supported",
                "backend",
                "calls",
                "elapsed_ms",
                "event",
                "local_cleanup_completed",
                "message",
                "remote_acknowledged",
                "watches"
            ]
        );
        assert_eq!(
            fields["event"],
            Value::Text("client.close.completed".into())
        );
        assert_eq!(fields["backend"], Value::Text(backend.into()));
        assert_eq!(fields["local_cleanup_completed"], Value::Bool(true));
        assert_eq!(fields["ack_supported"], Value::Bool(backend == "port"));
        assert_eq!(fields["remote_acknowledged"], Value::Bool(remote_ack));
        assert_eq!(fields["calls"], Value::Unsigned(0));
        assert_eq!(fields["watches"], Value::Unsigned(0));
        assert_eq!(
            fields["message"],
            Value::Text("client close completed".into())
        );
        assert!(matches!(fields["elapsed_ms"], Value::Float(ms) if ms.is_finite() && ms >= 0.0));
        let spans = self.spans.lock().unwrap();
        assert_eq!(spans.len(), usize::from(debug), "{spans:?}");
        if debug {
            assert_eq!(spans[0].name, "client.close");
            assert_eq!(spans[0].level, Level::DEBUG);
            assert_eq!(
                spans[0].fields.0,
                BTreeMap::from([("backend".into(), Value::Text(backend.into()))])
            );
        }
    }

    fn assert_absent(&self, sensitive: &[&str]) {
        let recorded = format!(
            "{:?}{:?}",
            self.spans.lock().unwrap(),
            self.events.lock().unwrap()
        );
        for value in sensitive {
            assert!(!recorded.contains(value), "sensitive value was recorded");
        }
    }
}

#[tokio::test]
async fn direct_close_records_local_cleanup_and_releases_a_live_watch() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    client
        .doc_edit(EditRequest {
            key: Some(key()).into(),
            command_id: "private-command-marker".into(),
            text: "private-document-marker".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut watch = client.doc_watch(key());
    watch.next().await.unwrap().unwrap();
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 1);
    let capture = Capture::default();
    assert!(
        client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::DEBUG))
            .await
    );
    capture.assert_completion("direct", false, true);
    capture.assert_absent(&[
        "private-command-marker",
        "private-document-marker",
        "sqlite::memory:",
    ]);
    assert!(client.lifetime().is_cancelled());
    assert!(client.stats.closed.load(Ordering::Relaxed));
    assert!(watch.next().await.is_none());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn http_close_records_info_without_remote_ack_or_sensitive_fields() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let token = "private-pairing-token-marker-123456789";
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_tcp(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    let client = Client::authenticated_loopback(&url, token).unwrap();
    client.doc_query(key()).await.unwrap();
    let mut watch = client.doc_watch(key());
    watch.next().await.unwrap().unwrap();
    let capture = Capture::default();
    assert!(
        !client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::INFO))
            .await
    );
    capture.assert_completion("http", false, false);
    capture.assert_absent(&[&url, token, "authorization", "Bearer"]);
    assert!(watch.next().await.is_none());
    drop(client);
    stop.cancel();
    server.await.unwrap().unwrap();
    owner.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn unix_close_has_no_remote_ack_and_does_not_record_socket_path() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private-socket-marker.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    let client = Client::unix(path.to_str().unwrap()).unwrap();
    client.doc_query(key()).await.unwrap();
    let capture = Capture::default();
    assert!(
        !client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::INFO))
            .await
    );
    capture.assert_completion("unix", false, false);
    capture.assert_absent(&[path.to_str().unwrap(), "private-socket-marker"]);
    drop(client);
    stop.cancel();
    server.await.unwrap().unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn port_close_observes_cleanup_ack_without_closing_the_endpoint() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut requests) = Endpoint::new(None, 71).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner.clone()), 71).unwrap();
    let request_peer = server.clone();
    let response_peer = caller.clone();
    let request_task = tokio::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            request_peer.receive(bytes).unwrap();
        }
    });
    let response_task = tokio::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            response_peer.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    let mut watch = client.doc_watch(key());
    watch.next().await.unwrap().unwrap();
    let capture = Capture::default();
    assert!(
        client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::DEBUG))
            .await
    );
    capture.assert_completion("port", true, true);
    assert_eq!(caller.active_calls(), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert!(!caller.stats.closed.load(Ordering::Relaxed));
    assert!(watch.next().await.is_none());
    assert!(caller.close().await);
    request_task.abort();
    response_task.abort();
    let _ = tokio::join!(request_task, response_task);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn dropping_unpolled_or_pending_close_never_records_completion() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let capture = Capture::default();
    drop(
        client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::DEBUG)),
    );
    assert!(!client.lifetime().is_cancelled());
    assert!(capture.spans.lock().unwrap().is_empty());
    assert!(capture.events.lock().unwrap().is_empty());

    // The first poll enqueues a real document query on the actor. The current-thread
    // runtime cannot run the actor before this test yields. Its completed reply
    // still needs another poll to release the call guard and observe cancellation.
    let mut call = Box::pin(client.doc_query(key()));
    assert!(poll!(call.as_mut()).is_pending());
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 1);
    let mut close = Box::pin(
        client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::DEBUG)),
    );
    assert!(poll!(close.as_mut()).is_pending());
    assert!(client.lifetime().is_cancelled());
    drop(close);
    assert!(capture.events.lock().unwrap().is_empty());
    assert_eq!(capture.spans.lock().unwrap().len(), 1);
    assert_eq!(call.await.unwrap_err().code, ErrorCode::Canceled);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert!(capture.events.lock().unwrap().is_empty());

    let finished = Capture::default();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(3),
            client
                .close()
                .with_subscriber(finished.subscriber(LevelFilter::DEBUG))
        )
        .await
        .unwrap()
    );
    finished.assert_completion("direct", false, true);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_cleanup_timeout_records_incomplete_cleanup_and_remaining_call() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let mut call = Box::pin(client.doc_query(key()));
    assert!(poll!(call.as_mut()).is_pending());
    let capture = Capture::default();
    // Keep the call unpolled so close reaches its existing local cleanup timeout.
    assert!(
        !client
            .close()
            .with_subscriber(capture.subscriber(LevelFilter::INFO))
            .await
    );
    {
        let events = capture.events.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].level, Level::INFO);
        let fields = &events[0].fields.0;
        assert_eq!(
            fields["event"],
            Value::Text("client.close.completed".into())
        );
        assert_eq!(fields["local_cleanup_completed"], Value::Bool(false));
        assert_eq!(fields["ack_supported"], Value::Bool(false));
        assert_eq!(fields["remote_acknowledged"], Value::Bool(false));
        assert_eq!(fields["calls"], Value::Unsigned(1));
        assert_eq!(fields["watches"], Value::Unsigned(0));
    }
    assert_eq!(call.await.unwrap_err().code, ErrorCode::Canceled);
    owner.close().await.unwrap();
}
