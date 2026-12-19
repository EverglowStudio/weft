use bytes::Bytes;
use connectrpc::{
    ConnectError,
    client::{ClientBody, ClientTransport},
};
use futures::future::BoxFuture;
#[cfg(not(target_arch = "wasm32"))]
use http_body::Body as _;
#[cfg(not(target_arch = "wasm32"))]
use http_body_util::BodyExt;
use http_body_util::combinators::UnsyncBoxBody;
use std::sync::Arc;

#[cfg(all(unix, not(target_arch = "wasm32")))]
const MAX_RETRYABLE_UNARY_BYTES: u64 = 4 * 1024 * 1024;

pub type Body = UnsyncBoxBody<Bytes, ConnectError>;
#[derive(Clone)]
pub enum Transport {
    Port(Arc<crate::port::Endpoint>),
    #[cfg(not(target_arch = "wasm32"))]
    Http(Arc<connectrpc::client::HttpClient>),
    #[cfg(target_arch = "wasm32")]
    Fetch,
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    Unix(connectrpc::client::SharedHttp2Connection),
}

#[cfg(all(unix, not(target_arch = "wasm32")))]
fn is_unprocessed_h2_goaway(err: &ConnectError) -> bool {
    let mut source = std::error::Error::source(err);
    let mut saw_hyper = false;
    while let Some(cur) = source {
        if let Some(hyper_err) = cur.downcast_ref::<hyper::Error>() {
            saw_hyper = true;
            if hyper_err.is_closed()
                || (hyper_err.is_canceled()
                    && std::error::Error::source(hyper_err)
                        .is_some_and(|s| s.to_string() == "connection closed"))
            {
                return true;
            }
        } else if saw_hyper {
            // Strictly match proven pre-dispatch / RFC 9113 guaranteed-unprocessed
            // HTTP/2 errors (REFUSED_STREAM or local h2::UserError::Rejected) so
            // mutating RPCs are never replayed after a server may have begun
            // processing them. Remote GOAWAY(NO_ERROR) is intentionally excluded
            // because Hyper 1.11.1 can surface it for an already-transmitted stream.
            let msg = cur.to_string();
            if msg.contains("refused stream before processing any application logic")
                || msg.contains("user error: rejected")
            {
                return true;
            }
        }
        source = cur.source();
    }
    false
}

#[cfg(all(unix, not(target_arch = "wasm32")))]
async fn send_unix_with_goaway_retry(
    client: connectrpc::client::SharedHttp2Connection,
    request: http::Request<ClientBody>,
) -> Result<http::Response<Body>, ConnectError> {
    let exact_len = request.body().size_hint().exact();
    let response = if exact_len.is_some_and(|n| n <= MAX_RETRYABLE_UNARY_BYTES) {
        let (parts, body) = request.into_parts();
        let bytes = body
            .collect()
            .await
            .map_err(|e| ConnectError::unavailable_from_transport("HTTP request body failed", e))?
            .to_bytes();
        let build_req = |payload: Bytes| {
            let mut req = http::Request::new(connectrpc::client::full_body(payload));
            *req.method_mut() = parts.method.clone();
            *req.uri_mut() = parts.uri.clone();
            *req.version_mut() = parts.version;
            *req.headers_mut() = parts.headers.clone();
            req
        };
        match client.send(build_req(bytes.clone())).await {
            Ok(resp) => resp,
            Err(err) if is_unprocessed_h2_goaway(&err) => {
                // Yield once so the shared reconnect worker observes GOAWAY and dials a
                // fresh UDS connection (e.g. across ingress FD handoff).
                tokio::task::yield_now().await;
                client.send(build_req(bytes)).await?
            }
            Err(err) => return Err(err),
        }
    } else {
        client.send(request).await?
    };

    Ok(response.map(|b| {
        b.map_err(|e| ConnectError::unavailable_from_transport("HTTP response body failed", e))
            .boxed_unsync()
    }))
}

impl ClientTransport for Transport {
    type ResponseBody = Body;
    type Error = ConnectError;
    fn send(
        &self,
        request: http::Request<ClientBody>,
    ) -> BoxFuture<'static, Result<http::Response<Body>, ConnectError>> {
        let transport = self.clone();
        Box::pin(async move {
            match transport {
                Self::Port(endpoint) => endpoint.send_request(request).await,
                #[cfg(not(target_arch = "wasm32"))]
                Self::Http(client) => client.send(request).await.map(|r| {
                    r.map(|b| {
                        b.map_err(|e| {
                            ConnectError::unavailable_from_transport("HTTP response body failed", e)
                        })
                        .boxed_unsync()
                    })
                }),
                #[cfg(target_arch = "wasm32")]
                Self::Fetch => crate::fetch::send(request).await,
                #[cfg(all(unix, not(target_arch = "wasm32")))]
                Self::Unix(client) => send_unix_with_goaway_retry(client, request).await,
            }
        })
    }
}

#[cfg(all(test, unix, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::UnixListener;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn unix_transport_retries_unprocessed_h2_goaway_on_reconnect() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("h2-goaway.sock");
        let listener = UnixListener::bind(&sock).expect("bind unix");

        let conn_count = Arc::new(AtomicUsize::new(0));
        let shutdown_first = Arc::new(Notify::new());
        let goaway_sent = Arc::new(Notify::new());
        let shutdown_first_srv = shutdown_first.clone();
        let goaway_sent_srv = goaway_sent.clone();
        let conn_count_srv = conn_count.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = conn_count_srv.fetch_add(1, Ordering::AcqRel);
                let shutdown_notify = shutdown_first_srv.clone();
                let goaway_sent = goaway_sent_srv.clone();
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |_req| async move {
                        Ok::<_, Infallible>(http::Response::new(http_body_util::Full::new(
                            Bytes::from_static(b"ok"),
                        )))
                    });
                    let conn = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, service);
                    tokio::pin!(conn);
                    if conn_idx == 0 {
                        tokio::select! {
                            _ = &mut conn => {}
                            _ = shutdown_notify.notified() => {
                                conn.as_mut().graceful_shutdown();
                                goaway_sent.notify_one();
                                let _ = conn.await;
                            }
                        }
                    } else {
                        let _ = conn.await;
                    }
                });
            }
        });

        let transport = Transport::Unix(
            connectrpc::client::Http2Connection::lazy_unix(
                &sock,
                "http://weft.local".parse().unwrap(),
            )
            .shared(64),
        );

        let make_req = || {
            http::Request::builder()
                .method(http::Method::POST)
                .uri("http://weft.local/test")
                .body(connectrpc::client::full_body(Bytes::from_static(b"ping")))
                .expect("request")
        };

        // First request establishes connection #0.
        let resp = transport.send(make_req()).await.expect("first request");
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(conn_count.load(Ordering::Acquire), 1);

        // Trigger graceful shutdown on idle connection #0 and let GOAWAY reach the client,
        // then fire a burst of 40 concurrent unary requests.
        shutdown_first.notify_one();
        goaway_sent.notified().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..40 {
            let t = transport.clone();
            let req = make_req();
            tasks.spawn(async move {
                let resp = t
                    .send(req)
                    .await
                    .expect("request across graceful GOAWAY must succeed");
                assert_eq!(resp.status(), http::StatusCode::OK);
            });
        }
        while let Some(res) = tasks.join_next().await {
            res.expect("probe task panicked");
        }
        assert!(
            conn_count.load(Ordering::Acquire) >= 2,
            "client should reconnect after GOAWAY"
        );

        server.abort();
    }

    #[tokio::test]
    async fn unix_transport_retries_queued_requests_dropped_during_goaway() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("h2-goaway-queued.sock");
        let listener = UnixListener::bind(&sock).expect("bind unix");

        let conn_count = Arc::new(AtomicUsize::new(0));
        let in_flight_calls = Arc::new(AtomicUsize::new(0));
        let queued_calls = Arc::new(AtomicUsize::new(0));
        let first_started = Arc::new(Notify::new());
        let release_first = Arc::new(Notify::new());
        let shutdown_first = Arc::new(Notify::new());
        let goaway_sent = Arc::new(Notify::new());

        let conn_count_srv = conn_count.clone();
        let in_flight_calls_srv = in_flight_calls.clone();
        let queued_calls_srv = queued_calls.clone();
        let first_started_srv = first_started.clone();
        let release_first_srv = release_first.clone();
        let shutdown_first_srv = shutdown_first.clone();
        let goaway_sent_srv = goaway_sent.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = conn_count_srv.fetch_add(1, Ordering::AcqRel);
                let in_flight_calls = in_flight_calls_srv.clone();
                let queued_calls = queued_calls_srv.clone();
                let first_started = first_started_srv.clone();
                let release_first = release_first_srv.clone();
                let shutdown_notify = shutdown_first_srv.clone();
                let goaway_sent = goaway_sent_srv.clone();
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let service = hyper::service::service_fn(
                        move |req: http::Request<hyper::body::Incoming>| {
                            let in_flight_calls = in_flight_calls.clone();
                            let queued_calls = queued_calls.clone();
                            let first_started = first_started.clone();
                            let release_first = release_first.clone();
                            async move {
                                if req.uri().path() == "/hold" {
                                    in_flight_calls.fetch_add(1, Ordering::AcqRel);
                                    first_started.notify_one();
                                    release_first.notified().await;
                                } else {
                                    queued_calls.fetch_add(1, Ordering::AcqRel);
                                }
                                Ok::<_, Infallible>(http::Response::new(http_body_util::Full::new(
                                    Bytes::from_static(b"ok"),
                                )))
                            }
                        },
                    );
                    let conn = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, service);
                    tokio::pin!(conn);
                    if conn_idx == 0 {
                        tokio::select! {
                            _ = &mut conn => {}
                            _ = shutdown_notify.notified() => {
                                conn.as_mut().graceful_shutdown();
                                goaway_sent.notify_one();
                                let _ = conn.await;
                            }
                        }
                    } else {
                        let _ = conn.await;
                    }
                });
            }
        });

        let transport = Transport::Unix(
            connectrpc::client::Http2Connection::lazy_unix(
                &sock,
                "http://weft.local".parse().unwrap(),
            )
            .shared(64),
        );

        let make_req = |path: &str| {
            http::Request::builder()
                .method(http::Method::POST)
                .uri(format!("http://weft.local{path}"))
                .body(connectrpc::client::full_body(Bytes::from_static(b"ping")))
                .expect("request")
        };

        // Hold stream #1 open on connection #0 so ConnTask stays alive across GOAWAY and
        // ClientTask remains parked on req_rx (SendRequest::is_closed() is still false).
        let hold_transport = transport.clone();
        let hold_task = tokio::spawn(async move { hold_transport.send(make_req("/hold")).await });
        first_started.notified().await;
        assert_eq!(conn_count.load(Ordering::Acquire), 1);

        // Initiate graceful GOAWAY on connection #0 and let the client ConnTask receive it
        // while stream #1 is still in flight.
        shutdown_first.notify_one();
        goaway_sent.notified().await;
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;

        // Enqueue 16 concurrent unary requests while ClientTask is still parked on req_rx.
        // They enter Hyper's dispatch queue, wake ClientTask, trigger h2_tx.poll_ready() ==
        // Err(NO_ERROR) -> Dispatched::Shutdown -> Envelope::drop -> canceled("connection closed"),
        // and must retry on connection #1 and succeed even before /hold completes.
        let mut queued_tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let t = transport.clone();
            let req = make_req("/queued");
            queued_tasks.spawn(async move {
                let resp = t.send(req).await.expect(
                    "queued request dropped pre-dispatch during GOAWAY must retry and succeed",
                );
                assert_eq!(resp.status(), http::StatusCode::OK);
            });
        }
        while let Some(res) = queued_tasks.join_next().await {
            res.expect("queued task panicked");
        }
        assert!(
            conn_count.load(Ordering::Acquire) >= 2,
            "client should reconnect after GOAWAY"
        );
        assert_eq!(queued_calls.load(Ordering::Acquire), 16);

        // Release the original in-flight request; it must complete cleanly on connection #0
        // without ever being replayed.
        release_first.notify_one();
        let hold_resp = hold_task
            .await
            .expect("hold task panicked")
            .expect("in-flight request across graceful GOAWAY must complete");
        assert_eq!(hold_resp.status(), http::StatusCode::OK);
        assert_eq!(in_flight_calls.load(Ordering::Acquire), 1);

        server.abort();
    }

    #[tokio::test]
    async fn unix_transport_does_not_replay_post_dispatch_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("h2-post-dispatch.sock");
        let listener = UnixListener::bind(&sock).expect("bind unix");

        let handler_calls = Arc::new(AtomicUsize::new(0));
        let handler_calls_srv = handler_calls.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls = handler_calls_srv.clone();
                let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
                let drop_tx = Arc::new(std::sync::Mutex::new(Some(drop_tx)));
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |_req| {
                        let calls = calls.clone();
                        let drop_tx = drop_tx.clone();
                        async move {
                            calls.fetch_add(1, Ordering::AcqRel);
                            if let Some(tx) = drop_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            futures::future::pending::<
                                Result<http::Response<http_body_util::Full<Bytes>>, Infallible>,
                            >()
                            .await
                        }
                    });
                    let conn = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, service);
                    tokio::select! {
                        _ = conn => {}
                        _ = drop_rx => {}
                    }
                });
            }
        });

        let transport = Transport::Unix(
            connectrpc::client::Http2Connection::lazy_unix(
                &sock,
                "http://weft.local".parse().unwrap(),
            )
            .shared(16),
        );

        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://weft.local/mutate")
            .body(connectrpc::client::full_body(Bytes::new()))
            .expect("request");

        let err = transport
            .send(req)
            .await
            .expect_err("post-dispatch connection drop must fail");
        assert!(
            !is_unprocessed_h2_goaway(&err),
            "post-dispatch drop must not be classified as unprocessed: {err:?}"
        );
        assert_eq!(
            handler_calls.load(Ordering::Acquire),
            1,
            "already-dispatched mutation must never be replayed"
        );

        server.abort();
    }

    struct InjectReadErrIo {
        inner: tokio::io::DuplexStream,
        err_rx: Option<tokio::sync::oneshot::Receiver<std::io::Error>>,
    }

    impl tokio::io::AsyncRead for InjectReadErrIo {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            use std::future::Future as _;
            if let Some(rx) = self.err_rx.as_mut() {
                match std::pin::Pin::new(rx).poll(cx) {
                    std::task::Poll::Ready(Ok(err)) => {
                        self.err_rx = None;
                        return std::task::Poll::Ready(Err(err));
                    }
                    std::task::Poll::Ready(Err(_)) => {
                        self.err_rx = None;
                    }
                    std::task::Poll::Pending => {}
                }
            }
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for InjectReadErrIo {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    async fn h2_read_first_headers(server: &mut tokio::io::DuplexStream) -> u32 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        server
            .write_all(&[0, 0, 0, 0x04, 0x00, 0, 0, 0, 0])
            .await
            .expect("write server settings");
        let mut preface = [0u8; 24];
        server.read_exact(&mut preface).await.expect("read preface");
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

        loop {
            let mut hdr = [0u8; 9];
            server
                .read_exact(&mut hdr)
                .await
                .expect("read frame header");
            let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
            let frame_type = hdr[3];
            let flags = hdr[4];
            let stream_id = u32::from_be_bytes([hdr[5] & 0x7f, hdr[6], hdr[7], hdr[8]]);
            let mut payload = vec![0u8; len];
            if len > 0 {
                server
                    .read_exact(&mut payload)
                    .await
                    .expect("read frame payload");
            }
            if frame_type == 0x04 && (flags & 0x01) == 0 {
                server
                    .write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
                    .await
                    .expect("write settings ack");
            } else if frame_type == 0x01 {
                return stream_id;
            }
        }
    }

    async fn raw_h2_request_error<F, Fut>(server_action: F) -> hyper::Error
    where
        F: FnOnce(tokio::io::DuplexStream, tokio::sync::oneshot::Receiver<()>) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(server_action(server_io, done_rx));

        let (mut send_request, conn) = hyper::client::conn::http2::handshake(
            hyper_util::rt::TokioExecutor::new(),
            hyper_util::rt::TokioIo::new(client_io),
        )
        .await
        .expect("h2 handshake");
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://weft.local/test")
            .body(http_body_util::Full::new(Bytes::new()))
            .expect("request");
        let err = send_request
            .send_request(req)
            .await
            .expect_err("server must terminate stream with error");
        let _ = done_tx.send(());
        let _ = server.await;
        let _ = conn_task.await;
        err
    }

    #[tokio::test]
    async fn is_unprocessed_h2_goaway_classification() {
        use tokio::io::AsyncWriteExt;

        let make_req = || {
            http::Request::builder()
                .method(http::Method::POST)
                .uri("http://weft.local/test")
                .body(http_body_util::Full::new(Bytes::new()))
                .expect("request")
        };

        // 1. Pre-dispatch Envelope::drop: canceled("connection closed") -> true;
        //    non-"connection closed" canceled("connection was not ready") -> false;
        //    ChannelClosed (`is_closed()`) -> true.
        {
            let (client_io, mut server_io) = tokio::io::duplex(64 * 1024);
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let _ = server_io
                    .write_all(&[0, 0, 0, 0x04, 0x00, 0, 0, 0, 0])
                    .await;
                let _ = done_rx.await;
            });

            let (mut send_request, conn) = hyper::client::conn::http2::handshake(
                hyper_util::rt::TokioExecutor::new(),
                hyper_util::rt::TokioIo::new(client_io),
            )
            .await
            .expect("h2 handshake");

            // Queue a request while conn is not being polled, then drop conn so Envelope::drop
            // fires `Error::new_canceled().with("connection closed")`.
            let queued_fut = send_request.send_request(make_req());
            drop(conn);

            let canceled_closed = queued_fut.await.expect_err("queued request must fail");
            assert!(canceled_closed.is_canceled());
            assert_eq!(
                std::error::Error::source(&canceled_closed)
                    .expect("canceled source")
                    .to_string(),
                "connection closed"
            );
            let wrapped =
                ConnectError::unavailable_from_transport("h2 send failed", canceled_closed);
            assert!(
                is_unprocessed_h2_goaway(&wrapped),
                "pre-dispatch canceled(connection closed) must be retryable"
            );

            // Arbitrary other is_canceled() ("connection was not ready") must NOT match.
            let canceled_not_ready = send_request
                .send_request(make_req())
                .await
                .expect_err("post-drop send_request must fail");
            assert!(canceled_not_ready.is_canceled());
            assert_eq!(
                std::error::Error::source(&canceled_not_ready)
                    .expect("canceled source")
                    .to_string(),
                "connection was not ready"
            );
            let wrapped =
                ConnectError::unavailable_from_transport("h2 send failed", canceled_not_ready);
            assert!(
                !is_unprocessed_h2_goaway(&wrapped),
                "non-'connection closed' cancellation must not match"
            );

            // ChannelClosed (`is_closed()`) -> true.
            let closed = send_request
                .ready()
                .await
                .expect_err("closed ready must fail");
            assert!(closed.is_closed());
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", closed);
            assert!(
                is_unprocessed_h2_goaway(&wrapped),
                "hyper ChannelClosed must be retryable"
            );

            let _ = done_tx.send(());
            let _ = server.await;
        }

        // 2. RFC 9113 REFUSED_STREAM -> true.
        {
            let hyper_err = raw_h2_request_error(|mut server, done_rx| async move {
                let sid = h2_read_first_headers(&mut server).await;
                let mut frame = [0u8; 13];
                frame[2] = 4;
                frame[3] = 0x03; // RST_STREAM
                frame[5..9].copy_from_slice(&sid.to_be_bytes());
                frame[9..13].copy_from_slice(&7u32.to_be_bytes()); // REFUSED_STREAM
                server.write_all(&frame).await.expect("write rst_stream");
                let _ = done_rx.await;
            })
            .await;
            assert!(
                std::error::Error::source(&hyper_err)
                    .expect("h2 source")
                    .to_string()
                    .contains("refused stream before processing any application logic")
            );
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", hyper_err);
            assert!(
                is_unprocessed_h2_goaway(&wrapped),
                "REFUSED_STREAM must be retryable"
            );
        }

        // 3. Local h2 `user error: rejected` under hyper::Error -> true.
        {
            let (client_io, mut server_io) = tokio::io::duplex(64 * 1024);
            let (err_tx, err_rx) = tokio::sync::oneshot::channel();
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let _sid = h2_read_first_headers(&mut server_io).await;
                let _ = err_tx.send(std::io::Error::other("user error: rejected"));
                let _ = done_rx.await;
            });

            let io = InjectReadErrIo {
                inner: client_io,
                err_rx: Some(err_rx),
            };
            let (mut send_request, conn) = hyper::client::conn::http2::handshake(
                hyper_util::rt::TokioExecutor::new(),
                hyper_util::rt::TokioIo::new(io),
            )
            .await
            .expect("h2 handshake");
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });

            let hyper_err = send_request
                .send_request(make_req())
                .await
                .expect_err("injected h2 user error: rejected must fail");
            let _ = done_tx.send(());
            let _ = server.await;
            let _ = conn_task.await;

            assert!(
                std::error::Error::source(&hyper_err)
                    .expect("h2 source")
                    .to_string()
                    .contains("user error: rejected")
            );
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", hyper_err);
            assert!(
                is_unprocessed_h2_goaway(&wrapped),
                "h2 user error: rejected must be retryable"
            );
        }

        // 4. Remote GOAWAY(NO_ERROR) (`connection error received: not a result of an error`) -> false!
        //    In Hyper 1.11.1, remote GOAWAY(NO_ERROR) does not prove the stream was unprocessed.
        {
            let hyper_err = raw_h2_request_error(|mut server, done_rx| async move {
                let _sid = h2_read_first_headers(&mut server).await;
                let mut frame = [0u8; 17];
                frame[2] = 8;
                frame[3] = 0x07; // GOAWAY (stream_id=0, last_stream_id=0, error_code=NO_ERROR)
                server.write_all(&frame).await.expect("write goaway");
                let _ = done_rx.await;
            })
            .await;
            assert!(
                std::error::Error::source(&hyper_err)
                    .expect("h2 source")
                    .to_string()
                    .contains("connection error received: not a result of an error")
            );
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", hyper_err);
            assert!(
                !is_unprocessed_h2_goaway(&wrapped),
                "remote GOAWAY(NO_ERROR) must NOT be retried"
            );
        }

        // 5. Server RST_STREAM(INTERNAL_ERROR) -> false.
        {
            let hyper_err = raw_h2_request_error(|mut server, done_rx| async move {
                let sid = h2_read_first_headers(&mut server).await;
                let mut frame = [0u8; 13];
                frame[2] = 4;
                frame[3] = 0x03; // RST_STREAM
                frame[5..9].copy_from_slice(&sid.to_be_bytes());
                frame[9..13].copy_from_slice(&2u32.to_be_bytes()); // INTERNAL_ERROR
                server.write_all(&frame).await.expect("write rst_stream");
                let _ = done_rx.await;
            })
            .await;
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", hyper_err);
            assert!(
                !is_unprocessed_h2_goaway(&wrapped),
                "server INTERNAL_ERROR must NOT be retried"
            );
        }

        // 6. Post-dispatch abrupt EOF -> false.
        {
            let hyper_err = raw_h2_request_error(|mut server, _done_rx| async move {
                let _sid = h2_read_first_headers(&mut server).await;
                drop(server);
            })
            .await;
            let wrapped = ConnectError::unavailable_from_transport("h2 send failed", hyper_err);
            assert!(
                !is_unprocessed_h2_goaway(&wrapped),
                "post-dispatch abrupt EOF must NOT be retried"
            );
        }

        // 7. Non-hyper error sources carrying matching substrings -> false (`saw_hyper` required).
        for msg in [
            "refused stream before processing any application logic",
            "user error: rejected",
            "connection closed",
        ] {
            let err = ConnectError::unavailable_from_transport(
                "h2 send failed",
                std::io::Error::other(msg),
            );
            assert!(
                !is_unprocessed_h2_goaway(&err),
                "non-hyper source {msg:?} must not match"
            );
        }
    }
}
