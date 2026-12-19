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
            if hyper_err.is_closed() {
                return true;
            }
        } else if saw_hyper {
            // Strictly match RFC 9113 guaranteed-unprocessed HTTP/2 shutdown errors
            // (REFUSED_STREAM, GOAWAY NO_ERROR, or local send rejection) so mutating
            // RPCs are never replayed after a server may have begun processing them.
            let msg = cur.to_string();
            if msg.contains("refused stream before processing any application logic")
                || msg.contains("connection error received: not a result of an error")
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
        let shutdown_first_srv = shutdown_first.clone();
        let conn_count_srv = conn_count.clone();

        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = conn_count_srv.fetch_add(1, Ordering::AcqRel);
                let shutdown_notify = shutdown_first_srv.clone();
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let service = hyper::service::service_fn(move |_req| async move {
                        Ok::<_, Infallible>(http::Response::new(
                            http_body_util::Full::new(Bytes::from_static(b"ok")),
                        ))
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

        // Trigger graceful shutdown on connection #0 while hammering concurrent requests.
        shutdown_first.notify_one();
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
}
