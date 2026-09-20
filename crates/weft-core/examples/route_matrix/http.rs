//! HTTPS over the public SDK SOCKS transport, with explicit per-hop accounting.
use super::{
    Result,
    budget::{Budget, Metered},
    emit, input,
    process::Process,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio_rustls::TlsConnector;
use weft_route_client::{CancellationToken, RouteClient, Url};

pub struct Response {
    pub status: http::StatusCode,
    pub headers: http::HeaderMap,
    pub bytes: Vec<u8>,
    pub url: Url,
    pub redirects: usize,
}

pub struct Http {
    pub budget: Arc<Budget>,
    connector: TlsConnector,
}
pub struct Get<'a> {
    pub role: &'static str,
    pub target: &'a str,
    pub headers: &'a BTreeMap<String, String>,
    pub range: Option<&'a input::Slice>,
    pub exit_ref: &'a str,
}
impl Http {
    pub fn new(budget: Arc<Budget>) -> Result<Self> {
        let roots = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| "target_tls_config")?
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            budget,
            connector: TlsConnector::from(Arc::new(tls)),
        })
    }

    pub async fn get(
        &self,
        process: &Process,
        cancellation: &CancellationToken,
        request: Get<'_>,
    ) -> Result<Response> {
        let Get {
            role,
            target,
            headers,
            range,
            exit_ref,
        } = request;
        let original = input::url(target)?;
        let mut url = original.clone();
        for hop in 0..=10 {
            self.budget.admit()?;
            let token = cancellation.child_token();
            let _cancel_on_drop = token.clone().drop_guard();
            let operation = self.hop(
                process,
                &token,
                url.clone(),
                headers,
                url.origin() == original.origin(),
                range,
            );
            let result = tokio::time::timeout(Duration::from_secs(20), operation)
                .await
                .map_err(|_| "http_deadline")
                .and_then(|v| v);
            emit(
                json!({"event":"http_hop", "role":role, "hop":hop, "lease_id":process.lease.lease_id,
                "node_id":process.lease.node_id, "node_revision":process.lease.node_revision,
                "generation":process.lease.engine_generation, "exit_ref":exit_ref,
                "live_chain":result.is_ok(), "status":result.as_ref().ok().map(|r|r.status.as_u16()),
                "error":result.as_ref().err(), "target_stream_bytes_total":self.budget.snapshot().1}),
            );
            let mut response = result?;
            if matches!(response.status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                if hop == 10 {
                    return Err("redirect_limit");
                }
                let location = response
                    .headers
                    .get(http::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or("redirect_location")?;
                url = input::url(url.join(location).map_err(|_| "redirect_url")?.as_str())?;
            } else {
                response.redirects = hop;
                return Ok(response);
            }
        }
        Err("redirect_limit")
    }

    async fn hop(
        &self,
        process: &Process,
        token: &CancellationToken,
        url: Url,
        headers: &BTreeMap<String, String>,
        scoped: bool,
        range: Option<&input::Slice>,
    ) -> Result<Response> {
        let client =
            RouteClient::new(process.lease.clone(), token.clone()).map_err(|_| "sdk_client")?;
        let host = url.host_str().ok_or("http_host")?;
        let port = url.port_or_known_default().ok_or("http_port")?;
        let stream = client
            .connect_tcp(host, port)
            .await
            .map_err(|_| "sdk_connect")?;
        let name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|_| "target_tls_name")?;
        let stream = tokio::select! { biased;
            _ = token.cancelled() => return Err("http_cancelled"),
            result = self.connector.connect(name, Metered::new(stream, self.budget.clone())) => result.map_err(|_| "target_tls")?,
        };
        // Target TLS has completed, so the engine tracker must contain this live connection.
        process.chain(host, port, None).await?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake::<_, Empty<Bytes>>(TokioIo::new(stream))
                .await
                .map_err(|_| "http_handshake")?;
        let cancellation = token.clone();
        let mut task = tokio::spawn(async move {
            tokio::select! { biased;
                _ = cancellation.cancelled() => {},
                _ = connection => {},
            }
        });
        let exchange = async {
            let uri = match url.query() {
                Some(query) => format!("{}?{query}", url.path()),
                None => url.path().to_owned(),
            };
            let authority = match url.port() {
                Some(port) => format!("{}:{port}", url.host().ok_or("http_host")?),
                None => url.host().ok_or("http_host")?.to_string(),
            };
            let mut request = http::Request::builder()
                .method(http::Method::GET)
                .uri(uri)
                .header(http::header::HOST, authority)
                .header(http::header::ACCEPT_ENCODING, "identity");
            if scoped {
                for (name, value) in headers {
                    request = request.header(name, value);
                }
            }
            if let Some(slice) = range {
                request = request.header(
                    http::header::RANGE,
                    format!("bytes={}-{}", slice.start, slice.end()?),
                );
            }
            let request = request
                .body(Empty::<Bytes>::new())
                .map_err(|_| "http_request")?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|_| "http_send")?;
            let (parts, mut body) = response.into_parts();
            if parts
                .headers
                .get(http::header::CONTENT_ENCODING)
                .is_some_and(|v| v != "identity")
            {
                return Err("encoded_body_rejected");
            }
            let mut bytes = Vec::new();
            while let Some(frame) = body.frame().await {
                if let Ok(data) = frame.map_err(|_| "http_body")?.into_data() {
                    if data.len() > (64 * 1024_usize).saturating_sub(bytes.len()) {
                        return Err("http_body_limit");
                    }
                    bytes.extend_from_slice(&data);
                }
            }
            Ok(Response {
                status: parts.status,
                headers: parts.headers,
                bytes,
                url,
                redirects: 0,
            })
        };
        let result = tokio::select! { biased;
            _ = token.cancelled() => Err("http_cancelled"),
            result = exchange => result,
        };
        token.cancel();
        // The cancellation guard also ends the task if the outer deadline drops this future.
        if tokio::time::timeout(Duration::from_secs(1), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
            return Err("http_task_shutdown");
        }
        result
    }
}

pub fn expect(response: &Response, expected: &input::Expect) -> Result<()> {
    if response.status != http::StatusCode::OK {
        return Err("business_status");
    }
    match expected {
        input::Expect::Blake3 { hash }
            if blake3::hash(&response.bytes).to_hex().as_str() == hash =>
        {
            Ok(())
        }
        input::Expect::Json { pointer, equals } => {
            let value: serde_json::Value =
                serde_json::from_slice(&response.bytes).map_err(|_| "business_json")?;
            if value.pointer(pointer) == Some(equals) {
                Ok(())
            } else {
                Err("business_json_mismatch")
            }
        }
        _ => Err("business_hash_mismatch"),
    }
}

pub fn range(response: &Response, slice: &input::Slice) -> Result<()> {
    if response.status != http::StatusCode::PARTIAL_CONTENT
        || response.bytes.len() as u64 != slice.length
        || blake3::hash(&response.bytes).to_hex().as_str() != slice.blake3
    {
        return Err("range_status_length_or_hash");
    }
    let value = response
        .headers
        .get(http::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .ok_or("content_range")?;
    let prefix = format!("bytes {}-{}/", slice.start, slice.end()?);
    let total = value
        .strip_prefix(&prefix)
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or("content_range")?;
    if total <= slice.end()? {
        return Err("content_range");
    }
    Ok(())
}
