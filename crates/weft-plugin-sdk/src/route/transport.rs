use super::{RouteClientError as Error, RouteEndpoint, RouteLease};
use bytes::Bytes;
use std::{sync::Arc, time::Duration};
use tokio::{io::DuplexStream, net::TcpStream};
use tokio_socks::tcp::Socks5Stream;

pub use reqwest::{Method, StatusCode, Url, header};
pub use tokio_util::sync::CancellationToken;

pub const MEDIA_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_IN_FLIGHT_CHUNKS: usize = 8;
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// No raw reqwest client is exposed: all requests, redirects and reads check revocation.
#[derive(Clone)]
pub struct RouteClient {
    lease: Arc<RouteLease>,
    stop: CancellationToken,
    http: reqwest::Client,
}

impl RouteClient {
    pub fn new(lease: RouteLease, cancellation: CancellationToken) -> Result<Self, Error> {
        lease.validate()?;
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .connect_timeout(DEFAULT_REQUEST_TIMEOUT)
            .timeout(DEFAULT_REQUEST_TIMEOUT)
            .pool_max_idle_per_host(2)
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if !matches!(attempt.url().scheme(), "http" | "https")
                    || (attempt.url().scheme() == "http"
                        && attempt
                            .previous()
                            .last()
                            .is_some_and(|url| url.scheme() == "https"))
                {
                    attempt.error("unsupported redirect")
                } else if attempt.previous().len() >= 10 {
                    attempt.error("too many redirects")
                } else {
                    attempt.follow()
                }
            }));
        if let RouteEndpoint::Mixed { address } = lease.endpoint {
            let proxy = reqwest::Proxy::all(format!("http://{address}"))
                .map_err(|_| Error::Invalid)?
                .no_proxy(None);
            builder = builder.proxy(proxy);
        }
        Ok(Self {
            lease: Arc::new(lease),
            stop: cancellation,
            http: builder.build().map_err(|_| Error::Transport)?,
        })
    }

    pub fn lease(&self) -> &RouteLease {
        &self.lease
    }

    pub fn request(&self, method: Method, url: Url) -> Result<RouteRequest, Error> {
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(Error::Invalid);
        }
        if self.stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(RouteRequest {
            inner: self.http.request(method, url),
            stop: self.stop.clone(),
            lease: self.lease.clone(),
        })
    }

    /// Domain names are sent to SOCKS5 without local target DNS resolution.
    /// A bounded relay owns the socket so revocation closes even an idle stream.
    pub async fn connect_tcp(&self, host: &str, port: u16) -> Result<DuplexStream, Error> {
        if host.is_empty() || host.len() > 253 || host.chars().any(char::is_control) || port == 0 {
            return Err(Error::Invalid);
        }
        let connect = async {
            match self.lease.endpoint {
                RouteEndpoint::Direct => TcpStream::connect((host, port))
                    .await
                    .map_err(|_| Error::Transport),
                RouteEndpoint::Mixed { address } => Socks5Stream::connect(address, (host, port))
                    .await
                    .map(Socks5Stream::into_inner)
                    .map_err(|_| Error::Transport),
            }
        };
        let mut socket = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Cancelled),
            result = tokio::time::timeout(DEFAULT_REQUEST_TIMEOUT, connect) => result.map_err(|_| Error::Deadline)??,
        };
        let (stream, mut relay) = tokio::io::duplex(MEDIA_CHUNK_BYTES);
        let stop = self.stop.clone();
        tokio::spawn(async move {
            tokio::select! { biased;
                _ = stop.cancelled() => {},
                _ = tokio::io::copy_bidirectional(&mut relay, &mut socket) => {},
            }
        });
        Ok(stream)
    }
}

pub struct RouteRequest {
    inner: reqwest::RequestBuilder,
    stop: CancellationToken,
    lease: Arc<RouteLease>,
}

impl RouteRequest {
    pub fn headers(mut self, headers: header::HeaderMap) -> Self {
        self.inner = self.inner.headers(headers);
        self
    }

    pub fn bearer_auth(mut self, token: &str) -> Self {
        self.inner = self.inner.bearer_auth(token);
        self
    }

    pub fn basic_auth(mut self, username: &str, password: &str) -> Self {
        self.inner = self.inner.basic_auth(username, Some(password));
        self
    }

    pub fn body(mut self, body: Vec<u8>) -> Self {
        self.inner = self.inner.body(body);
        self
    }

    pub fn json<T: serde::Serialize + ?Sized>(mut self, body: &T) -> Self {
        self.inner = self.inner.json(body);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || timeout > MAX_REQUEST_TIMEOUT {
            return Err(Error::Invalid);
        }
        self.inner = self.inner.timeout(timeout);
        Ok(self)
    }

    pub async fn send(self) -> Result<RouteResponse, Error> {
        let response = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Cancelled),
            response = self.inner.send() => response.map_err(transport_error)?,
        };
        Ok(RouteResponse::start(
            response,
            self.stop.child_token(),
            self.lease,
        ))
    }
}

pub struct RouteResponse {
    status: StatusCode,
    headers: header::HeaderMap,
    url: Url,
    content_length: Option<u64>,
    body: tokio::sync::mpsc::Receiver<Result<Bytes, Error>>,
    stop: CancellationToken,
    lease: Arc<RouteLease>,
    failure: Option<Error>,
}

impl RouteResponse {
    fn start(
        mut response: reqwest::Response,
        stop: CancellationToken,
        lease: Arc<RouteLease>,
    ) -> Self {
        let (send, body) = tokio::sync::mpsc::channel(MAX_IN_FLIGHT_CHUNKS);
        let value = Self {
            status: response.status(),
            headers: response.headers().clone(),
            url: response.url().clone(),
            content_length: response.content_length(),
            body,
            stop: stop.clone(),
            lease,
            failure: None,
        };
        // The pump closes even an unpolled HTTP body on revocation and applies bounded backpressure.
        tokio::spawn(async move {
            loop {
                let chunk = tokio::select! { biased;
                    _ = stop.cancelled() => return,
                    chunk = response.chunk() => chunk,
                };
                match chunk {
                    Ok(Some(mut chunk)) => {
                        while !chunk.is_empty() {
                            let part = chunk.split_to(chunk.len().min(MEDIA_CHUNK_BYTES));
                            tokio::select! { biased;
                                _ = stop.cancelled() => return,
                                result = send.send(Ok(part)) => if result.is_err() { return; },
                            }
                        }
                    }
                    Ok(None) => return,
                    Err(error) => {
                        tokio::select! { biased;
                            _ = stop.cancelled() => {},
                            _ = send.send(Err(transport_error(error))) => {},
                        }
                        return;
                    }
                }
            }
        });
        value
    }

    pub fn lease(&self) -> &RouteLease {
        &self.lease
    }
    pub fn status(&self) -> StatusCode {
        self.status
    }
    pub fn headers(&self) -> &header::HeaderMap {
        &self.headers
    }
    pub fn url(&self) -> &Url {
        &self.url
    }

    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        if self.stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Cancelled),
            result = self.body.recv() => result,
        };
        match result {
            Some(Ok(chunk)) => Ok(Some(chunk)),
            Some(Err(error)) => {
                self.failure = Some(error.clone());
                Err(error)
            }
            None => Ok(None),
        }
    }

    pub async fn bytes(mut self, limit: usize) -> Result<Vec<u8>, Error> {
        if self.content_length.is_some_and(|size| size > limit as u64) {
            return Err(Error::TooLarge);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(Error::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

impl Drop for RouteResponse {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn transport_error(error: reqwest::Error) -> Error {
    // reqwest errors can contain credentials, URLs and response text.
    if error.is_timeout() {
        Error::Deadline
    } else {
        Error::Transport
    }
}
