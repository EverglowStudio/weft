use crate::{CacheError, CacheResult, CancellationToken, Manifest, ReadPeer};
use connectrpc::client::ClientTransport;
use http::{Request, StatusCode, Uri, header};
use http_body_util::{BodyExt, Empty};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use weft_core::{
    file_reads::ReadTicket,
    files::{CHUNK_SIZE, FileClient, FileError, FileRemote, MAX_MANIFEST_PAGE_CHUNKS},
    transport::Transport,
};

/// Reuses the pairing's transport, TLS trust and authentication. No second HTTP client or routes.
pub(crate) struct Remote {
    manifest: Manifest,
    peer: ReadPeer,
    rpc: FileClient,
    transport: Transport,
    base: Uri,
    headers: http::HeaderMap,
    ttl: u32,
    ticket: Mutex<Option<ReadTicket>>,
}

impl Remote {
    pub fn new(manifest: Manifest, peer: ReadPeer, ttl: u32) -> CacheResult<Arc<Self>> {
        manifest.validate()?;
        if !(1..=300).contains(&ttl) {
            return Err(CacheError::Invalid("ticket TTL must be 1..=300 seconds"));
        }
        let (transport, config) = peer
            .client()
            .connection()
            .ok_or(CacheError::Invalid("remote HTTP client required"))?;
        if !matches!(transport, Transport::Http(_))
            || !matches!(config.base_uri().scheme_str(), Some("http" | "https"))
            || config.base_uri().authority().is_none()
        {
            return Err(CacheError::Invalid("remote HTTP origin required"));
        }
        Ok(Arc::new(Self {
            manifest,
            peer,
            rpc: FileClient::new(transport.clone(), config.clone()),
            transport,
            base: config.base_uri().clone(),
            headers: config.default_headers().clone(),
            ttl,
            ticket: Mutex::new(None),
        }))
    }

    pub async fn read(
        &self,
        index: u64,
        stop: &CancellationToken,
    ) -> CacheResult<(Vec<u8>, [u8; 32])> {
        let lifetime = self.peer.client().lifetime();
        // Every request includes manifest-page and body work in one fixed deadline. Expiry alone
        // permits one same-hash renewal; no redirect, alternate origin, or new Item lookup occurs.
        tokio::select! {
            biased;
            _ = lifetime.cancelled() => Err(CacheError::Closed),
            result = tokio::time::timeout(Duration::from_secs(30), self.fetch(index)) => {
                result.map_err(|_| CacheError::Source(Arc::new(FileError::Remote(
                    weft_core::ConnectError::deadline_exceeded("cache read deadline")))))?
            },
            _ = stop.cancelled() => Err(CacheError::Cancelled),
        }
    }

    async fn ticket(&self, expired: Option<&str>) -> CacheResult<ReadTicket> {
        let mut saved = self.ticket.lock().await;
        if let Some(ticket) = saved.as_ref()
            && expired != Some(ticket.path.as_str())
        {
            return Ok(ticket.clone());
        }
        let ticket = self.rpc.open_read(&self.manifest.hash, self.ttl).await?;
        if ticket.hash != self.manifest.hash
            || ticket.size != self.manifest.size
            || ticket.etag != format!("\"{}\"", self.manifest.hash)
        {
            return Err(CacheError::Integrity(
                "renewed ticket changed pinned identity",
            ));
        }
        *saved = Some(ticket.clone());
        Ok(ticket)
    }

    async fn fetch(&self, index: u64) -> CacheResult<(Vec<u8>, [u8; 32])> {
        let len = self.manifest.chunk_len(index)?;
        self.peer.verify().await?;
        let summary = self.rpc.manifest(&self.manifest.hash).await?;
        if summary != self.manifest {
            return Err(CacheError::Integrity("remote hash/size changed"));
        }
        let start_page = index / MAX_MANIFEST_PAGE_CHUNKS as u64 * MAX_MANIFEST_PAGE_CHUNKS as u64;
        let page = self
            .rpc
            .manifest_page(&self.manifest.hash, start_page)
            .await?;
        page.validate(&self.manifest, start_page)?;
        let digest = page.chunk_hashes[(index - start_page) as usize];
        let start = index
            .checked_mul(CHUNK_SIZE as u64)
            .ok_or(CacheError::Invalid("chunk offset"))?;
        let end = start + len as u64 - 1;
        let mut ticket = self.ticket(None).await?;
        for attempt in 0..2 {
            let uri = Uri::builder()
                .scheme(
                    self.base
                        .scheme()
                        .cloned()
                        .ok_or(CacheError::Invalid("origin scheme"))?,
                )
                .authority(
                    self.base
                        .authority()
                        .cloned()
                        .ok_or(CacheError::Invalid("origin authority"))?,
                )
                .path_and_query(ticket.path.as_str())
                .build()
                .map_err(|_| CacheError::Invalid("ticket path"))?;
            let mut request = Request::get(uri)
                .body(
                    Empty::<bytes::Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .map_err(|_| CacheError::Invalid("HTTP request"))?;
            *request.headers_mut() = self.headers.clone();
            request.headers_mut().insert(
                header::RANGE,
                format!("bytes={start}-{end}")
                    .parse()
                    .map_err(|_| CacheError::Worker)?,
            );
            request.headers_mut().insert(
                header::IF_MATCH,
                ticket
                    .etag
                    .parse()
                    .map_err(|_| CacheError::Integrity("ticket ETag"))?,
            );
            request.headers_mut().insert(
                header::ACCEPT_ENCODING,
                http::HeaderValue::from_static("identity"),
            );
            let response = self
                .transport
                .send(request)
                .await
                .map_err(FileError::from)?;
            if matches!(
                response.status(),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
            ) && attempt == 0
            {
                // Release the failed response body before renewing under the same control plane.
                drop(response);
                ticket = self.ticket(Some(&ticket.path)).await?;
                continue;
            }
            if response.status() != StatusCode::PARTIAL_CONTENT {
                return Err(CacheError::Http(response.status().as_u16()));
            }
            {
                // End the response borrow before awaiting its Send, non-Sync body.
                let expected_range = format!("bytes {start}-{end}/{}", self.manifest.size);
                let value = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
                if value(header::ETAG) != Some(ticket.etag.as_str())
                    || value(header::CONTENT_RANGE) != Some(expected_range.as_str())
                    || value(header::CONTENT_LENGTH).and_then(|v| v.parse::<usize>().ok())
                        != Some(len)
                    || value(header::CONTENT_ENCODING).is_some_and(|v| v != "identity")
                {
                    return Err(CacheError::Integrity("HTTP Range identity or bounds"));
                }
            }
            let mut body = response.into_body();
            let mut bytes = Vec::with_capacity(len);
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(FileError::from)?;
                if let Ok(data) = frame.into_data() {
                    if data.len() > len - bytes.len() {
                        return Err(CacheError::Integrity("oversized HTTP chunk"));
                    }
                    bytes.extend_from_slice(&data);
                }
            }
            if bytes.len() != len {
                return Err(CacheError::Integrity("short HTTP chunk"));
            }
            if blake3::hash(&bytes).as_bytes() != &digest {
                return Err(CacheError::Integrity("WEFTFL02 chunk hash"));
            }
            return Ok((bytes, digest));
        }
        Err(CacheError::Worker)
    }
}
