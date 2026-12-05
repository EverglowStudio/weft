//! Cross-platform read-only ticket control plane sharing Client lifetimes, authenticated transports, and Connect codecs.
//! WASM does not depend on native CAS/disk modules; the host's standard HTTP player handles media bytes.
use crate::{
    client::{Backend, Client},
    proto::weft::files::v1 as wire,
};
use connectrpc::{
    ConnectError,
    client::{CallOptions, ClientTransport},
};
use std::time::Duration;

pub const MAX_FILE_SIZE: u64 = weft_storage::items::MAX_ITEM_FILE_BYTES;
pub const MAX_READ_TTL_SECONDS: u32 = 300;
const OPEN_READ_TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_TICKET_MESSAGE: usize = 1024;

/// Do not derive Debug, to keep bearer capability paths out of Rust logs.
#[derive(Clone)]
pub struct ReadTicket {
    pub path: String,
    pub hash: String,
    pub size: u64,
    pub etag: String,
    pub expires_unix_ms: u64,
}

impl Client {
    /// Share the existing peer/IPC transport, default authentication headers, and close/cancellation statistics.
    /// Direct has no HTTP listener to expose, so it cannot issue a player URL.
    pub async fn file_open_read(
        &self,
        hash: &str,
        ttl_seconds: u32,
    ) -> Result<ReadTicket, ConnectError> {
        self.run(async {
            validate_request(hash, ttl_seconds)?;
            let Backend::Rpc(rpc) = &self.backend else {
                return Err(ConnectError::unimplemented(
                    "direct client has no HTTP file endpoint",
                ));
            };
            let files = wire::FileServiceClient::new(rpc.transport.clone(), rpc.config().clone());
            request_ticket(&files, hash, ttl_seconds).await
        })
        .await
    }
}

/// Native FileClient and cross-platform Client share argument/response validation and request deadlines.
pub(crate) async fn request_ticket<T>(
    rpc: &wire::FileServiceClient<T>,
    hash: &str,
    ttl_seconds: u32,
) -> Result<ReadTicket, ConnectError>
where
    T: ClientTransport,
    <T::ResponseBody as http_body::Body>::Error: std::fmt::Display,
{
    validate_request(hash, ttl_seconds)?;
    let mut rpc = rpc.clone();
    *rpc.config_mut() = rpc
        .config()
        .clone()
        .with_default_max_message_size(MAX_TICKET_MESSAGE)
        .with_default_element_memory_limit(MAX_TICKET_MESSAGE * 2);
    let request = wire::OpenReadRequest {
        hash: hash.to_owned(),
        ttl_seconds,
        ..Default::default()
    };
    // Both the wire-level Connect deadline and the local deadline are bounded; the local timeout also covers waiting for headers.
    let value = crate::timeout(
        OPEN_READ_TIMEOUT,
        rpc.open_read_with_options(
            request,
            CallOptions::default().with_timeout(OPEN_READ_TIMEOUT),
        ),
    )
    .await??
    .into_owned();
    validate_ticket(value, hash)
}

fn validate_request(hash: &str, ttl_seconds: u32) -> Result<(), ConnectError> {
    if !lower_hex_64(hash) {
        return Err(ConnectError::invalid_argument(
            "hash must be 64 lowercase hexadecimal characters",
        ));
    }
    if !(1..=MAX_READ_TTL_SECONDS).contains(&ttl_seconds) {
        return Err(ConnectError::invalid_argument(
            "read ticket TTL must be in 1..=300 seconds",
        ));
    }
    Ok(())
}

fn lower_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate_ticket(value: wire::ReadTicket, hash: &str) -> Result<ReadTicket, ConnectError> {
    let prefix = format!("/weft/files/{hash}?cap=");
    let valid_path = value
        .path
        .strip_prefix(prefix.as_str())
        .is_some_and(lower_hex_64);
    if value.hash != hash
        || value.size > MAX_FILE_SIZE
        || value.etag != format!("\"{hash}\"")
        || value.expires_unix_ms == 0
        || !valid_path
    {
        return Err(ConnectError::data_loss(
            "remote read ticket identity or bounds",
        ));
    }
    // Expiry is enforced by the server's monotonic clock; clients do not extend or refresh tickets to compensate for clock skew.
    Ok(ReadTicket {
        path: value.path,
        hash: value.hash,
        size: value.size,
        etag: value.etag,
        expires_unix_ms: value.expires_unix_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire_ticket() -> wire::ReadTicket {
        let hash = "a".repeat(64);
        wire::ReadTicket {
            path: format!("/weft/files/{hash}?cap={}", "b".repeat(64)),
            etag: format!("\"{hash}\""),
            hash,
            size: 17,
            expires_unix_ms: 1,
            ..Default::default()
        }
    }

    #[test]
    fn client_rejects_invalid_request_before_rpc() {
        for hash in ["", "../source", &"A".repeat(64), &"0".repeat(63)] {
            assert!(validate_request(hash, 60).is_err());
        }
        for ttl in [0, 301, u32::MAX] {
            assert!(validate_request(&"a".repeat(64), ttl).is_err());
        }
        assert!(validate_request(&"a".repeat(64), 1).is_ok());
        assert!(validate_request(&"a".repeat(64), 300).is_ok());
    }

    #[test]
    fn client_never_accepts_another_origin_blob_or_path_alias() {
        let hash = "a".repeat(64);
        let good = wire_ticket();
        assert!(validate_ticket(good.clone(), &hash).is_ok());
        for path in [
            format!("https://other.example{}", good.path),
            format!("//other.example{}", good.path),
            good.path.replace(&hash, &"c".repeat(64)),
            good.path.replace("/weft/files/", "/weft/files/../files/"),
            good.path.replace("cap=", "cap=%62"),
            format!("{}&extra=1", good.path),
            format!("{}#fragment", good.path),
        ] {
            let mut value = good.clone();
            value.path = path;
            assert!(validate_ticket(value, &hash).is_err());
        }
        for change in 0..4 {
            let mut value = good.clone();
            match change {
                0 => value.hash = "c".repeat(64),
                1 => value.size = MAX_FILE_SIZE + 1,
                2 => value.etag = format!("W/{}", value.etag),
                _ => value.expires_unix_ms = 0,
            }
            assert!(validate_ticket(value, &hash).is_err());
        }
    }

    #[test]
    fn ticket_sizes_preserve_large_file_offsets_without_allocating_content() {
        let hash = "a".repeat(64);
        for size in [8 * 1024 * 1024 + 1, u64::from(u32::MAX) + 17, MAX_FILE_SIZE] {
            let mut value = wire_ticket();
            value.size = size;
            assert_eq!(validate_ticket(value, &hash).unwrap().size, size);
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn direct_and_closed_clients_do_not_issue_tickets_or_leak_active_calls() {
        use std::sync::atomic::Ordering;
        let owner = crate::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let client = Client::direct(owner.clone());
        let error = client
            .file_open_read(&"a".repeat(64), 60)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, crate::ErrorCode::Unimplemented);
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
        assert!(client.close().await);
        let error = client
            .file_open_read(&"a".repeat(64), 60)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, crate::ErrorCode::FailedPrecondition);
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
        owner.close().await.unwrap();
    }
}
