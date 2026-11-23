//! MTProto intermediate transport + unencrypted req_pq_multi/resPQ only.
//! This proves a SOCKS-routed nonce exchange, not account authentication.
use super::{
    Result,
    budget::{Budget, Metered},
    emit,
    input::Mtproto,
    process::Process,
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use weft_route_client::{CancellationToken, RouteClient};

pub struct Session {
    stream: Metered<DuplexStream>,
    cancellation: CancellationToken,
    budget: Arc<Budget>,
    last_message_id: u64,
    tracker: Option<String>,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}
impl Session {
    pub async fn open(
        process: &Process,
        target: &Mtproto,
        budget: Arc<Budget>,
        exit_ref: &str,
    ) -> Result<Self> {
        budget.admit()?;
        // Deliberately independent of permit cancellation: EOF must come from the
        // owned engine's shutdown, rather than merely the SDK cancelling its relay.
        let token = CancellationToken::new();
        let guard = token.clone().drop_guard();
        let client =
            RouteClient::new(process.lease.clone(), token.clone()).map_err(|_| "sdk_client")?;
        let stream = client
            .connect_tcp(&target.host, target.port)
            .await
            .map_err(|_| "socks_connect")?;
        let mut session = Self {
            stream: Metered::new(stream, budget.clone()),
            cancellation: token,
            budget,
            last_message_id: 0,
            tracker: None,
        };
        session
            .stream
            .write_all(&[0xee; 4])
            .await
            .map_err(|_| "mtproto_transport")?;
        session.exchange_admitted(process, target, exit_ref).await?;
        let _ = guard.disarm();
        Ok(session)
    }

    pub async fn exchange(
        &mut self,
        process: &Process,
        target: &Mtproto,
        exit_ref: &str,
    ) -> Result<()> {
        self.budget.admit()?;
        self.exchange_admitted(process, target, exit_ref).await
    }

    async fn exchange_admitted(
        &mut self,
        process: &Process,
        target: &Mtproto,
        exit_ref: &str,
    ) -> Result<()> {
        let operation = async {
            let mut nonce = [0_u8; 16];
            getrandom::getrandom(&mut nonce).map_err(|_| "random")?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| "clock")?;
            let candidate = ((now.as_secs() << 32)
                | ((u64::from(now.subsec_nanos()) << 32) / 1_000_000_000))
                & !3;
            let message_id = candidate.max(self.last_message_id + 4);
            self.last_message_id = message_id;
            let mut packet = Vec::with_capacity(44);
            packet.extend_from_slice(&0_u64.to_le_bytes());
            packet.extend_from_slice(&message_id.to_le_bytes());
            packet.extend_from_slice(&20_u32.to_le_bytes());
            packet.extend_from_slice(&0xbe7e8ef1_u32.to_le_bytes());
            packet.extend_from_slice(&nonce);
            self.stream
                .write_all(&(packet.len() as u32).to_le_bytes())
                .await
                .map_err(|_| "mtproto_write")?;
            self.stream
                .write_all(&packet)
                .await
                .map_err(|_| "mtproto_write")?;
            let length = self
                .stream
                .read_u32_le()
                .await
                .map_err(|_| "mtproto_read")? as usize;
            if !(64..=4096).contains(&length) || !length.is_multiple_of(4) {
                return Err("mtproto_frame");
            }
            let mut reply = vec![0; length];
            self.stream
                .read_exact(&mut reply)
                .await
                .map_err(|_| "mtproto_read")?;
            validate(&reply, &nonce)?;
            self.tracker = Some(
                process
                    .chain(&target.host, target.port, self.tracker.as_deref())
                    .await?,
            );
            Ok(())
        };
        let result = tokio::time::timeout(Duration::from_secs(20), operation)
            .await
            .map_err(|_| "mtproto_deadline")
            .and_then(|v| v);
        emit(
            json!({"event":"mtproto_nonce", "lease_id":process.lease.lease_id,
            "node_id":process.lease.node_id, "generation":process.lease.engine_generation,
            "exit_ref":exit_ref, "live_chain":result.is_ok(), "nonce_matched":result.is_ok(), "error":result.as_ref().err()}),
        );
        result
    }

    pub async fn assert_closed(&mut self) -> Result<()> {
        let mut byte = [0; 1];
        // A byte is a failed close, never new business traffic or success evidence.
        match tokio::time::timeout(Duration::from_secs(2), self.stream.read(&mut byte)).await {
            Ok(Ok(0)) => Ok(()),
            Ok(Err(error))
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                Ok(())
            }
            _ => Err("socket_not_closed"),
        }
    }
}

fn u32_at(bytes: &[u8], index: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(index..index + 4)
            .ok_or("mtproto_payload")?
            .try_into()
            .map_err(|_| "mtproto_payload")?,
    ))
}
fn validate(bytes: &[u8], nonce: &[u8; 16]) -> Result<()> {
    if bytes.len() < 64
        || bytes[..8] != [0; 8]
        || u32_at(bytes, 16)? as usize != bytes.len() - 20
        || u32_at(bytes, 20)? != 0x05162463
        || bytes[24..40] != *nonce
        || bytes[40..56] == [0; 16]
    {
        return Err("mtproto_nonce_response");
    }
    // pq is at most 64 bits, so only the one-byte TL string length form is valid.
    let length = usize::from(bytes[56]);
    if !(1..=8).contains(&length) {
        return Err("mtproto_pq");
    }
    let vector = 56 + (1 + length).div_ceil(4) * 4;
    if u32_at(bytes, vector)? != 0x1cb5c415 {
        return Err("mtproto_fingerprints");
    }
    let count = u32_at(bytes, vector + 4)? as usize;
    if !(1..=64).contains(&count) || vector + 8 + count * 8 != bytes.len() {
        return Err("mtproto_fingerprints");
    }
    Ok(())
}
