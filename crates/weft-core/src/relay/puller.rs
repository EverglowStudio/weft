use super::*;

/// An outbound, bounded pull loop using an explicitly configured platform HTTP/TLS or IPC client.
/// There is no background task or buffered delivery queue. The caller commits each page locally before ACK.
/// Keep applying newer receipts before dispatching application commands; an earlier page can be in flight
/// when a withdrawal commits, and the relay cannot arbitrate an external execution owner's dispatch.
pub struct RelayPuller {
    client: Client,
    target: RelayTarget,
    cursor: tokio::sync::Mutex<u64>,
}
impl RelayPuller {
    /// This owns the supplied client's lifetime. Use Client::independent when other services share a connection.
    /// HTTPS credentials and trust are configured with Client::peer, never forwarded inside an envelope.
    pub fn new(client: Client, target: RelayTarget) -> Result<Self, ConnectError> {
        target.validate().map_err(error)?;
        Ok(Self {
            client,
            target,
            cursor: tokio::sync::Mutex::new(0),
        })
    }

    /// Wait for a nonempty page. A failed call leaves the cursor unchanged and is surfaced to the host.
    /// At the end of a pass, restart at zero so lost ACKs are redelivered. New revisions remain discoverable.
    pub async fn next_page(&self) -> Result<RelayPage, ConnectError> {
        self.client
            .run(async {
                let mut cursor = self.cursor.lock().await;
                loop {
                    let page = self
                        .client
                        .relay_pull(PullRelay {
                            target: self.target.clone(),
                            after: *cursor,
                            limit: MAX_RELAY_PAGE_ENTRIES,
                        })
                        .await?;
                    *cursor = if page.has_more { page.through } else { 0 };
                    if !page.entries.is_empty() {
                        return Ok(page);
                    }
                    crate::sleep(Duration::from_millis(250)).await;
                }
            })
            .await
    }

    pub async fn acknowledge(
        &self,
        request: AcknowledgeRelay,
    ) -> Result<RelayReceipt, ConnectError> {
        if request.command.target != self.target {
            return Err(ConnectError::invalid_argument(
                "relay ACK target differs from pull target",
            ));
        }
        self.client.relay_acknowledge(request).await
    }

    /// Cancels in-flight HTTP calls, pending sleeps, and callers waiting for the next-page lock.
    /// Closing never acknowledges or withdraws accepted commands.
    pub async fn close(&self) {
        self.client.close().await;
    }
}
impl Drop for RelayPuller {
    fn drop(&mut self) {
        self.client.lifetime().cancel();
    }
}
