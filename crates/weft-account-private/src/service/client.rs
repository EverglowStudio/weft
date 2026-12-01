use super::*;
use crate::proto::weft::account_private::v1 as pb;
use std::time::Duration;
use weft_core::{client::Client, peer::PeerScope, transport::Transport};
use weft_storage::items::ItemSpaceKey;

/// Borrowed capability on the original Client lifetime. Constructing it verifies
/// Identify before attaching a secret; it never creates a connection or worker.
#[derive(Clone)]
pub struct PrivateClient {
    client: Client,
    scope: AccountPrivateScope,
    binding: AccountBinding,
    resources: Vec<String>,
    authorization: PrivateAuthorization,
}

impl PrivateClient {
    pub async fn connect(
        client: &Client,
        binding: PrivatePairBinding,
    ) -> Result<PrivateClient, ConnectError> {
        let actual = Self::identify(client, &binding.pair_space).await?;
        PrivateClient::verified(client.clone(), binding, &actual)
    }

    pub(super) async fn identify(
        client: &Client,
        space: &ItemSpaceKey,
    ) -> Result<String, ConnectError> {
        let identity = weft_core::timeout(
            weft_core::peer::ATTEMPT_TIMEOUT,
            client.peer_identity(PeerScope {
                app_id: space.app_id.clone(),
                workspace_id: space.workspace_id.clone(),
            }),
        )
        .await??;
        if identity.app_id != space.app_id
            || identity.workspace_id != space.workspace_id
            || identity.service_generation.is_empty()
        {
            return Err(denied());
        }
        Ok(identity.node_id)
    }

    /// The routing owner supplies its actual verified lease identity, never the
    /// logical NAS target. A cloud route needs its own separately pinned grant.
    pub(crate) fn verified(
        client: Client,
        binding: PrivatePairBinding,
        actual_node: &str,
    ) -> Result<Self, ConnectError> {
        if !binding.enabled || binding.expected_remote_node != actual_node {
            return Err(denied());
        }
        Self::scoped(
            client,
            binding.scope,
            binding.binding,
            binding.resources,
            binding.authorization,
        )
    }

    pub(super) fn scoped(
        client: Client,
        scope: AccountPrivateScope,
        binding: AccountBinding,
        resources: Vec<String>,
        authorization: PrivateAuthorization,
    ) -> Result<Self, ConnectError> {
        let private = Self {
            client,
            scope,
            binding,
            resources,
            authorization,
        };
        private.service()?;
        Ok(private)
    }

    fn service(&self) -> Result<pb::AccountPrivateServiceClient<Transport>, ConnectError> {
        let (transport, config) = self.client.connection().ok_or_else(denied)?;
        let mut headers = config.default_headers().clone();
        if [CAPABILITY_HEADER, "x-weft-remote", "x-weft-pair"]
            .iter()
            .any(|key| headers.contains_key(*key))
        {
            return Err(denied());
        }
        let authorization = &self.authorization;
        if uuid::Uuid::parse_str(&authorization.grant_id).is_err()
            || !valid_bearer(&authorization.token)
        {
            return Err(denied());
        }
        let mut value = http::HeaderValue::from_str(&format!(
            "{}:{}",
            authorization.grant_id, authorization.token
        ))
        .map_err(|_| denied())?;
        value.set_sensitive(true);
        headers.insert(http::HeaderName::from_static(CAPABILITY_HEADER), value);
        Ok(pb::AccountPrivateServiceClient::new(
            transport,
            config
                .with_default_headers(headers)
                .with_default_max_message_size(MAX_PRIVATE_MESSAGE)
                .with_default_element_memory_limit(MAX_PRIVATE_MESSAGE * 2)
                .with_default_timeout(Duration::from_secs(30)),
        ))
    }

    pub async fn page(
        &self,
        after: Option<PrivateCursor>,
        limit: usize,
    ) -> Result<PrivatePage, ConnectError> {
        if limit == 0 || limit > MAX_PAGE_ENTRIES {
            return Err(error(PrivateError::Invalid));
        }
        self.client
            .run(async {
                let value: PrivatePage = self
                    .service()?
                    .private_page(wire::page_request(PagePrivate {
                        scope: self.scope.clone(),
                        binding: self.binding.clone(),
                        resources: self.resources.clone(),
                        after: after.clone(),
                        limit,
                    }))
                    .await
                    .map_err(remote_error)?
                    .into_owned()
                    .try_into()?;
                self.check_page(&value)?;
                // Pending current states may replay at/before `after`, including
                // has_more with through == head after a lost durable ACK.
                if value.entries.len() > limit
                    || value.has_more && value.entries.is_empty()
                    || !value.has_more && value.through != value.head
                    || after.as_ref().is_some_and(|after| {
                        !value.reset
                            && (after.epoch != value.through.epoch
                                || after.position > value.through.position)
                    })
                {
                    return Err(ConnectError::data_loss(
                        "invalid account-private page progress",
                    ));
                }
                Ok(value)
            })
            .await
    }

    pub async fn receive(&self, page: PrivatePage) -> Result<PrivateReceiveReceipt, ConnectError> {
        self.check_page(&page)?;
        self.client
            .run(async {
                let response = self
                    .service()?
                    .private_receive(pb::PrivateReceiveRequest {
                        page: Some(page.clone().into()).into(),
                        ..Default::default()
                    })
                    .await
                    .map_err(remote_error)?
                    .into_owned();
                let receipt = wire::read_receipt(response, &page.scope)?;
                if receipt.through != page.through
                    || receipt.acknowledgements.len() != page.entries.len()
                    || receipt
                        .acknowledgements
                        .iter()
                        .zip(&page.entries)
                        .any(|(ack, entry)| {
                            ack.key != entry.state.key
                                || ack.digest != entry.digest
                                || ack.cursor.epoch != page.through.epoch
                                || ack.cursor.position != entry.position
                        })
                {
                    return Err(ConnectError::data_loss(
                        "incomplete account-private durable receipt",
                    ));
                }
                Ok(receipt)
            })
            .await
    }

    pub async fn acknowledge(
        &self,
        acknowledgements: Vec<PrivateAck>,
    ) -> Result<Vec<AckOutcome>, ConnectError> {
        if acknowledgements.len() > MAX_PAGE_ENTRIES
            || acknowledgements.iter().any(|ack| {
                ack.key.scope != self.scope || !self.resources.contains(&ack.key.resource)
            })
        {
            return Err(denied());
        }
        let count = acknowledgements.len();
        self.client
            .run(async {
                let result = self
                    .service()?
                    .private_ack(wire::ack_request(AckPrivate {
                        scope: self.scope.clone(),
                        binding: self.binding.clone(),
                        acknowledgements,
                    }))
                    .await
                    .map_err(remote_error)?
                    .into_owned();
                if result.current.len() != count {
                    return Err(ConnectError::data_loss(
                        "incomplete account-private acknowledgment",
                    ));
                }
                Ok(result
                    .current
                    .into_iter()
                    .map(|current| {
                        if current {
                            AckOutcome::Confirmed
                        } else {
                            AckOutcome::Superseded
                        }
                    })
                    .collect())
            })
            .await
    }

    fn check_page(&self, page: &PrivatePage) -> Result<(), ConnectError> {
        if page.scope != self.scope
            || page.binding != self.binding
            || page.entries.iter().any(|entry| {
                entry.state.key.scope != page.scope
                    || entry.state.binding != page.binding
                    || !self.resources.contains(&entry.state.key.resource)
            })
        {
            return Err(denied());
        }
        Ok(())
    }
}

// Do not propagate server-supplied messages or raw transport diagnostics that
// could echo a malformed private request. Preserve the typed failure category.
fn remote_error(error: ConnectError) -> ConnectError {
    ConnectError::new(error.code, "account-private request failed")
}
