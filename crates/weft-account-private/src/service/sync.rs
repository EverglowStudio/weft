//! One bounded private step inside the existing organization round.
use super::{transaction::private_transaction, *};
use weft_core::{
    ErrorCode,
    client::Client,
    item_sync::{SyncPeerOrigin, SyncRoundExtension, SyncRoundParticipant},
    items::ItemSpaceKey,
    peer::PeerScope,
};

/// Install on an owner that serves account-private state.
pub struct PrivateSyncExtension(std::sync::Weak<Owner>);
impl PrivateSyncExtension {
    pub fn new(owner: &Arc<Owner>) -> Self {
        Self(Arc::downgrade(owner))
    }

    pub fn attach(owner: &Arc<Owner>) -> Result<(), ConnectError> {
        owner.register_sync_extension(Arc::new(Self::new(owner)))
    }
}
impl SyncRoundExtension for PrivateSyncExtension {
    fn start(
        &self,
        space: &ItemSpaceKey,
        pairing: &str,
        actual: Option<&str>,
        origin: SyncPeerOrigin,
    ) -> Box<dyn SyncRoundParticipant> {
        Box::new(PrivateSync {
            owner: self.0.clone(),
            pair_space: space.clone(),
            pairing_id: pairing.to_owned(),
            actual_node: actual.map(str::to_owned),
            from_verified_route: actual.is_some(),
            origin,
            after_binding: None,
        })
    }
}

struct PrivateSync {
    owner: std::sync::Weak<Owner>,
    pair_space: ItemSpaceKey,
    pairing_id: String,
    actual_node: Option<String>,
    from_verified_route: bool,
    origin: SyncPeerOrigin,
    after_binding: Option<String>,
}

impl SyncRoundParticipant for PrivateSync {
    fn step<'a>(
        &'a mut self,
        remote: &'a Client,
    ) -> futures::future::BoxFuture<'a, Result<bool, ConnectError>> {
        Box::pin(self.sync(remote))
    }
}
impl PrivateSync {
    // A local transaction may retain the owner. Remote I/O must allow the final
    // external owner to drop and cancel the peer session immediately.
    fn live_owner(&self) -> Result<Arc<Owner>, ConnectError> {
        self.owner
            .upgrade()
            .ok_or_else(|| ConnectError::failed_precondition("owner is closed"))
    }

    /// Lists at most one page and transfers at most one binding per round. The
    /// binding cursor contains no payload; checkpoints/outbox/denial are SQL.
    async fn sync(&mut self, remote: &Client) -> Result<bool, ConnectError> {
        let after = self.after_binding.clone();
        // Drop the upgraded Owner before any remote I/O in `transfer`.
        let (fixed_route_eligible, bindings) = {
            let owner = self.live_owner()?;
            let fixed_route_eligible = self.origin == SyncPeerOrigin::FixedRoute
                && self.from_verified_route
                && owner.has_route_pairing(&self.pair_space, &self.pairing_id);
            let bindings = private_transaction(owner.as_ref(), move |tx| {
                Box::pin(async move {
                    Ok((
                        private_pair_list_records_in(tx, after.as_deref(), MAX_PAGE_ENTRIES)
                            .await?,
                        false,
                    ))
                })
            })
            .await?;
            (fixed_route_eligible, bindings)
        };
        let end = bindings.len() < MAX_PAGE_ENTRIES;
        let count = bindings.len();
        for (index, decoded) in bindings.into_iter().enumerate() {
            let binding = decoded.binding;
            self.after_binding = Some(binding.binding_id.clone());
            let trust_matches = match decoded.route_trust {
                PairRouteTrust::StoredPairing => self.origin != SyncPeerOrigin::FixedRoute,
                PairRouteTrust::FixedRoute => fixed_route_eligible,
            };
            if !binding.enabled
                || binding.pair_space != self.pair_space
                || binding.pairing_id != self.pairing_id
                || !trust_matches
            {
                continue;
            }
            if end && index + 1 == count {
                self.after_binding = None;
            }
            let remaining = !end || index + 1 < count;
            let result = self.transfer(remote, &binding).await;
            return match result {
                Err(failure)
                    if matches!(
                        failure.code,
                        ErrorCode::PermissionDenied
                            | ErrorCode::Unauthenticated
                            | ErrorCode::Unimplemented
                    ) =>
                {
                    // A local revision replacement may have retired this binding
                    // already. Never let that race reconnect ordinary Library work.
                    let result = private_transaction(self.live_owner()?.as_ref(), move |tx| {
                        Box::pin(async move {
                            private_pair_denied_in(tx, &binding).await?;
                            Ok(((), true))
                        })
                    })
                    .await;
                    match result {
                        Ok(()) => Ok(remaining),
                        Err(error) if error.code == ErrorCode::PermissionDenied => Ok(remaining),
                        Err(error) => Err(error),
                    }
                }
                result => result.map(|progress| progress || remaining),
            };
        }
        if end {
            self.after_binding = None;
        }
        Ok(!end)
    }

    async fn transfer(
        &mut self,
        remote: &Client,
        binding: &PrivatePairBinding,
    ) -> Result<bool, ConnectError> {
        let pinned = binding.clone();
        let checkpoint = match private_transaction(self.live_owner()?.as_ref(), move |tx| {
            Box::pin(async move { Ok((private_pair_checkpoint_in(tx, &pinned).await?, false)) })
        })
        .await
        {
            // Persisted denial is checked before Identify or any private request.
            Err(error) if error.code == ErrorCode::PermissionDenied => return Ok(false),
            result => result?,
        };
        if self.actual_node.is_none() {
            let identity = weft_core::timeout(
                weft_core::peer::ATTEMPT_TIMEOUT,
                remote.peer_identity(PeerScope {
                    app_id: self.pair_space.app_id.clone(),
                    workspace_id: self.pair_space.workspace_id.clone(),
                }),
            )
            .await??;
            if identity.app_id != self.pair_space.app_id
                || identity.workspace_id != self.pair_space.workspace_id
                || identity.service_generation.is_empty()
            {
                return Err(denied());
            }
            self.actual_node = Some(identity.node_id);
        }
        let private = PrivateClient::verified(
            remote.clone(),
            binding.clone(),
            self.actual_node.as_deref().ok_or_else(denied)?,
        )?;
        let page = private.page(checkpoint, MAX_PAGE_ENTRIES).await?;
        let mut progress = page.has_more;
        let pinned = binding.clone();
        let receipt = private_transaction(self.live_owner()?.as_ref(), move |tx| {
            Box::pin(async move {
                let receipt = private_pull_in(tx, &pinned, &page).await?;
                let changed = receipt.changed;
                Ok((receipt, changed))
            })
        })
        .await?;
        progress |= receipt.changed;
        // This receipt exists only after the complete local page transaction has
        // committed. Losing this RPC replays the same state on reconnect.
        if !receipt.acknowledgements.is_empty() {
            private.acknowledge(receipt.acknowledgements).await?;
        }
        let pinned = binding.clone();
        let page = match private_transaction(self.live_owner()?.as_ref(), move |tx| {
            Box::pin(async move {
                Ok((
                    private_push_page_in(tx, &pinned, None, MAX_PAGE_ENTRIES).await?,
                    false,
                ))
            })
        })
        .await
        {
            Err(error)
                if error.source_arc().as_ref().is_some_and(|source| {
                    source.downcast_ref::<PrivateError>() == Some(&PrivateError::Bootstrapping)
                }) =>
            {
                return Ok(progress);
            }
            result => result?,
        };
        if !page.entries.is_empty() {
            progress = true;
            let receipt = private.receive(page).await?;
            let pinned = binding.clone();
            private_transaction(self.live_owner()?.as_ref(), move |tx| {
                Box::pin(async move {
                    private_push_ack_in(tx, &pinned, &receipt).await?;
                    Ok(((), true))
                })
            })
            .await?;
        }
        Ok(progress)
    }
}
