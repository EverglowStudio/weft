//! One bounded private step inside the existing organization round.
use super::*;
use crate::{
    ErrorCode,
    client::Client,
    items::{ItemAccess, ItemSpaceKey},
    peer::PeerScope,
};

pub(crate) struct PrivateSync {
    pair_space: ItemSpaceKey,
    pairing_id: String,
    actual_node: Option<String>,
    after_binding: Option<String>,
}

impl PrivateSync {
    pub(crate) fn new(
        pair_space: ItemSpaceKey,
        pairing_id: String,
        actual_node: Option<String>,
    ) -> Self {
        Self {
            pair_space,
            pairing_id,
            actual_node,
            after_binding: None,
        }
    }

    /// Lists at most one page and transfers at most one binding per round. The
    /// binding cursor contains no payload; checkpoints/outbox/denial are SQL.
    pub(crate) async fn step(
        &mut self,
        access: &ItemAccess,
        remote: &Client,
    ) -> Result<bool, ConnectError> {
        let after = self.after_binding.clone();
        let bindings = access
            .private_transaction(move |store, tx| {
                Box::pin(async move {
                    Ok((
                        store
                            .private_pair_list_in(tx, after.as_deref(), MAX_PAGE_ENTRIES)
                            .await?,
                        false,
                    ))
                })
            })
            .await?;
        let end = bindings.len() < MAX_PAGE_ENTRIES;
        let count = bindings.len();
        for (index, binding) in bindings.into_iter().enumerate() {
            self.after_binding = Some(binding.binding_id.clone());
            if !binding.enabled
                || binding.pair_space != self.pair_space
                || binding.pairing_id != self.pairing_id
            {
                continue;
            }
            if end && index + 1 == count {
                self.after_binding = None;
            }
            let remaining = !end || index + 1 < count;
            let result = self.transfer(access, remote, &binding).await;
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
                    let result = access
                        .private_transaction(move |store, tx| {
                            Box::pin(async move {
                                store.private_pair_denied_in(tx, &binding).await?;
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
        access: &ItemAccess,
        remote: &Client,
        binding: &PrivatePairBinding,
    ) -> Result<bool, ConnectError> {
        let pinned = binding.clone();
        let checkpoint = match access
            .private_transaction(move |store, tx| {
                Box::pin(async move {
                    Ok((store.private_pair_checkpoint_in(tx, &pinned).await?, false))
                })
            })
            .await
        {
            // Persisted denial is checked before Identify or any private request.
            Err(error) if error.code == ErrorCode::PermissionDenied => return Ok(false),
            result => result?,
        };
        if self.actual_node.is_none() {
            let identity = crate::timeout(
                crate::peer::ATTEMPT_TIMEOUT,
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
        let receipt = access
            .private_transaction(move |store, tx| {
                Box::pin(async move {
                    let receipt = store.private_pull_in(tx, &pinned, &page).await?;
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
        let page = match access
            .private_transaction(move |store, tx| {
                Box::pin(async move {
                    Ok((
                        store
                            .private_push_page_in(tx, &pinned, None, MAX_PAGE_ENTRIES)
                            .await?,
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
            access
                .private_transaction(move |store, tx| {
                    Box::pin(async move {
                        store.private_push_ack_in(tx, &pinned, &receipt).await?;
                        Ok(((), true))
                    })
                })
                .await?;
        }
        Ok(progress)
    }
}
