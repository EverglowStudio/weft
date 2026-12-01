//! One explicitly requested pull on the host's trusted source connection.
use super::{transaction::private_transaction, *};
use futures::future::{Either, select};
use weft_core::{client::Client, transport::Transport};

/// The host supplies its pinned HTTPS peer, authenticated SSH loopback, or local
/// private UDS client. The capability is attached only after Identify succeeds.
fn check_transport(client: &Client) -> Result<(), ConnectError> {
    let (transport, config) = client.connection().ok_or_else(denied)?;
    let headers = config.default_headers();
    if [CAPABILITY_HEADER, "x-weft-remote", "x-weft-pair"]
        .iter()
        .any(|key| headers.contains_key(*key))
    {
        return Err(denied());
    }
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    if matches!(transport, Transport::Unix(_)) {
        return Ok(());
    }
    if matches!(transport, Transport::Port(_)) {
        return Err(denied());
    }
    let mut bearer = headers.get_all(http::header::AUTHORIZATION).iter();
    if !bearer
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(valid_bearer)
        || bearer.next().is_some()
    {
        return Err(denied());
    }
    Ok(())
}

async fn active_binding(
    owner: &Owner,
    id: &str,
    revision: u64,
) -> Result<PrivatePullBinding, ConnectError> {
    let id = id.to_owned();
    private_transaction(owner, move |tx| {
        Box::pin(async move { Ok((private_pull_binding_in(tx, &id, revision).await?, false)) })
    })
    .await
}

/// Pull at most one page for a durable receiver binding. Only metadata and the
/// outcomes of actual issuer ACKs leave this method. The caller owns the Client.
pub async fn private_pull_once(
    owner: &Owner,
    source_client: &Client,
    binding_id: &str,
    expected_revision: u64,
) -> Result<PrivatePullResult, ConnectError> {
    owner.ensure_open()?;
    check_transport(source_client)?;
    let stop = owner.lifetime();
    let transfer = async {
        let binding = active_binding(owner, binding_id, expected_revision).await?;
        let actual = PrivateClient::identify(source_client, &binding.source_space).await?;
        if actual != binding.source_node {
            return Err(denied());
        }
        let id = binding_id.to_owned();
        let attempt = private_transaction(owner, move |tx| {
            Box::pin(async move { Ok((pull_prepare_in(tx, &id, expected_revision).await?, false)) })
        })
        .await?;
        let private = PrivateClient::scoped(
            source_client.clone(),
            binding.scope.clone(),
            binding.binding.clone(),
            binding.resources.clone(),
            attempt.authorization.clone(),
        )?;
        let page = private
            .page(
                attempt.after.clone(),
                binding.resources.len().min(MAX_PAGE_ENTRIES),
            )
            .await?;
        let more_pages = page.has_more;
        let (receipt, applied) = private_transaction(owner, move |tx| {
            Box::pin(async move {
                let (receipt, applied) = pull_commit_in(tx, &attempt, &actual, &page).await?;
                let changed = receipt.changed;
                Ok(((receipt, applied), changed))
            })
        })
        .await?;
        let acknowledgements = if receipt.acknowledgements.is_empty() {
            Vec::new()
        } else {
            // The receipt is visible here only after COMMIT. A revoke or renewal
            // since that transaction retires this round before a fresh ACK starts.
            active_binding(owner, binding_id, expected_revision).await?;
            private.acknowledge(receipt.acknowledgements).await?
        };
        Ok(PrivatePullResult {
            through: receipt.through,
            applied,
            has_more: more_pages || acknowledgements.contains(&AckOutcome::Superseded),
            acknowledgements,
            changed: receipt.changed,
        })
    };
    match select(Box::pin(stop.cancelled()), Box::pin(transfer)).await {
        Either::Left(_) => Err(ConnectError::canceled("owner closed")),
        Either::Right((result, _)) => result,
    }
}
