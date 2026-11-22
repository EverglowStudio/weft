//! Opaque relay delivery shares the platform Owner, Connect transport, and client lifecycle.
mod puller;
mod wire;
pub use puller::RelayPuller;
pub use weft_storage::relay::*;

use crate::{
    ConnectError,
    client::{Backend, Client},
    proto::weft::relay::v1 as pb,
    rpc::Handler,
    service::Owner,
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use std::time::Duration;

// Allows base64 JSON encoding of a bounded page as well as protobuf.
pub const MAX_RELAY_MESSAGE_BYTES: usize = 2 * 1024 * 1024;

pub fn error(value: RelayError) -> ConnectError {
    match value {
        RelayError::InvalidRequest => ConnectError::invalid_argument(value.to_string()),
        RelayError::Conflict => ConnectError::aborted(value.to_string()),
        RelayError::NotFound => ConnectError::not_found(value.to_string()),
        RelayError::Capacity => ConnectError::resource_exhausted(value.to_string()),
        RelayError::Schema => ConnectError::failed_precondition(value.to_string()),
        RelayError::Database(cause) => {
            ConnectError::unavailable("relay database operation failed").with_source(cause)
        }
        RelayError::Rollback(failure) => crate::task::TaskFailures::combine(
            error(*failure.operation),
            ConnectError::unavailable("relay transaction rollback failed")
                .with_source(failure.rollback),
        ),
    }
}

macro_rules! owner_method {
    ($name:ident, $request:ty, $response:ty, $storage:ident) => {
        impl Owner {
            pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
                request.validate().map_err(error)?;
                self.$storage(move |store| {
                    Box::pin(async move { store.$name(&request).await.map_err(error) })
                })
                .await
            }
        }
    };
}
owner_method!(relay_submit, RelayEnvelope, RelayReceipt, storage_write);
owner_method!(relay_query, RelayCommand, RelayReceipt, storage);
owner_method!(relay_withdraw, RelayCommand, RelayReceipt, storage_write);
owner_method!(relay_pull, PullRelay, RelayPage, storage);
owner_method!(
    relay_acknowledge,
    AcknowledgeRelay,
    RelayReceipt,
    storage_write
);

fn remote(rpc: &crate::client::RpcBackend) -> pb::RelayServiceClient<crate::transport::Transport> {
    pb::RelayServiceClient::new(
        rpc.transport.clone(),
        rpc.config()
            .clone()
            .with_default_timeout(Duration::from_secs(5))
            .with_default_max_message_size(MAX_RELAY_MESSAGE_BYTES)
            .with_default_element_memory_limit(MAX_RELAY_MESSAGE_BYTES * 2),
    )
}

macro_rules! client_receipt {
    ($name:ident, $request_type:ty, $method:ident, $request:ident, $command:expr) => {
        impl Client {
            pub async fn $name(
                &self,
                $request: $request_type,
            ) -> Result<RelayReceipt, ConnectError> {
                self.run(async {
                    $request.validate().map_err(error)?;
                    let expected = $command;
                    let receipt = match &self.backend {
                        Backend::Direct(owner) => owner.$name($request).await?,
                        Backend::Rpc(rpc) => remote(rpc)
                            .$method($request.into())
                            .await?
                            .into_owned()
                            .try_into()
                            .map_err(|_| wire::malformed())?,
                    };
                    wire::check_receipt(&receipt, &expected)?;
                    Ok(receipt)
                })
                .await
            }
        }
    };
}
client_receipt!(
    relay_submit,
    RelayEnvelope,
    submit,
    request,
    request.command.clone()
);
client_receipt!(relay_query, RelayCommand, query, request, request.clone());
client_receipt!(
    relay_withdraw,
    RelayCommand,
    withdraw,
    request,
    request.clone()
);
client_receipt!(
    relay_acknowledge,
    AcknowledgeRelay,
    acknowledge,
    request,
    request.command.clone()
);

impl Client {
    pub async fn relay_pull(&self, request: PullRelay) -> Result<RelayPage, ConnectError> {
        self.run(async {
            request.validate().map_err(error)?;
            let page = match &self.backend {
                Backend::Direct(owner) => owner.relay_pull(request.clone()).await?,
                Backend::Rpc(rpc) => remote(rpc)
                    .pull(request.clone().into())
                    .await?
                    .into_owned()
                    .try_into()
                    .map_err(|_| wire::malformed())?,
            };
            wire::check_page(&page, &request)?;
            Ok(page)
        })
        .await
    }
}

#[allow(refining_impl_trait)]
impl pb::RelayService for Handler {
    async fn submit(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::RelayEnvelope>,
    ) -> ServiceResult<pb::RelayReceipt> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .relay_submit(request.to_owned_message().try_into()?)
                .await?
                .into(),
        ))
    }
    async fn query(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::RelayCommand>,
    ) -> ServiceResult<pb::RelayReceipt> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .relay_query(request.to_owned_message().try_into()?)
                .await?
                .into(),
        ))
    }
    async fn withdraw(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::RelayCommand>,
    ) -> ServiceResult<pb::RelayReceipt> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .relay_withdraw(request.to_owned_message().try_into()?)
                .await?
                .into(),
        ))
    }
    async fn pull(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PullRelay>,
    ) -> ServiceResult<pb::RelayPage> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .relay_pull(request.to_owned_message().try_into()?)
                .await?
                .into(),
        ))
    }
    async fn acknowledge(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::AcknowledgeRelay>,
    ) -> ServiceResult<pb::RelayReceipt> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .relay_acknowledge(request.to_owned_message().try_into()?)
                .await?
                .into(),
        ))
    }
}
