use super::PrivateService;
use crate::proto::weft::account_private::v1::{self as pb, AccountPrivateService};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};

impl AccountPrivateService for PrivateService {
    async fn private_page<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PrivatePageRequest>,
    ) -> ServiceResult<impl Encodable<pb::PrivatePage> + Send + use<'a>> {
        let (owner, authorization) = self.private_context(&ctx)?;
        let page = super::transaction::private_page_authorized(
            &owner,
            authorization,
            request.to_owned_message().try_into()?,
        )
        .await?;
        Ok(Response::new(pb::PrivatePage::from(page)))
    }
    async fn private_receive<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PrivateReceiveRequest>,
    ) -> ServiceResult<impl Encodable<pb::PrivateAcceptance> + Send + use<'a>> {
        let (owner, authorization) = self.private_context(&ctx)?;
        let page = request
            .to_owned_message()
            .page
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("private page is required"))?
            .try_into()?;
        let receipt =
            super::transaction::private_receive_authorized(&owner, authorization, page).await?;
        Ok(Response::new(super::wire::receipt(receipt)))
    }
    async fn private_ack<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PrivateAckRequest>,
    ) -> ServiceResult<impl Encodable<pb::PrivateAckResult> + Send + use<'a>> {
        let (owner, authorization) = self.private_context(&ctx)?;
        let result = super::transaction::private_ack_authorized(
            &owner,
            authorization,
            request.to_owned_message().try_into()?,
        )
        .await?;
        Ok(Response::new(super::wire::ack_result(result)))
    }
}
