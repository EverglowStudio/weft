use super::*;
use crate::Store;
use sea_orm::DatabaseTransaction;

impl Store {
    pub async fn private_ensure_scope_in(
        &self,
        tx: &DatabaseTransaction,
        scope: &AccountPrivateScope,
        binding: &AccountBinding,
        initialization: ScopeInitialization,
    ) -> PrivateResult<()> {
        super::private_ensure_scope_in(tx, scope, binding, initialization).await
    }
    pub async fn private_read_in(
        &self,
        tx: &DatabaseTransaction,
        key: &PrivateKey,
    ) -> PrivateResult<LocalPrivateView> {
        super::private_read_in(tx, key).await
    }
    pub async fn private_metadata_in(
        &self,
        tx: &DatabaseTransaction,
        key: &PrivateKey,
    ) -> PrivateResult<PrivateMetadata> {
        super::private_metadata_in(tx, key).await
    }
    pub async fn private_write_in(
        &self,
        tx: &DatabaseTransaction,
        write: &PrivateWrite,
    ) -> PrivateResult<PrivateWriteReceipt> {
        super::private_write_in(tx, write).await
    }
    pub async fn private_merge_in(
        &self,
        tx: &DatabaseTransaction,
        state: &PrivateState,
    ) -> PrivateResult<PrivateWriteReceipt> {
        super::private_merge_in(tx, state).await
    }
    pub async fn private_issue_grant_in(
        &self,
        tx: &DatabaseTransaction,
        request: &PrivateGrantRequest,
    ) -> PrivateResult<IssuedPrivateGrant> {
        super::private_issue_grant_in(tx, request).await
    }
    pub async fn private_authenticate_in(
        &self,
        tx: &DatabaseTransaction,
        authorization: &PrivateAuthorization,
    ) -> PrivateResult<PrivatePrincipal> {
        super::private_authenticate_in(tx, authorization).await
    }
    pub async fn private_revoke_grant_in(
        &self,
        tx: &DatabaseTransaction,
        grant_id: &str,
    ) -> PrivateResult<()> {
        super::private_revoke_grant_in(tx, grant_id).await
    }
    pub async fn private_page_in(
        &self,
        tx: &DatabaseTransaction,
        principal: &PrivatePrincipal,
        after: Option<&PrivateCursor>,
        limit: usize,
    ) -> PrivateResult<PrivatePage> {
        super::private_page_in(tx, principal, after, limit).await
    }
    pub async fn private_receive_in(
        &self,
        tx: &DatabaseTransaction,
        principal: &PrivatePrincipal,
        page: &PrivatePage,
    ) -> PrivateResult<PrivateReceiveReceipt> {
        super::private_receive_in(tx, principal, page).await
    }
    pub async fn private_ack_in(
        &self,
        tx: &DatabaseTransaction,
        principal: &PrivatePrincipal,
        acknowledgements: &[PrivateAck],
    ) -> PrivateResult<Vec<AckOutcome>> {
        super::private_ack_in(tx, principal, acknowledgements).await
    }
    pub async fn private_pair_put_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
    ) -> PrivateResult<u64> {
        super::private_pair_put_in(tx, binding).await
    }
    pub async fn private_pair_list_in(
        &self,
        tx: &DatabaseTransaction,
        after: Option<&str>,
        limit: usize,
    ) -> PrivateResult<Vec<PrivatePairBinding>> {
        super::private_pair_list_in(tx, after, limit).await
    }
    pub async fn private_pull_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
        page: &PrivatePage,
    ) -> PrivateResult<PrivateReceiveReceipt> {
        super::private_pull_in(tx, binding, page).await
    }
    pub async fn private_push_page_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
        after: Option<&PrivateCursor>,
        limit: usize,
    ) -> PrivateResult<PrivatePage> {
        super::private_push_page_in(tx, binding, after, limit).await
    }
    pub async fn private_push_ack_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
        receipt: &PrivateReceiveReceipt,
    ) -> PrivateResult<Vec<AckOutcome>> {
        super::private_push_ack_in(tx, binding, receipt).await
    }
    pub async fn private_pair_checkpoint_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
    ) -> PrivateResult<Option<PrivateCursor>> {
        super::private_pair_checkpoint_in(tx, binding).await
    }
    pub async fn private_pair_denied_in(
        &self,
        tx: &DatabaseTransaction,
        binding: &PrivatePairBinding,
    ) -> PrivateResult<()> {
        super::private_pair_denied_in(tx, binding).await
    }
    pub async fn private_progress_in(
        &self,
        tx: &DatabaseTransaction,
        key: &PrivateKey,
    ) -> PrivateResult<Vec<PrivateProgress>> {
        super::private_progress_in(tx, key).await
    }
}
