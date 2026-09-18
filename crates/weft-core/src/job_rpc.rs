//! The job service calls atomic database operations; native execution bypasses the single Owner command queue.
use crate::{
    ConnectError,
    client::{Backend, Client},
    proto::weft::jobs::v1::*,
    rpc::Handler,
    service::Owner,
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use futures::{StreamExt, stream::BoxStream};
use std::{sync::Arc, time::Duration};
#[cfg(not(target_arch = "wasm32"))]
use weft_storage::jobs as db;

#[cfg(not(target_arch = "wasm32"))]
fn key(value: &JobKey) -> db::JobKey {
    db::JobKey {
        namespace: value.namespace.clone(),
        command_id: value.command_id.clone(),
    }
}
#[cfg(not(target_arch = "wasm32"))]
fn error(value: db::JobError) -> ConnectError {
    use db::JobError::*;
    match value {
        InvalidRequest => ConnectError::invalid_argument(value.to_string()),
        Conflict | LeaseLost => ConnectError::aborted(value.to_string()),
        Capacity | SubscriptionCapacity => ConnectError::resource_exhausted(value.to_string()),
        NotFound => ConnectError::not_found("job not found"),
        Schema => ConnectError::failed_precondition("job schema unavailable"),
        Database | WorkerStopped => ConnectError::unavailable("job service unavailable"),
    }
}
#[cfg(not(target_arch = "wasm32"))]
fn snapshot(value: db::JobSnapshot) -> JobSnapshot {
    JobSnapshot {
        key: Some(JobKey {
            namespace: value.key.namespace,
            command_id: value.key.command_id,
            ..Default::default()
        })
        .into(),
        target_node: value.target_node,
        state: value.state.as_str().into(),
        steps: value.steps,
        step_ms: value.step_ms,
        completed_steps: value.completed_steps,
        attempt: value.attempt,
        fencing_token: value.fencing_token,
        worker_id: value.worker_id.unwrap_or_default(),
        lease_until_ms: value.lease_until_ms.unwrap_or_default(),
        result: value
            .result
            .map(|v| v.completed_steps.to_string())
            .unwrap_or_default(),
        failure: value
            .failure
            .map(|_| "execution".to_string())
            .unwrap_or_default(),
        ..Default::default()
    }
}
impl Owner {
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn start_job_workers(&self, concurrency: u32) -> Result<(), ConnectError> {
        self.ensure_open()?;
        let mut runtime = self.job_runtime.lock().await;
        if runtime.is_some() {
            return Err(ConnectError::already_exists("workers already started"));
        }
        let config = crate::jobs::JobRuntimeConfig {
            target_node: self.job_store.node_id().await.map_err(error)?,
            worker_id: uuid::Uuid::new_v4().to_string(),
            concurrency,
            lease_ms: 3000,
            poll_ms: 100,
        };
        *runtime =
            Some(crate::jobs::JobRuntime::start(self.job_store.clone(), config).map_err(error)?);
        Ok(())
    }
    #[cfg(not(target_arch = "wasm32"))]
    /// Wait for a fatal worker failure so the host can shut down and flush logs.
    /// Call after start_job_workers; without workers, or after normal close, this remains pending.
    pub async fn job_worker_failure(&self) -> ConnectError {
        let mut failure = {
            let runtime = self.job_runtime.lock().await;
            runtime.as_ref().map(crate::jobs::JobRuntime::failure)
        };
        if let Some(failure) = failure.as_mut() {
            loop {
                if let Some(value) = failure.borrow_and_update().clone() {
                    return error(value);
                }
                if failure.changed().await.is_err() {
                    break;
                }
            }
        }
        futures::future::pending().await
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn close_job_workers(&self) -> Result<(), ConnectError> {
        // Keep the runtime until all workers finish cleanup; callers that cancel close can wait again.
        let mut runtime = self.job_runtime.lock().await;
        if let Some(value) = runtime.as_ref() {
            value.close().await.map_err(error)?;
        }
        runtime.take();
        Ok(())
    }
    pub async fn job_node(&self, _: NodeRequest) -> Result<NodeInfo, ConnectError> {
        Ok(NodeInfo {
            node_id: self.query(0).await?.owner_id,
            ..Default::default()
        })
    }
    pub async fn job_submit(&self, request: SubmitJobRequest) -> Result<JobSnapshot, ConnectError> {
        self.ensure_open()?;
        #[cfg(not(target_arch = "wasm32"))]
        {
            let k = request
                .key
                .as_option()
                .ok_or_else(|| ConnectError::invalid_argument("job key required"))?;
            if request.target_node != self.job_store.node_id().await.map_err(error)? {
                return Err(ConnectError::invalid_argument("job target is another node"));
            }
            self.job_store
                .submit(db::SubmitJob {
                    namespace: k.namespace.clone(),
                    command_id: k.command_id.clone(),
                    target_node: request.target_node,
                    steps: request.steps,
                    step_ms: request.step_ms,
                })
                .await
                .map(snapshot)
                .map_err(error)
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = request;
            Err(ConnectError::unimplemented(
                "select a native execution node for controlled jobs",
            ))
        }
    }
    pub async fn job_query(&self, request: JobKey) -> Result<JobSnapshot, ConnectError> {
        self.ensure_open()?;
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.job_store
                .query(&key(&request))
                .await
                .map_err(error)?
                .map(snapshot)
                .ok_or_else(|| ConnectError::not_found("job not found"))
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = request;
            Err(ConnectError::unimplemented(
                "select a native execution node for controlled jobs",
            ))
        }
    }
    pub async fn job_cancel(&self, request: JobKey) -> Result<JobSnapshot, ConnectError> {
        self.ensure_open()?;
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.job_store
                .cancel(&key(&request))
                .await
                .map(snapshot)
                .map_err(error)
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = request;
            Err(ConnectError::unimplemented(
                "select a native execution node for controlled jobs",
            ))
        }
    }
    pub async fn job_list(&self, request: JobListRequest) -> Result<JobList, ConnectError> {
        self.ensure_open()?;
        #[cfg(not(target_arch = "wasm32"))]
        {
            let after =
                (!request.after_command_id.is_empty()).then_some(request.after_command_id.as_str());
            let rows = self
                .job_store
                .list(&request.namespace, after, request.limit)
                .await
                .map_err(error)?;
            Ok(JobList {
                jobs: rows.into_iter().map(snapshot).collect(),
                ..Default::default()
            })
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = request;
            Err(ConnectError::unimplemented(
                "select a native execution node for controlled jobs",
            ))
        }
    }
    pub fn job_watch(
        self: &Arc<Self>,
        key: JobKey,
    ) -> BoxStream<'static, Result<JobSnapshot, ConnectError>> {
        let owner = self.clone();
        Box::pin(async_stream::try_stream! {
            let _guard = owner.stats.watch();
            let mut changed = owner.replica_changed.clone();
            #[cfg(not(target_arch = "wasm32"))]
            let mut local = owner.job_store.subscribe().map_err(error)?;
            #[cfg(not(target_arch = "wasm32"))]
            let polling = owner.job_store.requires_polling();
            #[cfg(target_arch = "wasm32")]
            let polling = false;
            let mut latest = owner.job_query(key.clone()).await?;
            yield latest.clone();
            loop {
                let terminal = matches!(latest.state.as_str(), "completed" | "cancelled" | "failed");
                let refresh = tokio::select! { biased;
                    _ = owner.stop.cancelled() => break,
                    value = changed.changed() => { if value.is_err() { break; } true },
                    _ = async {
                        #[cfg(not(target_arch = "wasm32"))] { local.changed().await; }
                        #[cfg(target_arch = "wasm32")] { std::future::pending::<()>().await; }
                    } => true,
                    // External SQLite workers have no PG notifications; only watches of nonterminal states perform bounded refreshes.
                    _ = crate::sleep(Duration::from_millis(250)), if !terminal && polling => true,
                    _ = crate::sleep(Duration::from_secs(2)), if terminal || !polling => false,
                };
                if refresh { let next = owner.job_query(key.clone()).await?; if next == latest { continue; } latest = next; }
                yield latest.clone();
            }
        })
    }
}
macro_rules! client_method {
    ($name:ident, $request:ty, $response:ty, $rpc:ident) => {
        impl Client {
            pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
                self.run(async {
                    match &self.backend {
                        Backend::Direct(owner) => owner.$name(request).await,
                        Backend::Rpc(rpc) => Ok(rpc
                            .jobs()
                            .$rpc(
                                request,
                                connectrpc::client::CallOptions::default()
                                    .with_timeout(Duration::from_secs(5)),
                            )
                            .await?
                            .into_owned()),
                    }
                })
                .await
            }
        }
    };
}
client_method!(job_node, NodeRequest, NodeInfo, node_with_options);
client_method!(
    job_submit,
    SubmitJobRequest,
    JobSnapshot,
    submit_with_options
);
client_method!(job_query, JobKey, JobSnapshot, query_with_options);
client_method!(job_cancel, JobKey, JobSnapshot, cancel_with_options);
client_method!(job_list, JobListRequest, JobList, list_with_options);
impl Client {
    pub fn job_watch(&self, key: JobKey) -> BoxStream<'static, Result<JobSnapshot, ConnectError>> {
        let client = self.clone();
        let guard = self.stats.watch();
        self.managed_watch(Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let mut inner: BoxStream<'static, Result<JobSnapshot, ConnectError>> = match &client.backend {
                Backend::Direct(owner) => owner.job_watch(key),
                Backend::Rpc(rpc) => { let mut response = rpc.jobs().watch(key).await?; Box::pin(async_stream::try_stream! { while let Some(v) = response.message().await? { yield v.to_owned_message(); } }) }
            };
            loop { let value = tokio::select! { biased; _ = client.stop.cancelled() => break, value = inner.next() => value }; match value { Some(value) => yield value?, None => break } }
        }))
    }
}
#[allow(refining_impl_trait)]
impl JobService for Handler {
    async fn node(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, NodeRequest>,
    ) -> ServiceResult<NodeInfo> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .job_node(r.to_owned_message())
                .await?,
        ))
    }
    async fn submit(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, SubmitJobRequest>,
    ) -> ServiceResult<JobSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .job_submit(r.to_owned_message())
                .await?,
        ))
    }
    async fn query(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<JobSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .job_query(r.to_owned_message())
                .await?,
        ))
    }
    async fn cancel(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<JobSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .job_cancel(r.to_owned_message())
                .await?,
        ))
    }
    async fn list(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, JobListRequest>,
    ) -> ServiceResult<JobList> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .job_list(r.to_owned_message())
                .await?,
        ))
    }
    async fn watch(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<ServiceStream<JobSnapshot>> {
        Ok(Response::new(
            self.client(&ctx).await?.job_watch(r.to_owned_message()),
        ))
    }
}
