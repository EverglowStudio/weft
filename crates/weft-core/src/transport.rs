use bytes::Bytes;
use connectrpc::{
    ConnectError,
    client::{ClientBody, ClientTransport},
};
use futures::future::BoxFuture;
#[cfg(not(target_arch = "wasm32"))]
use http_body_util::BodyExt;
use http_body_util::combinators::UnsyncBoxBody;
use std::sync::Arc;
pub type Body = UnsyncBoxBody<Bytes, ConnectError>;
#[derive(Clone)]
pub enum Transport {
    Port(Arc<crate::port::Endpoint>),
    #[cfg(not(target_arch = "wasm32"))]
    Http(Arc<connectrpc::client::HttpClient>),
    #[cfg(target_arch = "wasm32")]
    Fetch,
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    Unix(connectrpc::client::SharedHttp2Connection),
}
impl ClientTransport for Transport {
    type ResponseBody = Body;
    type Error = ConnectError;
    fn send(
        &self,
        request: http::Request<ClientBody>,
    ) -> BoxFuture<'static, Result<http::Response<Body>, ConnectError>> {
        let transport = self.clone();
        Box::pin(async move {
            match transport {
                Self::Port(endpoint) => endpoint.send_request(request).await,
                #[cfg(not(target_arch = "wasm32"))]
                Self::Http(client) => client
                    .send(request)
                    .await
                    .map(|r| {
                        r.map(|b| {
                            b.map_err(|e| ConnectError::unavailable(e.to_string()))
                                .boxed_unsync()
                        })
                    })
                    .map_err(|e| ConnectError::unavailable(e.to_string())),
                #[cfg(target_arch = "wasm32")]
                Self::Fetch => crate::fetch::send(request).await,
                #[cfg(all(unix, not(target_arch = "wasm32")))]
                Self::Unix(client) => client
                    .send(request)
                    .await
                    .map(|r| {
                        r.map(|b| {
                            b.map_err(|e| ConnectError::unavailable(e.to_string()))
                                .boxed_unsync()
                        })
                    })
                    .map_err(|e| ConnectError::unavailable(e.to_string())),
            }
        })
    }
}
