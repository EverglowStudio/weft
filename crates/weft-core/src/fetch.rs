//! Incremental Fetch transport; JS handles, readers, and futures remain in the same realm.
use crate::transport::Body;
use bytes::Bytes;
use connectrpc::{ConnectError, client::ClientBody};
use futures::future::BoxFuture;
use http_body::Frame;
use http_body_util::BodyExt;
use send_wrapper::SendWrapper;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;

pub fn send(
    request: http::Request<ClientBody>,
) -> BoxFuture<'static, Result<http::Response<Body>, ConnectError>> {
    // Use a checked safe wrapper to adapt to Send only at this private system I/O boundary.
    // This crate rejects WASM atomics builds; wrapped values never leave their realm.
    Box::pin(SendWrapper::new(fetch(request)))
}
fn js_error(value: JsValue) -> ConnectError {
    ConnectError::unavailable(format!("Fetch I/O: {value:?}"))
}
async fn fetch(request: http::Request<ClientBody>) -> Result<http::Response<Body>, ConnectError> {
    let (parts, body) = request.into_parts();
    let bytes = http_body_util::Limited::new(body, 70_000)
        .collect()
        .await
        .map_err(|e| ConnectError::resource_exhausted(e.to_string()))?
        .to_bytes();
    let headers = web_sys::Headers::new().map_err(js_error)?;
    for (key, value) in &parts.headers {
        headers
            .append(
                key.as_str(),
                value
                    .to_str()
                    .map_err(|e| ConnectError::invalid_argument(e.to_string()))?,
            )
            .map_err(js_error)?;
    }
    let controller = web_sys::AbortController::new().map_err(js_error)?;
    let mut guard = AbortGuard(Some(controller.clone()));
    let init = web_sys::RequestInit::new();
    init.set_method(parts.method.as_str());
    init.set_headers(&headers);
    init.set_body(&js_sys::Uint8Array::from(bytes.as_ref()));
    init.set_signal(Some(&controller.signal()));
    let request =
        web_sys::Request::new_with_str_and_init(&parts.uri.to_string(), &init).map_err(js_error)?;
    let global = js_sys::global();
    let fetch: js_sys::Function = js_sys::Reflect::get(&global, &"fetch".into())
        .map_err(js_error)?
        .dyn_into()
        .map_err(js_error)?;
    let promise: js_sys::Promise = fetch
        .call1(&global, &request)
        .map_err(js_error)?
        .dyn_into()
        .map_err(js_error)?;
    let response: web_sys::Response = JsFuture::from(promise)
        .await
        .map_err(js_error)?
        .dyn_into()
        .map_err(js_error)?;
    let mut builder = http::Response::builder().status(response.status());
    if let Some(entries) = js_sys::try_iter(&response.headers()).map_err(js_error)? {
        for pair in entries {
            let pair: js_sys::Array = pair.map_err(js_error)?.into();
            if let (Some(key), Some(value)) = (pair.get(0).as_string(), pair.get(1).as_string()) {
                // Fetch has already transparently decoded the HTTP content encoding.
                if key != "content-encoding" && key != "content-length" {
                    builder = builder.header(key, value);
                }
            }
        }
    }
    let reader: web_sys::ReadableStreamDefaultReader = response
        .body()
        .ok_or_else(|| ConnectError::unavailable("missing Fetch response body"))?
        .get_reader()
        .dyn_into()
        .map_err(|e: js_sys::Object| js_error(e.into()))?;
    guard.0.take();
    let body = FetchBody(SendWrapper::new(LocalBody {
        reader: Some(reader),
        controller,
        pending: None,
        ended: false,
    }));
    builder
        .body(body.boxed_unsync())
        .map_err(|e| ConnectError::internal(e.to_string()))
}
struct AbortGuard(Option<web_sys::AbortController>);
impl Drop for AbortGuard {
    fn drop(&mut self) {
        if let Some(controller) = &self.0 {
            controller.abort();
        }
    }
}
struct LocalBody {
    reader: Option<web_sys::ReadableStreamDefaultReader>,
    controller: web_sys::AbortController,
    pending: Option<Pin<Box<JsFuture>>>,
    ended: bool,
}
struct FetchBody(SendWrapper<LocalBody>);
impl http_body::Body for FetchBody {
    type Data = Bytes;
    type Error = ConnectError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, ConnectError>>> {
        let body = &mut *self.0;
        if body.ended {
            return Poll::Ready(None);
        }
        if body.pending.is_none() {
            body.pending = Some(Box::pin(JsFuture::from(
                body.reader.as_ref().unwrap().read(),
            )));
        }
        let result = match body.pending.as_mut().unwrap().as_mut().poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(v) => v,
        };
        body.pending.take();
        match result {
            Err(error) => {
                body.ended = true;
                Poll::Ready(Some(Err(js_error(error))))
            }
            Ok(result) => {
                if js_sys::Reflect::get(&result, &"done".into())
                    .ok()
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    body.ended = true;
                    if let Some(reader) = body.reader.take() {
                        reader.release_lock();
                    }
                    return Poll::Ready(None);
                }
                let value = match js_sys::Reflect::get(&result, &"value".into()) {
                    Ok(v) => js_sys::Uint8Array::new(&v),
                    Err(e) => {
                        body.ended = true;
                        return Poll::Ready(Some(Err(js_error(e))));
                    }
                };
                // Process one native Fetch chunk at a time and bound the accepted chunk size;
                // do not collect the entire stream or wait for EOF before processing it.
                if value.length() > 131_072 {
                    body.ended = true;
                    return Poll::Ready(Some(Err(ConnectError::resource_exhausted(
                        "Fetch chunk exceeds 128 KiB bound",
                    ))));
                }
                Poll::Ready(Some(Ok(Frame::data(Bytes::from(value.to_vec())))))
            }
        }
    }
}
impl Drop for LocalBody {
    fn drop(&mut self) {
        self.controller.abort();
        self.pending.take();
        if let Some(reader) = self.reader.take() {
            let promise = reader.cancel();
            let cleanup = async move {
                let _ = JsFuture::from(promise).await;
                reader.release_lock();
            };
            if let Some(context) = uniffi_core::async_runtime::current_context() {
                let _ = context.defer_cleanup(cleanup);
            } else {
                crate::spawn(cleanup);
            }
        }
    }
}
