//! Provider transport bound to one host-issued attempt and route lease.
//! The caller must cancel the token on task cancellation or lease revocation.
//! Keep the host lease alive until every response and TCP stream has closed.
pub use weft_plugin_sdk::ProviderCapacity;
pub use weft_plugin_sdk::route::*;
