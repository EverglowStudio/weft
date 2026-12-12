//! Shared Item document editing sessions and error/connection state used by applications.
pub mod documents;
mod state;
pub use state::{UiError, UiPhase};
