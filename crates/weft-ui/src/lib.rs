//! Shared Item document editing sessions and error/connection state used by applications.
pub mod documents;
mod state;
pub use state::{UiError, UiPhase};

use uniffi_core::async_runtime::CancellationToken;

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
