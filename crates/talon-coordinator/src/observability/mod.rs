//! Coordinator metrics and shared-state readiness.

mod heartbeats;
mod metrics;
mod state;

pub use crate::api::admin::{admin_router, secured_admin_router, serve_admin, serve_admin_secured};
pub use metrics::{ControlOperation, CoordinatorConnectionGuard, CoordinatorMetrics};
pub use state::CoordinatorObservability;
#[cfg(test)]
pub(crate) use state::{observability, observability_with_state_failure_grace, worker_status};

use std::time::{SystemTime, UNIX_EPOCH};

use crate::StateStoreError;

pub(crate) fn state_error_kind(error: &StateStoreError) -> &'static str {
    match error {
        StateStoreError::Authentication { .. } => "authentication",
        StateStoreError::PermissionDenied { .. } => "permission_denied",
        StateStoreError::Timeout { .. } => "timeout",
        StateStoreError::Unavailable { .. } => "unavailable",
        StateStoreError::Compacted { .. } => "compacted",
        StateStoreError::WatchLagged { .. } => "watch_lagged",
        StateStoreError::InvalidRegistry { .. }
        | StateStoreError::InvalidRecord(_)
        | StateStoreError::InvalidLeaseTtl(_)
        | StateStoreError::InvalidRevision { .. } => "invalid",
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
