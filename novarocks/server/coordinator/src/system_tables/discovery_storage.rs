// SPDX-License-Identifier: Apache-2.0

use novarocks_connector_api::connector::DiscoveryAllocation;
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::statement_error::StatementError;
use novarocks_query_results::{ResultPayloadBytes, ResultWindowAlias};
use novarocks_scalar_types::{
    CompileControlError, ValueTypeStorageHold, ValueTypeStorageLifetime,
    owned_resources::layout::arc_layout,
};
use std::{
    alloc::Layout,
    sync::{Arc, Mutex},
};

/// Actual schema construction backing charged to this original statement.
pub(crate) struct DiscoveryStorage {
    bytes: Mutex<ResultPayloadBytes>,
}

impl DiscoveryStorage {
    pub(crate) fn try_new(window: &ResultWindowAlias) -> Result<Arc<Self>, StatementError> {
        let layout =
            arc_layout(Layout::new::<Self>()).map_err(|_| StatementError::ArithmeticOverflow)?;
        let header =
            u64::try_from(layout.size()).map_err(|_| StatementError::ArithmeticOverflow)?;
        let bytes = window.track_snapshot_bytes(header)?;
        Ok(Arc::new(Self {
            bytes: Mutex::new(bytes),
        }))
    }
}

impl ValueTypeStorageHold for DiscoveryStorage {}

impl DiscoveryAllocation for DiscoveryStorage {
    fn request(&self, layout: Layout) -> Result<(), CompileControlError> {
        let bytes = u64::try_from(layout.size()).map_err(|_| {
            CompileControlError::Source(SharedFailureCause::new(StatementError::ArithmeticOverflow))
        })?;
        let mut held = self
            .bytes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        held.try_grow(bytes)
            .inspect_err(|error| {
                tracing::debug!(
                    requested_bytes = bytes,
                    discovery_retained_bytes = held.bytes(),
                    error = %error,
                    "Connector metadata layout request refused"
                );
            })
            .map_err(|error| {
                CompileControlError::Source(SharedFailureCause::new(
                    novarocks_query::statement_error::StatementError::from(error),
                ))
            })
    }

    fn retention(self: Arc<Self>) -> ValueTypeStorageLifetime {
        ValueTypeStorageLifetime::held(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};

    #[test]
    fn metadata_discovery_reuses_the_original_window_through_storage_aliases() {
        let (_control, _root, capacity, _auth) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        let window = capacity.window_alias();
        let before = window.retained_payload_bytes();
        let allocation = DiscoveryStorage::try_new(&window).unwrap();
        let header_only = window.retained_payload_bytes();
        assert!(header_only > before);
        allocation
            .request(Layout::array::<u8>(100).unwrap())
            .unwrap();
        let retained = window.retained_payload_bytes();
        assert_eq!(retained, header_only + 100);

        let overflow = window.track_snapshot_bytes(u64::MAX - retained).unwrap();
        let too_wide = 1;
        let error = allocation
            .request(Layout::array::<u8>(too_wide).unwrap())
            .unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Resource);
        assert!(matches!(
            error,
            CompileControlError::Source(cause)
                if matches!(cause.downcast_ref::<StatementError>(), Some(StatementError::Result(novarocks_query_results::ResultError::ArithmeticOverflow)))
        ));
        drop(overflow);
        assert_eq!(window.retained_payload_bytes(), retained);

        let alias = Arc::clone(&allocation).retention();
        drop(allocation);
        assert_eq!(window.retained_payload_bytes(), retained);
        drop(alias);
        assert_eq!(window.retained_payload_bytes(), before);
    }
}
