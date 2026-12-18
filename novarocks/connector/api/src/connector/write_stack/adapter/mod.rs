// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The connector-private seam between concrete write domain types and the
//! neutral values the rest of the process moves.
//!
//! A connector implements [`TypedConnectorWriteRuntime`] with its own concrete commit
//! handle, writer handle, and commit fragment. Its codec and control code keep
//! a [`WriteRuntimeAdapter`] privately and use it to wrap and recover those
//! values. No installed role service exposes an adapter, an erased payload, or
//! a generic downcast operation, so a role host structurally cannot read or
//! forge connector write state.

use novarocks_connector_types::ConnectorWriteBinding;
use std::fmt::Debug;
use std::sync::Arc;

use crate::connector::write_stack::runtime::{
    ConnectorCommitFragment, ConnectorWriteCommitSession, ConnectorWriterHandle, OpaqueWritePayload,
};
use crate::connector::{
    CatalogConnectorBinding, CatalogHandle, ConnectorError, ConnectorErrorKind,
    ConnectorPayloadRetentionGuard,
};

/// One connector's concrete write domain, bound to one exact catalog generation.
pub trait TypedConnectorWriteRuntime: Send + Sync + 'static {
    /// The connector's coordinator-only write transaction or session.
    type CommitSession: Debug + Send + Sync + 'static;
    /// The connector's immutable logical write recipe. It is `Clone` because one
    /// logical target is copied to every physical writer placement.
    type WriterHandle: Clone + Debug + Send + Sync + 'static;
    /// One connector artifact description produced by one finished writer.
    type CommitFragment: Debug + Send + Sync + 'static;

    fn descriptor(&self) -> &CatalogConnectorBinding;
    fn catalog_handle(&self) -> &CatalogHandle;
}

pub struct WriteRuntimeAdapter<P> {
    connector: Arc<P>,
    binding: ConnectorWriteBinding,
}

impl<P> Clone for WriteRuntimeAdapter<P> {
    fn clone(&self) -> Self {
        Self {
            connector: self.connector.clone(),
            binding: self.binding.clone(),
        }
    }
}

impl<P: TypedConnectorWriteRuntime> WriteRuntimeAdapter<P> {
    pub fn new(connector: Arc<P>) -> Self {
        assert_eq!(
            connector.descriptor().catalog_name,
            *connector.catalog_handle().catalog_name(),
            "connector write runtime descriptor and catalog handle must name the same catalog"
        );
        let binding = ConnectorWriteBinding::new(
            connector.descriptor().clone(),
            connector.catalog_handle().clone(),
        );
        Self { connector, binding }
    }

    pub const fn binding(&self) -> &ConnectorWriteBinding {
        &self.binding
    }

    /// Wrap a connector commit session. The result never leaves the coordinator.
    pub fn wrap_commit_session(&self, commit: P::CommitSession) -> ConnectorWriteCommitSession {
        ConnectorWriteCommitSession::from_parts(
            self.binding.clone(),
            OpaqueWritePayload::new(commit),
        )
    }

    /// Wrap a connector writer recipe at a connector-owned codec or control
    /// boundary.
    pub fn wrap_writer_handle(&self, handle: P::WriterHandle) -> ConnectorWriterHandle {
        ConnectorWriterHandle::from_parts(self.binding.clone(), OpaqueWritePayload::new(handle))
    }

    /// Wrap one connector artifact description at a connector-owned codec or
    /// writer boundary.
    pub fn wrap_commit_fragment(&self, fragment: P::CommitFragment) -> ConnectorCommitFragment {
        ConnectorCommitFragment::from_parts(self.binding.clone(), OpaqueWritePayload::new(fragment))
    }

    /// Retain an already-admitted original holder in the same Arc as the
    /// Connector artifact. This neither authorizes allocation nor estimates the
    /// graph; the original creator must check its complete coexistence budget.
    pub fn wrap_retained_commit_fragment(
        &self,
        fragment: P::CommitFragment,
        retention: crate::connector::ConnectorPayloadRetentionGuard,
    ) -> ConnectorCommitFragment {
        ConnectorCommitFragment::from_parts(
            self.binding.clone(),
            OpaqueWritePayload::retained(fragment, retention, None),
        )
    }

    /// Attach the exact amount already reserved by the connector's decode
    /// author. The amount describes this receipt and grants no budget.
    pub fn wrap_measured_commit_fragment(
        &self,
        fragment: P::CommitFragment,
        bytes: usize,
        receipt: ConnectorPayloadRetentionGuard,
    ) -> ConnectorCommitFragment {
        ConnectorCommitFragment::from_parts(
            self.binding.clone(),
            OpaqueWritePayload::retained(fragment, receipt, Some(bytes)),
        )
    }

    /// Recover a connector commit session only through this adapter's exact
    /// binding.
    pub fn commit_session<'a>(
        &self,
        handle: &'a ConnectorWriteCommitSession,
    ) -> Result<&'a P::CommitSession, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        handle.payload().downcast_ref().ok_or_else(type_error)
    }

    /// Recover a connector writer recipe only through this adapter's exact
    /// binding.
    pub fn writer_handle<'a>(
        &self,
        handle: &'a ConnectorWriterHandle,
    ) -> Result<&'a P::WriterHandle, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        handle.payload().downcast_ref().ok_or_else(type_error)
    }

    /// Recover a connector artifact description only through this adapter's
    /// exact binding.
    pub fn commit_fragment<'a>(
        &self,
        fragment: &'a ConnectorCommitFragment,
    ) -> Result<&'a P::CommitFragment, ConnectorError> {
        if fragment.binding() != &self.binding {
            return Err(binding_error());
        }
        fragment.payload().downcast_ref().ok_or_else(type_error)
    }

    /// Inspect the original paid value after checking that it can move.
    pub fn measured_commit_fragment<'a>(
        &self,
        fragment: &'a ConnectorCommitFragment,
    ) -> Result<(&'a P::CommitFragment, usize), ConnectorError> {
        if fragment.binding() != &self.binding {
            return Err(binding_error());
        }
        if !fragment.payload().is_unique() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "cannot move a commit fragment while its original payload has another owner",
            ));
        }
        fragment.payload().measured().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector write value has no measured decode receipt for this connector",
            )
        })
    }

    /// Move the uniquely owned domain value and its original paid receipt.
    /// A refused extraction leaves the original slot and holder intact.
    pub fn take_measured_commit_fragment(
        &self,
        slot: &mut Option<ConnectorCommitFragment>,
    ) -> Result<(P::CommitFragment, ConnectorPayloadRetentionGuard), ConnectorError> {
        let fragment = slot.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "empty commit fragment slot",
            )
        })?;
        self.measured_commit_fragment(fragment)?;
        Ok(slot
            .take()
            .expect("checked commit fragment slot")
            .into_payload()
            .into_measured())
    }
}

fn binding_error() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "connector write value does not belong to this exact connector generation",
    )
}

fn type_error() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "connector write value payload does not match its connector domain type",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::{CatalogName, CatalogVersion, ConnectorName};

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct FakeCommit(u8);

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct FakeWriterHandle(u8);

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct FakeCommitFragment(u8);

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct OtherWriterHandle(u8);

    struct FakeConnector {
        descriptor: CatalogConnectorBinding,
        catalog_handle: CatalogHandle,
    }

    impl FakeConnector {
        fn new(catalog: &str, version: u8) -> Arc<Self> {
            let catalog_name = CatalogName::parse(catalog).expect("catalog name");
            Arc::new(Self {
                descriptor: CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("fake").expect("connector name"),
                    catalog_name: catalog_name.clone(),
                },
                catalog_handle: CatalogHandle::new(
                    catalog_name,
                    CatalogVersion::from_bytes([version; 32]),
                ),
            })
        }
    }

    impl TypedConnectorWriteRuntime for FakeConnector {
        type CommitSession = FakeCommit;
        type WriterHandle = FakeWriterHandle;
        type CommitFragment = FakeCommitFragment;

        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }

        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }
    }

    struct OtherConnector {
        descriptor: CatalogConnectorBinding,
        catalog_handle: CatalogHandle,
    }

    impl TypedConnectorWriteRuntime for OtherConnector {
        type CommitSession = FakeCommit;
        type WriterHandle = OtherWriterHandle;
        type CommitFragment = FakeCommitFragment;

        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }

        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog_handle
        }
    }

    #[derive(Debug)]
    struct TrackedFragment {
        value: u8,
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }
    impl Drop for TrackedFragment {
        fn drop(&mut self) {
            self.events.lock().unwrap().push("payload");
        }
    }
    struct TrackedRetention(Arc<std::sync::Mutex<Vec<&'static str>>>);
    impl Drop for TrackedRetention {
        fn drop(&mut self) {
            self.0.lock().unwrap().push("retention");
        }
    }
    struct TrackedConnector(Arc<FakeConnector>);
    impl TypedConnectorWriteRuntime for TrackedConnector {
        type CommitSession = FakeCommit;
        type WriterHandle = FakeWriterHandle;
        type CommitFragment = TrackedFragment;
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.0.descriptor
        }
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.0.catalog_handle
        }
    }

    #[test]
    fn opaque_alias_retains_the_original_holder_until_its_real_payload_exits() {
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let adapter =
            WriteRuntimeAdapter::new(Arc::new(TrackedConnector(FakeConnector::new("unit", 1))));
        let fragment = adapter.wrap_retained_commit_fragment(
            TrackedFragment {
                value: 9,
                events: Arc::clone(&events),
            },
            crate::connector::ConnectorPayloadRetentionGuard::new(TrackedRetention(Arc::clone(
                &events,
            ))),
        );
        assert_eq!(adapter.commit_fragment(&fragment).unwrap().value, 9);
        let opaque_alias = fragment.payload().clone();
        drop(fragment);
        assert!(events.lock().unwrap().is_empty());
        assert_eq!(
            opaque_alias
                .downcast_ref::<TrackedFragment>()
                .unwrap()
                .value,
            9
        );
        drop(opaque_alias);
        assert_eq!(*events.lock().unwrap(), vec!["payload", "retention"]);
    }

    #[test]
    fn measured_fragment_extraction_moves_the_exact_original_holder() {
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let adapter =
            WriteRuntimeAdapter::new(Arc::new(TrackedConnector(FakeConnector::new("unit", 1))));
        let foreign =
            WriteRuntimeAdapter::new(Arc::new(TrackedConnector(FakeConnector::new("unit", 2))));
        let mut fragment = Some(adapter.wrap_measured_commit_fragment(
            TrackedFragment {
                value: 9,
                events: Arc::clone(&events),
            },
            67,
            ConnectorPayloadRetentionGuard::new(TrackedRetention(Arc::clone(&events))),
        ));
        let (_, bytes) = adapter
            .measured_commit_fragment(fragment.as_ref().unwrap())
            .unwrap();
        assert_eq!(bytes, 67);
        assert!(
            foreign
                .take_measured_commit_fragment(&mut fragment)
                .is_err()
        );
        let alias = fragment.as_ref().unwrap().payload().clone();
        assert!(
            adapter
                .take_measured_commit_fragment(&mut fragment)
                .is_err()
        );
        assert!(events.lock().unwrap().is_empty());
        drop(alias);
        let (payload, receipt) = adapter
            .take_measured_commit_fragment(&mut fragment)
            .unwrap();
        assert!(fragment.is_none());
        assert_eq!(payload.value, 9);
        drop(payload);
        assert_eq!(events.lock().unwrap().as_slice(), ["payload"]);
        drop(receipt);
        assert_eq!(events.lock().unwrap().as_slice(), ["payload", "retention"]);
    }

    #[test]
    fn wrapped_write_values_round_trip_through_their_own_adapter() {
        let adapter = WriteRuntimeAdapter::new(FakeConnector::new("unit", 1));
        let commit = adapter.wrap_commit_session(FakeCommit(7));
        let handle = adapter.wrap_writer_handle(FakeWriterHandle(8));
        let fragment = adapter.wrap_commit_fragment(FakeCommitFragment(9));

        assert_eq!(
            adapter.commit_session(&commit).expect("commit"),
            &FakeCommit(7)
        );
        assert_eq!(
            adapter.writer_handle(&handle).expect("handle"),
            &FakeWriterHandle(8)
        );
        assert_eq!(
            adapter.commit_fragment(&fragment).expect("fragment"),
            &FakeCommitFragment(9)
        );
        assert_eq!(commit.binding(), adapter.binding());
        assert_eq!(handle.binding(), adapter.binding());
        assert_eq!(fragment.binding(), adapter.binding());
    }

    #[test]
    fn a_writer_handle_copy_stays_recoverable_because_copies_are_the_production_shape() {
        let adapter = WriteRuntimeAdapter::new(FakeConnector::new("unit", 1));
        let handle = adapter.wrap_writer_handle(FakeWriterHandle(3));
        let copies = vec![handle.clone(), handle.clone(), handle];
        for copy in &copies {
            assert_eq!(
                adapter.writer_handle(copy).expect("copy"),
                &FakeWriterHandle(3)
            );
        }
    }

    #[test]
    fn a_later_generation_of_the_same_catalog_cannot_recover_an_earlier_value() {
        let current = WriteRuntimeAdapter::new(FakeConnector::new("unit", 1));
        let replacement = WriteRuntimeAdapter::new(FakeConnector::new("unit", 2));
        let handle = current.wrap_writer_handle(FakeWriterHandle(4));

        assert_eq!(
            replacement
                .writer_handle(&handle)
                .expect_err("foreign generation")
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }

    #[test]
    fn another_catalog_cannot_recover_a_value() {
        let mine = WriteRuntimeAdapter::new(FakeConnector::new("unit", 1));
        let theirs = WriteRuntimeAdapter::new(FakeConnector::new("other", 1));
        let commit = mine.wrap_commit_session(FakeCommit(5));

        assert_eq!(
            theirs
                .commit_session(&commit)
                .expect_err("foreign catalog")
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }

    #[test]
    fn a_same_binding_adapter_with_a_different_domain_type_is_corrupt_data_not_a_silent_cast() {
        let catalog_name = CatalogName::parse("unit").expect("catalog name");
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("fake").expect("connector name"),
            catalog_name: catalog_name.clone(),
        };
        let catalog_handle = CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([1; 32]));
        let mine = WriteRuntimeAdapter::new(FakeConnector::new("unit", 1));
        let impostor = WriteRuntimeAdapter::new(Arc::new(OtherConnector {
            descriptor,
            catalog_handle,
        }));
        assert_eq!(impostor.binding(), mine.binding());

        let handle = mine.wrap_writer_handle(FakeWriterHandle(6));
        assert_eq!(
            impostor
                .writer_handle(&handle)
                .expect_err("mismatched domain type")
                .kind(),
            ConnectorErrorKind::CorruptData
        );
    }
}
