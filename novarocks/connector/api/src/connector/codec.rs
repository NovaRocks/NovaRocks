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

//! Provider-neutral connector codec contracts.
//!
//! This module deliberately contains no protobuf or application types. A wire
//! adapter validates the public envelope first, then gives the private payload
//! and this bounded context to the exact registered provider codec.

use bytes::Bytes;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use super::read_stack::{
    ConnectorReadColumnHandle, ConnectorReadRelation, ConnectorReadSplit, ConnectorReadSplitFacts,
    ConnectorReadTransactionHandle,
};
use super::write_stack::{ConnectorCommitFragment, ConnectorWriterHandle};

use novarocks_connector_types::{
    ConnectorCodecError, ConnectorDecodeLedger, ConnectorEncodedPayload, ConnectorEnvelopeHeader,
    ConnectorReadRelationPayload, ConnectorReadSplitPayload,
};

/// Immutable binding facts plus the caller-owned structural budget available
/// to one provider-private decoder. It exposes no request, credential, I/O or
/// runtime resource capability.
pub struct ConnectorDecodeContext<'a> {
    expected_header: &'a ConnectorEnvelopeHeader,
    ledger: &'a mut ConnectorDecodeLedger,
    compile_checkpoints: Option<CompileCheckpoints<'a>>,
}

impl<'a> ConnectorDecodeContext<'a> {
    pub fn new(
        expected_header: &'a ConnectorEnvelopeHeader,
        ledger: &'a mut ConnectorDecodeLedger,
    ) -> Self {
        Self {
            expected_header,
            ledger,
            compile_checkpoints: None,
        }
    }

    /// Pure preparation borrows the original caller control; the decoded value
    /// retains no control object. Structural byte limits remain independent.
    pub fn try_new_for_compile(
        expected_header: &'a ConnectorEnvelopeHeader,
        ledger: &'a mut ConnectorDecodeLedger,
        control: &'a dyn PureCompileControl,
    ) -> Result<Self, ConnectorCodecError> {
        let checkpoints = CompileCheckpoints::try_new(control, CompilePhase::ProviderValidation)?;
        Ok(Self {
            expected_header,
            ledger,
            compile_checkpoints: Some(checkpoints),
        })
    }

    /// Runtime decoding borrows the installed Task's checkpoints. Only the
    /// caller can inspect the live stop, deadline and memory limit.
    pub fn try_new_for_read(
        expected_header: &'a ConnectorEnvelopeHeader,
        ledger: &'a mut ConnectorDecodeLedger,
        control: &'a dyn PureCompileControl,
    ) -> Result<Self, ConnectorCodecError> {
        let checkpoints = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
        Ok(Self {
            expected_header,
            ledger,
            compile_checkpoints: Some(checkpoints),
        })
    }

    pub const fn is_compile_observed(&self) -> bool {
        self.compile_checkpoints.is_some()
    }

    /// Account one bounded operation against the original compile or Task control.
    pub fn observe_compile_step(&mut self) -> Result<(), ConnectorCodecError> {
        if let Some(checkpoints) = &mut self.compile_checkpoints {
            checkpoints.step()?;
        }
        Ok(())
    }

    /// Observe the tail before handing work or values to another owner. Opaque
    /// library calls still require finite input bounds of their own.
    pub fn flush_compile_control(&mut self) -> Result<(), ConnectorCodecError> {
        if let Some(checkpoints) = &mut self.compile_checkpoints {
            checkpoints.flush()?;
        }
        Ok(())
    }

    /// A domain constructor can return its own error type while the
    /// checkpoints keep the first interruption for the outer codec.
    pub fn check_read_control(&mut self) -> Result<(), novarocks_connector_types::ConnectorError> {
        if let Some(checkpoints) = &mut self.compile_checkpoints {
            checkpoints
                .flush()
                .map_err(novarocks_connector_types::ConnectorError::compile_interruption)?;
        }
        Ok(())
    }

    pub const fn expected_header(&self) -> &ConnectorEnvelopeHeader {
        self.expected_header
    }

    pub fn ledger(&mut self) -> &mut ConnectorDecodeLedger {
        self.ledger
    }

    pub fn validate_header(
        &self,
        actual: &ConnectorEnvelopeHeader,
    ) -> Result<(), ConnectorCodecError> {
        actual.validate_expected(
            self.expected_header.provider_id(),
            self.expected_header.catalog(),
            self.expected_header.category(),
        )
    }
}

/// A provider-owned pure encoder for one concrete value category.
pub trait ConnectorPrivateEncoder<T>: Send + Sync {
    fn encode_private(&self, value: &T) -> Result<Bytes, ConnectorCodecError>;
}

/// A provider-owned pure decoder for one concrete value category.
pub trait ConnectorPrivateDecoder<T>: Send + Sync {
    fn decode_private(
        &self,
        payload: &[u8],
        context: &mut ConnectorDecodeContext<'_>,
    ) -> Result<T, ConnectorCodecError>;
}

/// Public scheduling category paired with one provider-private split payload.
pub trait ConnectorReadWireEncoder: Send + Sync {
    fn owner(&self) -> &str;

    fn encode_relation_payload(
        &self,
        relation: &ConnectorReadRelation,
    ) -> Result<ConnectorReadRelationPayload, ConnectorCodecError>;

    fn encode_column_payload(
        &self,
        column: &ConnectorReadColumnHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError>;

    fn encode_transaction_payload(
        &self,
        transaction: &ConnectorReadTransactionHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError>;

    fn encode_split_payload(
        &self,
        split: &ConnectorReadSplit,
    ) -> Result<ConnectorReadSplitPayload, ConnectorCodecError>;
}

/// BE-facing provider codec facet. Public protobuf validation has completed
/// before these methods receive an SPI payload.
pub trait ConnectorReadWireDecoder: Send + Sync {
    fn owner(&self) -> &str;

    fn decode_relation_payload(
        &self,
        payload: &ConnectorReadRelationPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadRelation, ConnectorCodecError>;

    fn decode_column_payload(
        &self,
        payload: &ConnectorEncodedPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, ConnectorCodecError>;

    fn decode_transaction_payload(
        &self,
        payload: &ConnectorEncodedPayload,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, ConnectorCodecError>;

    fn decode_split_payload(
        &self,
        payload: &ConnectorReadSplitPayload,
        facts: &ConnectorReadSplitFacts,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadSplit, ConnectorCodecError>;
}

pub trait ConnectorWriteHandleWireEncoder: Send + Sync {
    fn owner(&self) -> &str;

    fn encode_writer_handle_payload(
        &self,
        handle: &ConnectorWriterHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError>;
}

pub trait ConnectorWriteHandleWireDecoder: Send + Sync {
    fn owner(&self) -> &str;

    fn decode_writer_handle_payload(
        &self,
        payload: &ConnectorEncodedPayload,
    ) -> Result<ConnectorWriterHandle, ConnectorCodecError>;
}

pub trait ConnectorWriteFragmentWireEncoder: Send + Sync {
    fn owner(&self) -> &str;

    fn encode_commit_fragment_payload(
        &self,
        fragment: &ConnectorCommitFragment,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError>;
}

pub trait ConnectorWriteFragmentWireDecoder: Send + Sync {
    fn owner(&self) -> &str;

    /// Retain the original result-window receipt for any newly owned artifact
    /// backing until the decoded provider value exits.
    fn decode_commit_fragment_payload(
        &self,
        payload: &ConnectorEncodedPayload,
        author: &super::ConnectorPayloadRetentionGuard,
    ) -> Result<ConnectorCommitFragment, ConnectorCodecError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::{
        CatalogHandle, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
    };
    use novarocks_connector_types::*;
    use novarocks_scalar_types::CompileControlError;
    use std::error::Error;

    fn header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
        ConnectorEnvelopeHeader::new(
            ConnectorProviderId::parse("iceberg").unwrap(),
            CatalogHandle::new(
                ConnectorInstanceId::try_from_canonical("lake").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            category,
        )
    }

    #[test]
    fn decode_ledger_keeps_raw_retained_item_and_depth_limits_independent() {
        let limits = ConnectorDecodeLimits::try_new(8, 16, 6, 2, 3).unwrap();
        let mut ledger = ConnectorDecodeLedger::new(limits);
        ledger.charge_raw(8).unwrap();
        ledger.charge_retained(16).unwrap();
        ledger.charge_items(2).unwrap();
        ledger.charge_scalar(6).unwrap();
        ledger.check_depth(3).unwrap();
        assert_eq!(ledger.raw_bytes(), 8);
        assert_eq!(ledger.retained_bytes(), 16);
        assert_eq!(ledger.items(), 2);
        assert_eq!(ledger.scalar_bytes(), 6);
        assert_eq!(
            ledger.charge_raw(1).unwrap_err().kind(),
            &ConnectorCodecErrorKind::Capacity
        );
        assert_eq!(
            ledger.charge_retained(1).unwrap_err().kind(),
            &ConnectorCodecErrorKind::Capacity
        );
        assert_eq!(
            ledger.charge_items(1).unwrap_err().kind(),
            &ConnectorCodecErrorKind::Capacity
        );
        assert_eq!(
            ledger.charge_scalar(1).unwrap_err().kind(),
            &ConnectorCodecErrorKind::Capacity
        );
        assert_eq!(
            ledger.check_depth(4).unwrap_err().kind(),
            &ConnectorCodecErrorKind::Capacity
        );
    }

    #[test]
    fn refused_charge_does_not_mutate_the_ledger() {
        let limits = ConnectorDecodeLimits::try_new(8, 8, 8, 8, 8).unwrap();
        let mut ledger = ConnectorDecodeLedger::new(limits);
        ledger.charge_raw(7).unwrap();
        let checkpoint = ledger.checkpoint();
        use novarocks_failure_types::{
            FailureClass, FailureProjection, ResourceDimension, ResourceScope,
        };
        let refusal = ledger.charge_raw(2).expect_err("7 + 2 exceeds 8");
        let fact = refusal.failure_fact();
        assert_eq!(fact.class(), FailureClass::Resource);
        let resource = fact.resource().expect("known ledger quantities");
        assert_eq!(resource.dimension, ResourceDimension::Bytes);
        assert_eq!(resource.request_scope, Some(ResourceScope::Request));
        assert_eq!(resource.constraint_scope, Some(ResourceScope::Request));
        assert_eq!(
            (
                resource.requested,
                resource.required_growth,
                resource.committed,
                resource.limit,
                resource.live
            ),
            (Some(2), Some(2), Some(7), Some(8), None)
        );
        assert_eq!(ledger.raw_bytes(), 7);
        let depth = ledger
            .check_depth(9)
            .expect_err("absolute depth exceeds 8")
            .failure_fact()
            .resource()
            .unwrap();
        assert_eq!(
            (depth.dimension, depth.requested, depth.limit),
            (ResourceDimension::Positions, Some(9), Some(8))
        );
        assert_eq!(
            (depth.committed, depth.required_growth, depth.live),
            (None, None, None)
        );
        ledger.charge_scalar(4).unwrap();
        ledger.rollback(checkpoint);
        assert_eq!(ledger.scalar_bytes(), 0);
    }

    #[test]
    fn envelope_header_requires_exact_provider_catalog_and_category() {
        let expected = header(ConnectorCodecCategory::ReadSplit);
        expected
            .validate_expected::<ConnectorCodecError>(
                expected.provider_id(),
                expected.catalog(),
                ConnectorCodecCategory::ReadSplit,
            )
            .unwrap();

        let wrong_catalog = CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical("lake").unwrap(),
            CatalogVersion::from_bytes([8; 32]),
        );
        assert_eq!(
            expected
                .validate_expected::<ConnectorCodecError>(
                    expected.provider_id(),
                    &wrong_catalog,
                    ConnectorCodecCategory::ReadSplit,
                )
                .unwrap_err()
                .kind(),
            &ConnectorCodecErrorKind::InconsistentFields
        );
        assert_eq!(
            expected
                .validate_expected::<ConnectorCodecError>(
                    expected.provider_id(),
                    expected.catalog(),
                    ConnectorCodecCategory::ReadTable,
                )
                .unwrap_err()
                .kind(),
            &ConnectorCodecErrorKind::InconsistentFields
        );
        assert_eq!(
            expected
                .validate_expected::<ConnectorCodecError>(
                    &ConnectorProviderId::parse("different").unwrap(),
                    expected.catalog(),
                    ConnectorCodecCategory::ReadSplit,
                )
                .unwrap_err()
                .source()
                .and_then(|source| source.downcast_ref::<ConnectorCodecContractError>()),
            Some(&ConnectorCodecContractError::ProviderMismatch)
        );
    }

    #[test]
    fn decode_limits_are_finite() {
        assert!(ConnectorDecodeLimits::try_new(0, 1, 1, 1, 1).is_err());
        assert!(
            ConnectorDecodeLimits::try_new(1, 1, 1, 1, MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH)
                .is_ok()
        );
        assert!(
            ConnectorDecodeLimits::try_new(1, 1, 1, 1, MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH + 1)
                .is_err()
        );
    }

    #[test]
    fn field_paths_are_owned_and_bounded() {
        let path = ConnectorFieldPath::root("relation")
            .field("columns")
            .index(2)
            .map_key("field-id");
        assert_eq!(path.to_string(), "relation.columns[2][\"field-id\"]");
        let mut too_deep = ConnectorFieldPath::root("root");
        for _ in 0..MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH {
            too_deep = too_deep.field("child");
        }
        let error =
            ConnectorCodecError::new(too_deep, ConnectorCodecErrorKind::InvalidValue, "bad");
        assert_eq!(error.path().to_string(), "connector_payload");
    }

    #[test]
    fn depth_guard_releases_its_level_and_errors_are_redacted_and_bounded() {
        let limits = ConnectorDecodeLimits::try_new(8, 8, 8, 8, 1).unwrap();
        let mut ledger = ConnectorDecodeLedger::new(limits);
        {
            let mut level = ledger.enter_depth().unwrap();
            assert_eq!(
                level.ledger().enter_depth().unwrap_err().kind(),
                &ConnectorCodecErrorKind::Capacity
            );
        }
        ledger.enter_depth().unwrap();

        let error = ConnectorCodecError::new(
            ConnectorFieldPath::root("payload"),
            ConnectorCodecErrorKind::InvalidValue,
            format!("password=canary {}", "x".repeat(1024)),
        );
        assert!(!error.detail().contains("canary"));
        assert!(error.detail().contains("password=[REDACTED]"));
        assert!(error.detail().len() <= MAX_CONNECTOR_CODEC_ERROR_DETAIL_BYTES);
    }

    #[test]
    fn codec_projection_preserves_control_contract_and_unknown_provider_quantities() {
        use novarocks_failure_types::{FailureClass, FailureEvidence, FailureProjection};
        for original in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let codec = ConnectorCodecError::from(original.clone())
                .with_path(ConnectorFieldPath::root("scan"));
            assert_eq!(codec.failure_fact(), original.failure_fact());
            assert_eq!(
                codec
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&original)
            );
        }
        let original = ConnectorCodecContractError::CatalogMismatch;
        let codec = ConnectorCodecError::from(original).with_path(ConnectorFieldPath::root("scan"));
        assert_eq!(codec.failure_fact(), original.failure_fact());
        assert_eq!(
            codec
                .source()
                .unwrap()
                .downcast_ref::<ConnectorCodecContractError>(),
            Some(&original)
        );
        let unknown = ConnectorCodecError::new(
            ConnectorFieldPath::root("provider"),
            ConnectorCodecErrorKind::Capacity,
            "cancelled deadline overflow",
        );
        assert_eq!(unknown.failure_fact().class(), FailureClass::Resource);
        assert_eq!(
            unknown.failure_fact().evidence(),
            FailureEvidence::Originating
        );
        assert_eq!(unknown.failure_fact().resource(), None);
        let invalid = ConnectorCodecError::new(
            ConnectorFieldPath::root("provider"),
            ConnectorCodecErrorKind::InvalidValue,
            "out of memory",
        );
        assert_eq!(invalid.failure_fact().class(), FailureClass::Invariant);
    }

    struct CompileOwner {
        calls: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        failure_at: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for CompileOwner {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut calls = self.calls.lock().unwrap();
            calls.push((phase, units));
            if let Some((index, error)) = self.failure_at.clone()
                && calls.len() == index
            {
                return Err(error);
            }
            Ok(())
        }
    }
    fn compile_ledger() -> ConnectorDecodeLedger {
        ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(1024, 1024, 1024, 1024, 8).unwrap(),
        )
    }

    #[test]
    fn compile_control_bridge_keeps_each_fixed_diagnostic_and_original_fact() {
        use novarocks_failure_types::FailureProjection;
        for (cause, detail) in [
            (
                CompileControlError::Cancelled,
                "pure compilation was cancelled",
            ),
            (
                CompileControlError::DeadlineExceeded,
                "pure compilation deadline was exceeded",
            ),
            (
                CompileControlError::ResourceExhausted,
                "pure compilation work budget was exhausted",
            ),
        ] {
            let expected = cause.failure_fact();
            let error = ConnectorCodecError::from(cause.clone());
            assert_eq!(error.detail(), detail);
            assert_eq!(error.failure_fact(), expected);
            assert_eq!(error.path().to_string(), "connector_payload");
            assert_eq!(error.compile_control_error(), Some(&cause));
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
        }
    }

    #[test]
    fn compile_decode_entry_refuses_each_control_cause_before_work() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::Source(novarocks_failure_types::SharedFailureCause::new(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::SourceModel,
            )),
        ] {
            let owner = CompileOwner {
                calls: Default::default(),
                failure_at: Some((1, cause.clone())),
            };
            let expected = header(ConnectorCodecCategory::ReadTable);
            let mut ledger = compile_ledger();
            let error =
                match ConnectorDecodeContext::try_new_for_compile(&expected, &mut ledger, &owner) {
                    Ok(_) => panic!("entry control failure must refuse decoding"),
                    Err(error) => error,
                };
            assert_eq!(
                error.kind(),
                &ConnectorCodecErrorKind::CompileControl(cause.clone())
            );
            assert_eq!(error.compile_control_error(), Some(&cause));
            assert_eq!(ledger.raw_bytes(), 0);
            assert_eq!(ledger.items(), 0);
            assert_eq!(
                *owner.calls.lock().unwrap(),
                vec![(CompilePhase::ProviderValidation, 0)]
            );
        }
    }

    #[test]
    fn compile_decode_work_observes_bounded_intervals_and_exact_tail() {
        let owner = CompileOwner {
            calls: Default::default(),
            failure_at: None,
        };
        let expected = header(ConnectorCodecCategory::ReadTable);
        let mut ledger = compile_ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut ledger, &owner).unwrap();
        for _ in 0..519 {
            context.ledger().charge_items(1).unwrap();
            context.observe_compile_step().unwrap();
        }
        context.flush_compile_control().unwrap();
        assert_eq!(context.ledger().items(), 519);
        assert_eq!(
            *owner.calls.lock().unwrap(),
            vec![
                (CompilePhase::ProviderValidation, 0),
                (CompilePhase::ProviderValidation, 256),
                (CompilePhase::ProviderValidation, 256),
                (CompilePhase::ProviderValidation, 7),
            ]
        );
    }

    #[test]
    fn compile_decode_failure_latches_and_ledger_rollback_does_not_reset_control() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let owner = CompileOwner {
                calls: Default::default(),
                failure_at: Some((2, cause.clone())),
            };
            let expected = header(ConnectorCodecCategory::ReadTable);
            let mut ledger = compile_ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut ledger, &owner)
                    .unwrap();
            let structural_checkpoint = context.ledger().checkpoint();
            for _ in 0..255 {
                context.ledger().charge_items(1).unwrap();
                context.observe_compile_step().unwrap();
            }
            let first = context.observe_compile_step().unwrap_err();
            context.ledger().rollback(structural_checkpoint);
            assert_eq!(context.ledger().items(), 0);
            assert_eq!(
                context
                    .observe_compile_step()
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
            assert_eq!(
                context
                    .flush_compile_control()
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
            assert_eq!(first.compile_control_error(), Some(&cause));
            assert_eq!(
                *owner.calls.lock().unwrap(),
                vec![
                    (CompilePhase::ProviderValidation, 0),
                    (CompilePhase::ProviderValidation, 256),
                ]
            );
        }
    }

    #[test]
    fn compile_decode_tail_can_refuse_success_with_original_control_cause() {
        let cause = CompileControlError::DeadlineExceeded;
        let owner = CompileOwner {
            calls: Default::default(),
            failure_at: Some((2, cause.clone())),
        };
        let expected = header(ConnectorCodecCategory::ReadTable);
        let mut ledger = compile_ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut ledger, &owner).unwrap();
        for _ in 0..3 {
            context.observe_compile_step().unwrap();
        }
        let error = context.flush_compile_control().unwrap_err();
        assert_eq!(error.compile_control_error(), Some(&cause));
        assert_eq!(
            *owner.calls.lock().unwrap(),
            vec![
                (CompilePhase::ProviderValidation, 0),
                (CompilePhase::ProviderValidation, 3),
            ]
        );
    }

    #[test]
    fn compile_codec_paths_keep_typed_cause_and_diagnostics_do_not_invent_one() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let error = ConnectorCodecError::from(cause.clone())
                .with_path(ConnectorFieldPath::root("columns").index(17));
            assert_eq!(error.path().to_string(), "columns[17]");
            assert_eq!(error.compile_control_error(), Some(&cause));
            let mut too_deep = ConnectorFieldPath::root("root");
            for _ in 0..MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH {
                too_deep = too_deep.field("child");
            }
            let bounded_error = error.clone().with_path(too_deep);
            assert_eq!(bounded_error.path().to_string(), "connector_payload");
            assert_eq!(bounded_error.compile_control_error(), Some(&cause));
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
        }
        let diagnostic = ConnectorCodecError::new(
            ConnectorFieldPath::root("payload"),
            ConnectorCodecErrorKind::Capacity,
            "pure compilation was cancelled",
        );
        assert_eq!(diagnostic.compile_control_error(), None);
        assert!(diagnostic.source().is_none());
    }

    #[test]
    fn legacy_decode_context_keeps_structural_budget_without_compile_owner() {
        let expected = header(ConnectorCodecCategory::ReadTable);
        let mut ledger = compile_ledger();
        let mut context = ConnectorDecodeContext::new(&expected, &mut ledger);
        assert!(!context.is_compile_observed());
        context.validate_header(&expected).unwrap();
        for _ in 0..519 {
            context.ledger().charge_items(1).unwrap();
            context.observe_compile_step().unwrap();
        }
        context.flush_compile_control().unwrap();
        assert_eq!(context.ledger().items(), 519);
        assert_eq!(context.expected_header(), &expected);
    }
}
