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

use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_local_program::*;

#[test]
fn actual_sink_shape_and_support_limit_keep_distinct_facts() {
    let duplicate = StaticStreamBranch::try_new(
        1,
        DataStreamPartitionType::Unpartitioned,
        vec![],
        vec![SlotId::new(7), SlotId::new(7)],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap_err();
    assert_eq!(duplicate, StaticSinkError::DuplicateOutputColumn);
    assert_eq!(duplicate.failure_fact().class(), FailureClass::Invariant);
    let oversized = StaticStreamBranch::try_new(
        1,
        DataStreamPartitionType::Unpartitioned,
        vec![],
        vec![SlotId::new(7); novarocks_local_program::MAX_STATIC_SINK_COLUMNS + 1],
        novarocks_local_program::StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: novarocks_local_program::ProgramOutputRole::Relational,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            routing: novarocks_local_program::StaticStreamRouting::Ordinary,
        },
    )
    .unwrap_err();
    assert_eq!(oversized, StaticSinkError::TooManyColumns);
    let facts = oversized.failure_fact();
    assert_eq!(facts.class(), FailureClass::Resource);
    assert_eq!(facts.representation(), None);
    let resource = facts.resource().unwrap();
    assert_eq!(
        resource.limit,
        Some(novarocks_local_program::MAX_STATIC_SINK_COLUMNS as u64)
    );
    assert_eq!(resource.requested, None);
    assert_eq!(resource.committed, None);
    assert_eq!(SinkCompileError::Sink(oversized).failure_fact(), facts);
}

#[test]
fn compile_wrappers_forward_original_control_without_a_static_reason() {
    for source in [
        novarocks_scalar_types::CompileControlError::Cancelled,
        novarocks_scalar_types::CompileControlError::DeadlineExceeded,
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
    ] {
        assert_eq!(
            SinkCompileError::Control(source.clone()).failure_fact(),
            source.failure_fact()
        );
        struct Stop(novarocks_scalar_types::CompileControlError);
        impl novarocks_scalar_types::PureCompileControl for Stop {
            fn checkpoint(
                &self,
                _: novarocks_scalar_types::CompilePhase,
                _: u32,
            ) -> Result<(), novarocks_scalar_types::CompileControlError> {
                Err(self.0.clone())
            }
        }
        let error = novarocks_local_program::StaticSinkProgram::Result
            .validate_for_compile(&[], &Stop(source.clone()))
            .unwrap_err();
        assert_eq!(error, SinkCompileError::Control(source.clone()));
        assert_eq!(error.failure_fact(), source.failure_fact());
    }
}

use novarocks_scalar_types::{
    CompileControlError, ExecutionValueTypeError, owned_resources::layout::LayoutResourceError,
};
use std::error::Error;
#[test]
fn actual_layout_conversion_keeps_type_depth_and_geometry_instead_of_mismatch() {
    let depth = LayoutCompileError::from(ExecutionValueTypeError::Depth);
    assert_eq!(
        depth.failure_fact(),
        ExecutionValueTypeError::Depth.failure_fact()
    );
    assert!(
        depth
            .source()
            .unwrap()
            .source()
            .unwrap()
            .is::<ExecutionValueTypeError>()
    );
    for original in [
        LayoutResourceError::SourceModel,
        LayoutResourceError::Arithmetic,
        LayoutResourceError::ArcBacking,
    ] {
        let converted = LayoutCompileError::from(original);
        assert_eq!(converted.failure_fact(), original.failure_fact());
        assert!(
            converted
                .source()
                .unwrap()
                .source()
                .unwrap()
                .is::<LayoutResourceError>()
        );
    }
}
#[test]
fn program_compilation_preserves_control_and_configured_support_bound() {
    let stopped = LayoutCompileError::Control(CompileControlError::Cancelled);
    assert_eq!(
        stopped.failure_fact(),
        CompileControlError::Cancelled.failure_fact()
    );
    let wide = ProgramCompileError::Program(LocalProgramError::TooManyNodes);
    assert_eq!(wide.failure_fact().class(), FailureClass::Resource);
    assert_eq!(
        wide.failure_fact().resource().unwrap().limit,
        Some(novarocks_local_program::MAX_PROGRAM_NODES as u64)
    );
    assert!(wide.source().unwrap().is::<LocalProgramError>());
}

#[test]
fn ordinal_format_boundary_retains_the_real_standard_source_without_memory_facts() {
    assert_eq!(checked_program_ordinal(0).unwrap(), 0);
    assert_eq!(
        checked_program_ordinal(u32::MAX as usize).unwrap(),
        u32::MAX
    );
    if usize::BITS > 32 {
        let value = u32::MAX as usize + 1;
        let error = checked_program_ordinal(value).unwrap_err();
        let fact = error.failure_fact();
        assert_eq!(fact.class(), FailureClass::Representation);
        let representation = fact.representation().unwrap();
        assert_eq!(representation.required, Some(value as u64));
        assert_eq!(representation.extent_limit, Some(u32::MAX as u64));
        assert_eq!(representation.representable_prefix, None);
        assert!(fact.resource().is_none());
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .is::<std::num::TryFromIntError>()
        );
    }
}

use novarocks_failure_types::domain;
use std::collections::TryReserveError;
use std::convert::Infallible;
#[test]
fn program_publication_keeps_real_reserve_and_geometry_sources() {
    let source = Vec::<u64>::new().try_reserve_exact(usize::MAX).unwrap_err();
    let error: ProgramCreationFailure<Infallible, Infallible> =
        ProgramCreationFailure::Capacity(source);
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().domain(), domain::LOCAL_PROGRAM.get());
    assert_eq!(fact.reason().code(), 430);
    assert_eq!(fact.resource(), None);
    assert!(error.source().unwrap().is::<TryReserveError>());
    let source = LayoutResourceError::SourceModel;
    let error: ProgramCreationFailure<Infallible, Infallible> =
        ProgramCreationFailure::Resource(source);
    assert_eq!(error.failure_fact(), source.failure_fact());
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<LayoutResourceError>(),
        Some(&source)
    );
}

use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, MetadataOwnerError, MetadataOwnerLimits,
};
#[test]
fn actual_capacity_and_duplicate_key_refusals_project_distinct_original_facts() {
    let limits = MetadataOwnerLimits {
        entries: 0,
        construction_bytes: usize::MAX,
    };
    let capacity =
        ArrowMetadataOwner::try_new(vec![("key".into(), "value".into())], limits).unwrap_err();
    assert_eq!(capacity, MetadataOwnerError::CapacityExceeded);
    assert_eq!(capacity.failure_fact().class(), FailureClass::Resource);
    assert_eq!(capacity.failure_fact().reason().domain(), 8);
    assert_eq!(capacity.failure_fact().reason().code(), 1);
    let duplicate = ArrowMetadataOwner::try_new(
        vec![("key".into(), "one".into()), ("key".into(), "two".into())],
        MetadataOwnerLimits {
            entries: 2,
            construction_bytes: usize::MAX,
        },
    )
    .unwrap_err();
    assert_eq!(duplicate, MetadataOwnerError::DuplicateKey);
    assert_eq!(duplicate.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(duplicate.failure_fact().reason().code(), 3);
    assert_eq!(capacity.failure_fact().resource(), None);
}
