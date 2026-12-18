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

//! Shared program construction and execution for the compiled Exchange and
//! write router tests. Each caller supplies its own graph and output checks.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{KernelAbiVersion, LocalProgram};
use novarocks_physical_plan::{
    FragmentPackage, FragmentPackageAdmission, NodeId, PipelineDopDomain, PlanLimits,
    PropertyProofProjectionLimits,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
};

use crate::exec::chunk::Chunk;
use crate::exec::fragment::program::FragmentNodeId;
use crate::exec::pipeline::binding::ExchangeBindings;
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::task::instance::{ExchangeInputAssignment, ExchangeInputAssignments};
use crate::runtime::task::io::NoopTaskEventSink;
use crate::runtime::task::io::exchange::test_support::Fixture;

pub(in super::super) struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub(in super::super) fn int64() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}

pub(in super::super) fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}

// Explicit small-fixture admission; these are test inputs, not defaults.
pub(in super::super) fn admission() -> FragmentPackageAdmission {
    FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

pub(in super::super) fn options(root_sink_dop: Option<NonZeroUsize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop,
        kernel_abi: KernelAbiVersion::CURRENT,
        // Explicit fixture admission; these values are not production defaults.
        constants: novarocks_functions::ConstantValidation::bounded(
            novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
    }
}

pub(in super::super) fn compile(
    package: FragmentPackage,
    root_sink_dop: Option<NonZeroUsize>,
) -> Arc<LocalProgram> {
    // Literal-only fragments bind no function; the catalog is the real
    // sealed RAND subset because an empty catalog is refused.
    let functions = crate::test_catalogue::random();
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(package), &connectors, &FixtureControl).unwrap();
    Arc::new(
        compile_fragment(
            validated,
            &functions,
            options(root_sink_dop),
            &FixtureControl,
        )
        .unwrap_or_else(|error| panic!("fixture fragment compiles: {error}")),
    )
}

pub(in super::super) fn task_key(id: UniqueId) -> Option<(i64, i64)> {
    Some((id.high(), id.low()))
}

pub(in super::super) fn assignments(receiver: NodeId) -> ExchangeInputAssignments {
    ExchangeInputAssignments::new(BTreeMap::from([(
        FragmentNodeId::new(i32::try_from(receiver.get()).unwrap()),
        ExchangeInputAssignment::new(NonZeroUsize::new(1).unwrap()),
    )]))
}

pub(in super::super) fn run(
    fixture: &Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) {
    prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        bindings,
        task_key(instance),
        1,
        fixture.state(instance),
        Arc::new(NoopTaskEventSink),
    )
    .expect("compiled program prepares drivers")
    .start()
    .join()
    .expect("compiled program runs");
}

pub(in super::super) fn int64_column(chunk: &Chunk, column: usize) -> Vec<i64> {
    chunk
        .record_batch()
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 column")
        .values()
        .to_vec()
}
