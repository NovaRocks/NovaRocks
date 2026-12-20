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

//! A distributed SELECT must retain its Gather input through local compilation.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_functions::testkit::{bundle_metadata, scalar_subset};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    BindingRequirement, CompiledExchangeRouting, KernelAbiVersion, ProgramNodeKind,
    StaticSinkProgram,
};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_physical_plan::{
    Distribution, EdgeKind, FragmentPackageAdmission, FragmentSink, NodeKind, PipelineDopDomain,
    PlanLimits, PlanVersionId, PropertyProofProjectionLimits, RowMultiplicity,
    extract_fragment_packages,
};
use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl, SqlCompileIntent,
    SqlCompiler, SqlFinalPlanCompileRequest, SqlPlanningEnvironment, SqlSessionContext,
    SqlStatementInput,
};

#[test]
fn distributed_select_compiles_a_single_int32_gather_receiver() {
    // Explicit table-free fixture limits; no scan or runtime creator is mocked.
    let policy =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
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
        });
    let control = SqlCompileControl::unbounded();
    let functions = Arc::new(scalar_subset(
        &bundle_metadata(&[&NumericFunctions]),
        &["rand"],
    ));
    let request = SqlFinalPlanCompileRequest::new(
        PlanVersionId::try_new([73; 16]).unwrap(),
        SqlStatementInput::parsed_query(novarocks_sql_testkit::parse_query("SELECT 1")),
        SqlCompileIntent::Query,
        SqlSessionContext {
            sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            current_catalog: Some("iceberg".into()),
            current_database: "db".into(),
            optimizer_settings: SessionOptimizerSettings::default(),
        },
        SqlPlanningEnvironment::Distributed,
        Arc::new(functions.metadata().clone()),
        Arc::clone(&functions),
        policy,
        SqlCompileControl::unbounded(),
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        DEFAULT_COMPLETION_LIMITS,
    )
    .try_into_completion()
    .unwrap();
    let source = SqlCompiler::start(request, &control)
        .unwrap()
        .into_complete()
        .expect("SELECT 1 needs no connector observation")
        .into_parts()
        .0;
    let plan = source.plan();
    let result = plan.result_port().expect("distributed SELECT has a result");
    let receiver_fragment = result.fragment;
    let receiver = &plan.fragments()[&receiver_fragment];
    assert!(matches!(receiver.sink(), FragmentSink::Result));
    let mut exchanges = receiver
        .nodes()
        .values()
        .filter_map(|node| match &node.kind {
            NodeKind::ExchangeSource { edge, imports } => {
                Some((node.id, &plan.edges()[edge], imports))
            }
            _ => None,
        });
    let (receiver_node, edge, imports) = exchanges.next().expect("a real gather receiver");
    assert!(exchanges.next().is_none());
    assert_eq!(edge.kind, EdgeKind::Stream);
    assert_eq!(edge.destination.fragment, receiver_fragment);
    assert_eq!(edge.destination.node, receiver_node);
    assert_eq!(edge.partitioning.source, Distribution::Singleton);
    assert_eq!(edge.partitioning.destination, Distribution::Singleton);
    assert_eq!(
        edge.partitioning.source_multiplicity,
        RowMultiplicity::SingleCopy
    );
    assert_eq!(
        edge.partitioning.destination_multiplicity,
        RowMultiplicity::SingleCopy
    );
    let sender = &plan.fragments()[&edge.source.fragment];
    assert_eq!(sender.sink(), &FragmentSink::Stream { edge: edge.id });
    assert_eq!(imports, &edge.destination.receive_mapping);
    let [(sent, imported)] = imports.as_ref() else {
        panic!("SELECT 1 has a single column")
    };
    assert_eq!(edge.source.projection.as_ref(), &[*sent]);
    let wire_type = &sender.values()[sent].ty;
    let local_type = &receiver.values()[imported].ty;
    assert_eq!(wire_type.data_type(), &DataType::Int32);
    assert_eq!(local_type.data_type(), &DataType::Int32);

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            novarocks_physical_plan::FrozenFragmentPruning::try_new(id, vec![], &control).unwrap(),
        );
        admissions.insert(
            id,
            FragmentPackageAdmission {
                plan_limits: PlanLimits::FROZEN,
                source_retained_bytes: 64 << 20,
                property_projection_limits: PropertyProofProjectionLimits {
                    max_request_bytes: 16 << 20,
                    max_coexisting_bytes: 256 << 20,
                    max_projection_work: 16 << 20,
                },
            },
        );
    }
    let mut packages = extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &control,
    )
    .unwrap();
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &control).unwrap();
    let validated = validate_fragment_connectors(
        Arc::new(packages.remove(&receiver_fragment).unwrap()),
        &connectors,
        &control,
    )
    .unwrap();
    let program = compile_fragment(
        validated,
        &functions,
        LocalCompileOptions {
            pipeline_dop: NonZeroUsize::MIN,
            root_sink_dop: Some(NonZeroUsize::MIN),
            kernel_abi: KernelAbiVersion::CURRENT,
            constants: policy,
        },
        &control,
    )
    .unwrap();

    let graph = program.graph();
    assert_eq!(graph.profile().pipeline_dop(), NonZeroUsize::MIN);
    assert_eq!(graph.profile().root_sink_dop(), Some(NonZeroUsize::MIN));
    assert!(matches!(graph.sink(), Some(StaticSinkProgram::Result)));
    assert_eq!(program.exchange_inputs().len(), 1);
    let (&node, input) = program.exchange_inputs().first_key_value().unwrap();
    assert_eq!(input.edge, edge.id.get());
    assert_eq!(input.source_fragment, edge.source.fragment.get());
    assert_eq!(input.receiver_node, receiver_node.get());
    assert_eq!(input.routing, CompiledExchangeRouting::Unpartitioned);
    assert!(input.hash_partition_slots.is_empty());
    let source = &graph.nodes()[node.index()];
    assert!(matches!(
        source.kind(),
        ProgramNodeKind::ExchangeSource { .. }
    ));
    let local = source.output_layout();
    assert_eq!(local.slots().len(), 1);
    assert_eq!(input.wire_layout.slots(), local.slots());
    assert_eq!(
        input.wire_layout.value_binding_at(0),
        Some(wire_type.typed_binding())
    );
    assert_eq!(local.value_binding_at(0), Some(local_type.typed_binding()));
    let requirements = graph.requirements().entries();
    assert!(requirements.iter().any(|entry| matches!(
        entry, BindingRequirement::ExchangeInput { node: target, layout, .. }
            if *target == node && layout.schema() == local.schema()
    )));
    assert!(requirements.iter().any(|entry| matches!(
        entry, BindingRequirement::ResultSink { layout }
            if layout.schema() == graph.nodes()[graph.root().index()].output_layout().schema()
    )));
}
