// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Two-fragment exchange plans built through the real physical builders and
//! package extraction: a Values producer streaming over one edge and an
//! ExchangeSource consumer. Both sides compile independently.

use crate::test_units::PureUnitFixture;
use novarocks_expression::StaticExprKind;
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};

use crate::{
    FragmentCompileError, LocalCompileOptions, compile_fragment, validate_fragment_providers,
};
use arrow_schema::DataType;
use novarocks_connector_contract::PureProviderProgramCatalog;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionId, FunctionKind, FunctionOverloadId,
    InstalledPureKernel, PureEngineFunctionCatalog, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi,
};
use novarocks_local_program::{
    BindingRequirement, DataStreamPartitionType, KernelAbiVersion, LimitScope, LocalProgram,
    ProgramChannelLayoutRole, ProgramNodeId, ProgramNodeKind, StaticSinkProgram,
};
use novarocks_physical_plan::{
    Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
    FragmentBuilder, FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentSink,
    FrozenFragmentPruning, HashDefinition, HashPartitionScheme, LimitPhase, LimitSequenceId,
    NodeId, NullOrdering, OutputPort, PartitionCountDomain, PartitionCountParameter,
    PipelineDopDomain, PlanBuilder, PlanLimits, PlanVersionId, PropertyProofProjectionLimits,
    ResultField, ResultPort, RowMultiplicity, SortDirection, SortExpr, SortMode, ValueOrigin,
    ValueType, extract_fragment_packages,
};
use novarocks_type_contract::{
    CompileControlError, CompilePhase, EvaluationDemand, PartitionCountParameterId,
    PartitionSpaceId, PureCompileControl,
};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

const PRODUCER: FragmentId = FragmentId::new(1);
const CONSUMER: FragmentId = FragmentId::new(2);
const EDGE: EdgeId = EdgeId::new(5);
const VALUES: NodeId = NodeId::new(10);
const RECEIVER: NodeId = NodeId::new(20);

struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    /// Stream edge, Singleton to Singleton, consumer publishes the result.
    Gather,
    /// A checked Partial LIMIT sends a prefix of its sorted input to Final.
    Limit,
    /// Reversed Boolean/Int64 source with only the Boolean import widened.
    WidenedGather,
    Hierarchical,
    Conditional,
    RepeatedConditional,
    RoundRobin,
    /// Stream edge hashed on both produced columns; consumer is a Noop sink.
    Hash,
    HashV2,
    /// Hash keys `[a, b]` with the received value `b` published twice.
    RepeatedHash,
    /// Stream edge without a partitioning contract; consumer is a Noop sink.
    Unconstrained,
    /// CTE multicast producer; consumer is a Noop sink.
    Multicast,
}

fn hash(keys: [novarocks_physical_plan::ValueId; 2]) -> Distribution {
    Distribution::Hash {
        keys: Box::from(keys),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([41; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([42; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 64,
                    requires_power_of_two: true,
                },
            },
            definition: HashDefinition::exchange(),
        },
    }
}

fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}

/// Producer `Values(a = 11, b = 22)` streams the reversed projection `[b, a]`;
/// Boolean variants use NULL/true for `b`. The consumer receives `[ib, ia]`
/// positionally at `RECEIVER`.
fn packages(shape: Shape) -> BTreeMap<FragmentId, FragmentPackage> {
    let ty = ValueType::new(DataType::Int64, false);
    let widened = shape == Shape::WidenedGather;
    let conditional = matches!(shape, Shape::Conditional | Shape::RepeatedConditional);
    let repeated = matches!(shape, Shape::RepeatedHash | Shape::RepeatedConditional);
    let b_type = if conditional || widened {
        ValueType::new(DataType::Boolean, conditional)
    } else {
        ty.clone()
    };
    let received_b_type = if widened {
        b_type.with_nullable(true).unwrap()
    } else {
        b_type.clone()
    };
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut producer = FragmentBuilder::new(PRODUCER);
    let mut outputs = Vec::new();
    let mut cells = Vec::new();
    for (ordinal, literal) in [11, 22].into_iter().enumerate() {
        let field_type = if ordinal == 1 { &b_type } else { &ty };
        let literal = if conditional && ordinal == 1 {
            crate::test_constants::null(&mut constants, field_type, options(None).constants)
        } else if widened && ordinal == 1 {
            crate::test_constants::boolean(
                &mut constants,
                field_type,
                true,
                options(None).constants,
            )
        } else {
            crate::test_constants::i64(&mut constants, field_type, literal, options(None).constants)
        };
        outputs.push(
            producer
                .add_value(
                    field_type.clone(),
                    ValueOrigin::NodeOutput {
                        node: VALUES,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
        cells.push(constant_root(
            &mut producer,
            VALUES,
            field_type.clone(),
            literal,
        ));
    }
    let (a, b) = (outputs[0], outputs[1]);
    producer
        .add_values(
            VALUES,
            Box::from([cells.into_boxed_slice()]),
            outputs.into_boxed_slice(),
        )
        .unwrap();
    let sequence = LimitSequenceId::new(9);
    let root = if shape == Shape::Limit {
        let sort = NodeId::new(11);
        let sort_key = producer
            .fixture_value_root(sort, ty.clone(), ExprKind::input(a))
            .unwrap();
        producer
            .add_sort(
                sort,
                VALUES,
                Box::from([SortExpr {
                    expr: sort_key,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                }]),
                SortMode::Global,
            )
            .unwrap();
        let limit = NodeId::new(12);
        producer
            .add_limit(limit, sort, Some(15), 0, LimitPhase::Partial { sequence })
            .unwrap();
        limit
    } else if repeated {
        let project = NodeId::new(11);
        let read_a = producer
            .fixture_value_root(project, ty.clone(), ExprKind::input(a))
            .unwrap();
        let read_b = producer
            .fixture_value_root(project, b_type.clone(), ExprKind::input(b))
            .unwrap();
        let repeated_b = producer.fixture_repeated_root(project, read_b).unwrap();
        producer
            .add_project(
                project,
                VALUES,
                Box::from([(read_b, b), (read_a, a), (repeated_b, b)]),
                Box::from([b, a, b]),
            )
            .unwrap();
        project
    } else {
        VALUES
    };
    let multicast = shape == Shape::Multicast;
    let sink = if multicast {
        FragmentSink::Multicast {
            edges: Box::from([EDGE]),
        }
    } else {
        FragmentSink::Stream { edge: EDGE }
    };
    finish_units(&mut producer);
    let producer = producer
        .finish_definition(
            root,
            sink,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut consumer = FragmentBuilder::new(CONSUMER);
    let import = |builder: &mut FragmentBuilder, source_value| {
        let origin = if multicast {
            ValueOrigin::CteImport {
                edge: EDGE,
                producer_fragment: PRODUCER,
                producer_value: source_value,
            }
        } else {
            ValueOrigin::ExchangeImport {
                edge: EDGE,
                source_value,
            }
        };
        let field_type = if source_value == b {
            &received_b_type
        } else {
            &ty
        };
        builder.add_value(field_type.clone(), origin).unwrap()
    };
    let ib = import(&mut consumer, b);
    let ia = import(&mut consumer, a);
    let mapping: Box<[_]> = if repeated {
        Box::from([(b, ib), (a, ia), (b, ib)])
    } else {
        Box::from([(b, ib), (a, ia)])
    };
    let received: Box<[_]> = if repeated {
        Box::from([ib, ia, ib])
    } else {
        Box::from([ib, ia])
    };
    let projected: Box<[_]> = if repeated {
        Box::from([b, a, b])
    } else {
        Box::from([b, a])
    };
    let (source, destination) = match shape {
        Shape::Gather | Shape::WidenedGather | Shape::Limit => {
            (Distribution::Singleton, Distribution::Singleton)
        }
        Shape::Hash => (hash([b, a]), hash([ib, ia])),
        Shape::HashV2 => {
            let mut source = hash([b, a]);
            let mut destination = hash([ib, ia]);
            for distribution in [&mut source, &mut destination] {
                let Distribution::Hash { scheme, .. } = distribution else {
                    unreachable!("hash fixture")
                };
                scheme.definition.algorithm =
                    novarocks_type_contract::PartitionHashAlgorithm::ExchangeV2;
            }
            (source, destination)
        }
        Shape::RepeatedHash => (hash([a, b]), hash([ia, ib])),
        Shape::Hierarchical => {
            let hierarchical = |keys| {
                let Distribution::Hash { keys, mut scheme } = hash(keys) else {
                    unreachable!()
                };
                scheme.definition.algorithm =
                    novarocks_type_contract::PartitionHashAlgorithm::HierarchicalV1;
                Distribution::Hash { keys, scheme }
            };
            (hierarchical([b, a]), hierarchical([ib, ia]))
        }
        Shape::Conditional | Shape::RepeatedConditional => {
            let conditional = |keys, applies| {
                let Distribution::Hash { keys, mut scheme } = hash(keys) else {
                    unreachable!()
                };
                scheme.definition.algorithm =
                    novarocks_type_contract::PartitionHashAlgorithm::HierarchicalV1;
                Distribution::ConditionalKey {
                    keys: if repeated { keys } else { Box::from([keys[1]]) },
                    applies,
                    scheme,
                }
            };
            (conditional([b, a], b), conditional([ib, ia], ib))
        }
        Shape::RoundRobin => (Distribution::RoundRobin, Distribution::RoundRobin),
        Shape::Unconstrained | Shape::Multicast => {
            (Distribution::Unconstrained, Distribution::Unconstrained)
        }
    };
    consumer
        .add_exchange_source(
            RECEIVER,
            EDGE,
            mapping.clone(),
            received.clone(),
            destination.clone(),
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let consumer_root = if shape == Shape::Limit {
        let limit = NodeId::new(21);
        consumer
            .add_limit(limit, RECEIVER, Some(10), 5, LimitPhase::Final { sequence })
            .unwrap();
        limit
    } else {
        RECEIVER
    };
    let gather = matches!(
        shape,
        Shape::Gather
            | Shape::Limit
            | Shape::WidenedGather
            | Shape::RepeatedHash
            | Shape::HashV2
            | Shape::Hierarchical
            | Shape::Conditional
            | Shape::RepeatedConditional
            | Shape::RoundRobin
    );
    let consumer_sink = if gather {
        FragmentSink::Result
    } else {
        FragmentSink::Noop
    };
    let consumer = consumer
        .finish_definition(
            consumer_root,
            consumer_sink,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: EDGE,
        kind: if multicast {
            EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Coupled)
        } else {
            EdgeKind::Stream
        },
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: PRODUCER,
            projection: projected,
        },
        destination: EdgeDestination {
            fragment: CONSUMER,
            node: RECEIVER,
            receive_mapping: mapping,
        },
        partitioning: EdgePartitioning {
            source,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    if gather {
        let mut fields = vec![
            ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: "b".into(),
                alias: Some("bee".into()),
                value: ib,
                ty: received_b_type.clone(),
            },
            ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: "a".into(),
                alias: None,
                value: ia,
                ty: ty.clone(),
            },
        ];
        if repeated {
            fields.push(ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: "b".into(),
                alias: Some("bee_again".into()),
                value: ib,
                ty: received_b_type.clone(),
            });
        }
        plan.set_result_port(ResultPort {
            scalar_schema: None,
            fragment: CONSUMER,
            output: OutputPort {
                node: consumer_root,
                columns: received,
            },
            fields: fields.into_boxed_slice(),
        })
        .unwrap();
    }
    let plan = plan.finish_observed(&FixtureControl).unwrap();

    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, package_admission());
    }
    extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

fn constant_root(
    builder: &mut FragmentBuilder,
    node: NodeId,
    ty: ValueType,
    kind: ExprKind,
) -> RootOrdinal {
    let definition = builder.fixture_definition(node, ty, kind).unwrap();
    builder
        .fixture_occurrence(
            node,
            definition,
            EvaluationDemand::Value,
            RootScope::AllPorts,
        )
        .unwrap()
}
fn finish_units(builder: &mut FragmentBuilder) {
    let nodes = builder
        .construction_nodes()
        .filter_map(|(&node, _)| builder.construction_unit(node).is_some().then_some(node))
        .collect::<Vec<_>>();
    for node in nodes {
        builder.finish_fixture_unit(node, &FixtureControl).unwrap();
    }
}

// Conservative retained-source invoice and independent projection ceilings for
// these small fixtures only; this is not a production default or a MEM grant.
fn package_admission() -> FragmentPackageAdmission {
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

// A real RAND-only sealed subset; the fixtures call no function.
fn functions() -> PureEngineFunctionCatalog {
    let actual =
        novarocks_functions::builtin::catalogue::build_builtin_engine_function_catalog().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            actual
                .definition("rand", FunctionKind::Scalar)
                .unwrap()
                .clone(),
        )
        .unwrap();
    builder
        .seal_pure(
            [
                "builtin.scalar/rand/()->f64;strict;legacy",
                "builtin.scalar/rand/(i8)->i8;strict;coerce",
                "builtin.scalar/rand/(i16)->i16;strict;coerce",
                "builtin.scalar/rand/(i32)->i32;strict;coerce",
                "builtin.scalar/rand/(i64)->i64;strict;coerce",
            ]
            .into_iter()
            .map(|overload| InstalledPureKernel {
                function: FunctionId::try_new("builtin.scalar/rand/v1").unwrap(),
                kind: FunctionKind::Scalar,
                implementation: PureImplementationDeclaration {
                    overload: FunctionOverloadId::try_new(overload).unwrap(),
                    implementation: PureImplementationId::try_new(
                        "builtin.scalar/rand/selected-v1",
                    )
                    .unwrap(),
                    abi: PureKernelAbi::ScalarV1,
                },
                aggregate_state_format: None,
            }),
        )
        .unwrap()
}

fn options(root_sink_dop: Option<usize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: root_sink_dop.map(|dop| NonZeroUsize::new(dop).unwrap()),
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

fn compile(
    package: FragmentPackage,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    let providers =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_providers(Arc::new(package), &providers, &FixtureControl).unwrap();
    compile_fragment(
        validated,
        &functions(),
        options(root_sink_dop),
        &FixtureControl,
    )
}

fn refused(result: Result<LocalProgram, FragmentCompileError>, expected: &str) {
    match result {
        Err(FragmentCompileError::Unsupported { feature, .. }) => assert_eq!(feature, expected),
        other => panic!("expected refusal {expected:?}, got {other:?}"),
    }
}

#[test]
fn exchange_wire_layout_keeps_source_bindings_when_local_roots_widen() {
    let mut packages = packages(Shape::WidenedGather);
    let producer = compile(packages.remove(&PRODUCER).unwrap(), None).unwrap();
    let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
    let source = producer.graph().nodes()[0].output_layout();
    let receiver = &consumer.graph().nodes()[0];
    let local = receiver.output_layout();
    let input = &consumer.exchange_inputs()[&receiver.local_id().unwrap()];
    let wire = &input.wire_layout;
    let Some(StaticSinkProgram::DataStream { branch, .. }) = producer.graph().sink() else {
        panic!("stream sink");
    };

    // Independent fragments reuse numeric slots in opposite semantic order:
    // source slot 0 is Int64, but receiver slot 0 receives the Boolean.
    assert_eq!(source.slots().len(), 2);
    assert_eq!(local.slots().len(), 2);
    assert_ne!(source.slots()[0], source.slots()[1]);
    assert_eq!(local.slots(), source.slots());
    assert_eq!(
        branch.output_columns(),
        &[local.slots()[1], local.slots()[0]]
    );
    assert_eq!(wire.slots(), local.slots());
    let source_types = [
        ValueType::new(DataType::Boolean, false),
        ValueType::new(DataType::Int64, false),
    ];
    let local_types = [
        ValueType::new(DataType::Boolean, true),
        ValueType::new(DataType::Int64, false),
    ];
    for ordinal in 0..2 {
        for (layout, expected) in [
            (wire, &source_types[ordinal]),
            (local, &local_types[ordinal]),
        ] {
            assert!(
                layout
                    .value_binding_at(ordinal)
                    .unwrap()
                    .borrowed()
                    .exactly_equals_observed(expected.typed_binding().borrowed(), || {
                        Ok::<(), std::convert::Infallible>(())
                    })
                    .unwrap()
            );
            assert_eq!(
                layout.schema().field(ordinal).data_type(),
                expected.data_type()
            );
            assert_eq!(
                layout.schema().field(ordinal).is_nullable(),
                expected.nullable()
            );
        }
    }
    assert_eq!(local.schema().field(0).name(), "bee");
    assert_eq!(local.schema().field(1).name(), "a");
}

#[test]
fn gather_producer_streams_and_consumer_receives_one_addressed_edge() {
    let mut packages = packages(Shape::Gather);
    let producer = packages.remove(&PRODUCER).unwrap();
    // A stream producer has no result port and borrows no result labels.
    assert!(producer.result().is_none());
    let producer = compile(producer, None).unwrap();
    let root_slots = producer.graph().nodes()[0].output_layout().slots().to_vec();
    let Some(StaticSinkProgram::DataStream { branch }) = producer.graph().sink() else {
        panic!("stream sink");
    };
    assert_eq!(branch.dest_node_id(), RECEIVER.get() as i32);
    assert_eq!(
        branch.partition_type(),
        DataStreamPartitionType::Unpartitioned
    );
    assert!(branch.partition_exprs().is_empty());
    // The reversed cut projection `[b, a]` names root slots in that order.
    assert_eq!(branch.output_columns(), &[root_slots[1], root_slots[0]]);
    assert_eq!(
        branch.contract().routing,
        novarocks_local_program::StaticStreamRouting::Ordinary
    );
    let requirements = producer.graph().requirements().entries();
    assert_eq!(requirements.len(), 1);
    assert!(matches!(
        &requirements[0],
        BindingRequirement::ExchangeOutput { branch: 0, layout , ..}
            if layout.slots() == [root_slots[1], root_slots[0]]
    ));
    // Gather owns no expression root in the sink; physical source units remain independent.
    assert_eq!(producer.units().len(), 1);
    assert!(producer.exchange_inputs().is_empty());

    let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
    let receiver = &consumer.graph().nodes()[0];
    let ProgramNodeKind::ExchangeSource {
        runtime_filters,
        hash_partition_exprs,
    } = receiver.kind()
    else {
        panic!("ExchangeSource");
    };
    assert!(runtime_filters.is_empty() && hash_partition_exprs.is_empty());
    let layout = receiver.output_layout();
    let names = layout
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["bee", "a"]);
    assert_eq!(consumer.exchange_inputs().len(), 1);
    let input = &consumer.exchange_inputs()[&ProgramNodeId::new(0)];
    assert_eq!(
        input.role,
        novarocks_local_program::ProgramOutputRole::Relational
    );
    assert_eq!(
        input.delivery,
        novarocks_local_program::ExchangeDeliveryRequirement::DemandDriven
    );
    assert_eq!(
        input.order,
        novarocks_local_program::ExchangeInputOrder::Unordered
    );
    assert_eq!(
        input.routing,
        novarocks_local_program::CompiledExchangeRouting::Unpartitioned
    );
    assert_eq!(input.receiver_node, RECEIVER.get());
    assert_eq!(input.edge, EDGE.get());
    assert_eq!(input.source_fragment, PRODUCER.get());
    assert!(input.hash_partition_slots.is_empty());
    assert_eq!(input.wire_layout.slots(), layout.slots());
    let requirements = consumer.graph().requirements().entries();
    assert_eq!(requirements.len(), 2);
    assert!(requirements.iter().any(|requirement| matches!(
        requirement,
        BindingRequirement::ExchangeInput { node, layout: required, order, .. }
            if *node == ProgramNodeId::new(0) && required.slots() == layout.slots() && *order == input.order
    )));
    assert!(
        requirements
            .iter()
            .any(|requirement| matches!(requirement, BindingRequirement::ResultSink { .. }))
    );
    assert!(matches!(
        consumer.graph().sink(),
        Some(StaticSinkProgram::Result)
    ));
}

#[test]
fn paired_limit_packages_preserve_counts_scope_and_placement_without_partial_ordering() {
    let mut packages = packages(Shape::Limit);
    let producer = packages.remove(&PRODUCER).unwrap();
    let fragment = producer.fragment();
    let physical_root = &fragment.nodes()[&fragment.root()];
    let physical_input = &fragment.nodes()[&physical_root.inputs[0]];
    assert!(!physical_input.output_properties.ordering.is_empty());
    assert!(physical_root.output_properties.ordering.is_empty());
    assert_eq!(
        physical_root.output_properties.distribution,
        physical_input.output_properties.distribution
    );
    assert_eq!(
        physical_root.output_properties.row_multiplicity,
        RowMultiplicity::SingleCopy
    );

    let producer = compile(producer, None).unwrap();
    let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
    let root = |program: &LocalProgram| program.graph().root().index();
    let producer_node = &producer.graph().nodes()[root(&producer)];
    let consumer_node = &consumer.graph().nodes()[root(&consumer)];
    assert!(matches!(
        producer_node.kind(),
        ProgramNodeKind::Limit {
            scope: LimitScope::PerInstance,
            limit: Some(15),
            offset: 0,
            ..
        }
    ));
    let ProgramNodeKind::Limit {
        scope: LimitScope::WholeInput,
        limit: Some(10),
        offset: 5,
        input,
    } = consumer_node.kind()
    else {
        panic!(
            "expected the whole-input limit, got {:?}",
            consumer_node.kind()
        );
    };
    assert!(matches!(
        consumer.graph().nodes()[input.index()].kind(),
        ProgramNodeKind::ExchangeSource { .. }
    ));
    assert_eq!(consumer.exchange_inputs()[input].edge, EDGE.get());
}

#[test]
fn ordinary_exchange_freezes_the_same_algorithm_at_both_endpoints() {
    use novarocks_local_program::{CompiledExchangeRouting, StaticStreamRouting};
    use novarocks_type_contract::PartitionHashAlgorithm;

    for (shape, algorithm) in [
        (Shape::RepeatedHash, PartitionHashAlgorithm::ExchangeV1),
        (Shape::HashV2, PartitionHashAlgorithm::ExchangeV2),
    ] {
        let mut packages = packages(shape);
        let producer = compile(packages.remove(&PRODUCER).unwrap(), None).unwrap();
        let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
        let Some(StaticSinkProgram::DataStream { branch }) = producer.graph().sink() else {
            panic!("ordinary exchange producer");
        };
        assert_eq!(
            branch.contract().routing,
            StaticStreamRouting::OrdinaryHash { algorithm }
        );
        let receiver = &consumer.exchange_inputs()[&ProgramNodeId::new(0)];
        assert_eq!(
            receiver.routing,
            CompiledExchangeRouting::Hash { algorithm }
        );
    }
}

#[test]
fn hash_producer_authors_one_sink_partition_root_per_key() {
    let producer = compile(packages(Shape::Hash).remove(&PRODUCER).unwrap(), None).unwrap();
    let root_slots = producer.graph().nodes()[0].output_layout().slots().to_vec();
    let Some(StaticSinkProgram::DataStream { branch }) = producer.graph().sink() else {
        panic!("stream sink");
    };
    assert_eq!(
        branch.partition_type(),
        DataStreamPartitionType::HashPartitioned
    );
    let keys = branch.partition_exprs();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0].unit, keys[1].unit);
    assert_eq!([keys[0].root.get(), keys[1].root.get()], [0, 1]);
    let unit = producer.unit(keys[0].unit).unwrap();
    assert_eq!(unit.definitions().nodes().len(), 2);
    assert_eq!(unit.roots().len(), 2);
    assert_eq!(unit.control_flow().uses().len(), 2);
    // Keys [b, a] read the complete root schema at actual ordinals 1 and 0.
    for (key, ordinal) in [(0, 1u32), (1, 0u32)] {
        let root = unit.root(keys[key].root).unwrap();
        assert!(matches!(
            unit.definitions().node(root.definition).unwrap().kind(),
            StaticExprKind::Input
        ));
        assert_eq!(unit.input(root.use_id).unwrap().ordinal, ordinal);
        let scope = unit.scope(root.scope).unwrap();
        assert_eq!(scope.schema().fields().len(), root_slots.len());
        assert_eq!(
            producer
                .channels()
                .channel_layout(
                    producer.graph(),
                    ProgramNodeId::new(0),
                    ProgramChannelLayoutRole::NodeOutput
                )
                .unwrap()
                .slots()[ordinal as usize],
            root_slots[ordinal as usize]
        );
    }
    assert!(!Arc::ptr_eq(unit, &producer.units()[0]));
}

#[test]
fn repeated_hash_imports_keep_each_channel_and_the_ordered_key_representative() {
    let mut packages = packages(Shape::RepeatedHash);
    let producer = compile(packages.remove(&PRODUCER).unwrap(), None).unwrap();
    let source_slots = producer.graph().nodes()[producer.graph().root().index()]
        .output_layout()
        .slots();
    let Some(StaticSinkProgram::DataStream { branch, .. }) = producer.graph().sink() else {
        panic!("stream sink");
    };
    assert_eq!(source_slots.len(), 3);
    assert_ne!(source_slots[0], source_slots[2]);
    assert_eq!(branch.output_columns(), source_slots);

    let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
    let (id, input) = consumer.exchange_inputs().iter().next().unwrap();
    let layout = consumer.graph().nodes()[id.index()].output_layout();
    let slots = layout.slots();
    assert_eq!(slots.len(), 3);
    assert_ne!(slots[0], slots[2], "wire occurrences keep fresh channels");
    assert_eq!(input.hash_partition_slots.as_ref(), &[slots[1], slots[0]]);
    assert_eq!(layout.schema().field(2).name(), "bee_again");
}

#[test]
fn unsupported_sinks_and_partitionings_are_refused() {
    assert!(matches!(
        compile(packages(Shape::Multicast).remove(&PRODUCER).unwrap(), None),
        Err(FragmentCompileError::Invalid(_))
    ));
    let mut unconstrained = packages(Shape::Unconstrained);
    refused(
        compile(unconstrained.remove(&PRODUCER).unwrap(), None),
        "unconstrained stream partitioning",
    );
    refused(
        compile(unconstrained.remove(&CONSUMER).unwrap(), None),
        "noop sink",
    );
    // A hash receiver is not a singleton source tree yet.
    let hash_consumer = packages(Shape::Hash).remove(&CONSUMER).unwrap();
    assert!(matches!(
        compile(hash_consumer, None),
        Err(FragmentCompileError::Unsupported { .. })
    ));
}

#[test]
fn result_sink_without_result_port_never_reaches_lowering() {
    // The checked package owns sink/result-port correspondence; the compiler's
    // own `missing result port` refusal is defense behind that boundary.
    let mut input = packages(Shape::Gather)
        .remove(&CONSUMER)
        .unwrap()
        .into_input();
    assert!(input.result.take().is_some());
    assert!(FragmentPackage::try_new(input, package_admission(), &FixtureControl).is_err());
}

#[test]
fn hierarchical_conditional_and_round_robin_keep_their_exact_sender_and_receiver_facts() {
    use novarocks_local_program::{CompiledExchangeRouting, StaticStreamRouting};
    use novarocks_type_contract::{EvaluationDemand, PartitionHashAlgorithm};
    for shape in [Shape::Hierarchical, Shape::Conditional, Shape::RoundRobin] {
        let mut packages = packages(shape);
        let producer = compile(packages.remove(&PRODUCER).unwrap(), None)
            .expect("the exact sender contract compiles");
        let Some(StaticSinkProgram::DataStream { branch }) = producer.graph().sink() else {
            panic!("stream")
        };
        let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1))
            .expect("the exact receiver contract compiles");
        let facts = &consumer.exchange_inputs()[&ProgramNodeId::new(0)];
        let slots = consumer.graph().nodes()[0].output_layout().slots();
        match shape {
            Shape::Hierarchical => {
                assert_eq!(
                    branch.contract().routing,
                    StaticStreamRouting::HierarchicalHashV1
                );
                assert_eq!(
                    facts.routing,
                    CompiledExchangeRouting::Hash {
                        algorithm: PartitionHashAlgorithm::HierarchicalV1
                    }
                );
                assert_eq!(facts.hash_partition_slots.as_ref(), slots);
            }
            Shape::Conditional => {
                let StaticStreamRouting::ConditionalKeyV1 { applies } = branch.contract().routing
                else {
                    panic!("conditional routing must not become ordinary Hash")
                };
                let unit = producer.unit(applies.unit).unwrap();
                let root = unit.root(applies.root).unwrap();
                assert_eq!(
                    unit.definitions()
                        .node(root.definition)
                        .unwrap()
                        .data_type(),
                    &DataType::Boolean
                );
                assert_eq!(
                    facts.routing,
                    CompiledExchangeRouting::ConditionalKey {
                        applies: slots[0],
                        algorithm: PartitionHashAlgorithm::HierarchicalV1
                    }
                );
                assert_eq!(facts.hash_partition_slots.as_ref(), &slots[1..]);
                assert_eq!(root.demand, EvaluationDemand::TruthOnly);
                assert_eq!(
                    unit.control_flow().uses()[&root.use_id].context.demand,
                    EvaluationDemand::TruthOnly
                );
                assert_eq!(unit.control_flow().uses().len(), 2);
            }
            Shape::RoundRobin => {
                assert_eq!(branch.partition_type(), DataStreamPartitionType::Random);
                assert_eq!(branch.contract().routing, StaticStreamRouting::Ordinary);
                assert_eq!(facts.routing, CompiledExchangeRouting::RoundRobin);
                assert!(facts.hash_partition_slots.is_empty());
            }
            _ => unreachable!(),
        }
        assert_eq!(
            facts.role,
            novarocks_local_program::ProgramOutputRole::Relational
        );
    }
}

#[test]
fn repeated_conditional_imports_use_the_same_first_mask_and_hash_key_occurrence() {
    use novarocks_local_program::{CompiledExchangeRouting, StaticStreamRouting};
    use novarocks_type_contract::PartitionHashAlgorithm;
    let mut packages = packages(Shape::RepeatedConditional);
    let producer = compile(packages.remove(&PRODUCER).unwrap(), None).unwrap();
    let root = &producer.graph().nodes()[producer.graph().root().index()];
    let Some(StaticSinkProgram::DataStream { branch }) = producer.graph().sink() else {
        panic!("stream sink");
    };
    let StaticStreamRouting::ConditionalKeyV1 { applies } = branch.contract().routing else {
        panic!("conditional stream");
    };
    let slots = root.output_layout().slots();
    assert_eq!(slots.len(), 3);
    assert_ne!(slots[0], slots[2]);
    assert_eq!(crate::test_units::input_ordinal(&producer, applies), 0);
    assert_eq!(
        crate::test_units::input_ordinal(&producer, branch.partition_exprs()[0]),
        0
    );
    let unit = producer.unit(applies.unit).unwrap();
    let root = unit.root(applies.root).unwrap();
    assert_eq!(unit.scope(root.scope).unwrap().schema().fields().len(), 3);
    assert_eq!(
        unit.control_flow().uses()[&root.use_id].context.demand,
        EvaluationDemand::TruthOnly
    );
    assert_eq!(branch.output_columns(), slots);

    let consumer = compile(packages.remove(&CONSUMER).unwrap(), Some(1)).unwrap();
    let (id, input) = consumer.exchange_inputs().iter().next().unwrap();
    let slots = consumer.graph().nodes()[id.index()].output_layout().slots();
    assert_eq!(slots.len(), 3);
    assert_ne!(slots[0], slots[2]);
    assert_eq!(
        input.routing,
        CompiledExchangeRouting::ConditionalKey {
            applies: slots[0],
            algorithm: PartitionHashAlgorithm::HierarchicalV1,
        }
    );
    assert_eq!(input.hash_partition_slots.as_ref(), &[slots[0], slots[1]]);
}

fn full_outer_exchange_input_packages(
    build_side: novarocks_physical_plan::JoinSide,
) -> BTreeMap<FragmentId, FragmentPackage> {
    use novarocks_physical_plan::{
        HashJoinCondition, JoinDistribution, JoinKey, JoinKind, NodeKind, PhysicalProperties,
        StagePlacementPolicy,
    };
    let ty = ValueType::new(DataType::Int64, false);
    let nullable = ValueType::new(DataType::Int64, true);
    let join = NodeId::new(30);
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut consumer = FragmentBuilder::new(CONSUMER);
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([73; 16]).unwrap());
    let mut edges = Vec::new();
    let mut inputs = Vec::new();
    let mut imported = Vec::new();
    let mut input_properties = Vec::new();
    for (producer_id, edge, receiver) in [
        (PRODUCER, EDGE, RECEIVER),
        (FragmentId::new(3), EdgeId::new(6), NodeId::new(21)),
    ] {
        let mut producer = FragmentBuilder::new(producer_id);
        let mut outputs = Vec::new();
        let mut cells = Vec::new();
        for (ordinal, literal) in [11, 22].into_iter().enumerate() {
            outputs.push(
                producer
                    .add_value(
                        ty.clone(),
                        ValueOrigin::NodeOutput {
                            node: VALUES,
                            output_ordinal: ordinal as u32,
                        },
                    )
                    .unwrap(),
            );
            cells.push(constant_root(
                &mut producer,
                VALUES,
                ty.clone(),
                crate::test_constants::i64(&mut constants, &ty, literal, options(None).constants),
            ));
        }
        producer
            .add_values(
                VALUES,
                Box::from([cells.into_boxed_slice()]),
                outputs.clone().into_boxed_slice(),
            )
            .unwrap();
        finish_units(&mut producer);
        plan.add_fragment(
            producer
                .finish_definition(
                    VALUES,
                    FragmentSink::Stream { edge },
                    dop(),
                    StagePlacementPolicy::Singleton,
                )
                .unwrap(),
        )
        .unwrap();
        let receive = outputs
            .iter()
            .map(|source_value| {
                consumer
                    .add_value(
                        ty.clone(),
                        ValueOrigin::ExchangeImport {
                            edge,
                            source_value: *source_value,
                        },
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let destination = hash([receive[0], receive[1]]);
        let mapping = outputs
            .iter()
            .copied()
            .zip(receive.iter().copied())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        consumer
            .add_exchange_source(
                receiver,
                edge,
                mapping.clone(),
                receive.clone().into_boxed_slice(),
                destination.clone(),
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        input_properties.push(PhysicalProperties {
            distribution: destination.clone(),
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        });
        inputs.push(receiver);
        imported.push(receive);
        edges.push(Edge {
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
            id: edge,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: producer_id,
                projection: outputs.clone().into_boxed_slice(),
            },
            destination: EdgeDestination {
                fragment: CONSUMER,
                node: receiver,
                receive_mapping: mapping,
            },
            partitioning: EdgePartitioning {
                source: hash([outputs[0], outputs[1]]),
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        });
    }
    let keys = (0..2)
        .map(|ordinal| JoinKey {
            match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
            left: {
                let definition = consumer
                    .fixture_definition(join, ty.clone(), ExprKind::input(imported[0][ordinal]))
                    .unwrap();
                consumer
                    .fixture_occurrence(
                        join,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )
                    .unwrap()
            },
            right: {
                let definition = consumer
                    .fixture_definition(join, ty.clone(), ExprKind::input(imported[1][ordinal]))
                    .unwrap();
                consumer
                    .fixture_occurrence(
                        join,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(1),
                    )
                    .unwrap()
            },
            null_safe: false,
        })
        .collect::<Vec<_>>();
    let output = imported
        .iter()
        .flatten()
        .map(|of| {
            consumer
                .add_value(
                    nullable.clone(),
                    ValueOrigin::NullExtended {
                        node: join,
                        of: *of,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    consumer
        .add_join(
            join,
            [inputs[0], inputs[1]],
            input_properties.into_boxed_slice(),
            output.clone().into_boxed_slice(),
            Distribution::Unconstrained,
            NodeKind::HashJoin {
                kind: JoinKind::FullOuter,
                build_side,
                distribution: JoinDistribution::Partitioned,
                null_extended: output.clone().into_boxed_slice(),
                condition: HashJoinCondition::Ordinary {
                    keys: keys.into_boxed_slice(),
                    residual: None,
                },
            },
        )
        .unwrap();
    finish_units(&mut consumer);
    plan.add_fragment(
        consumer
            .finish_definition(
                join,
                FragmentSink::Result,
                dop(),
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    for edge in edges {
        plan.add_edge(edge).unwrap();
    }
    plan.set_result_port(ResultPort {
        scalar_schema: None,
        fragment: CONSUMER,
        output: OutputPort {
            node: join,
            columns: output.clone().into_boxed_slice(),
        },
        fields: output
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("join_{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty: nullable.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    })
    .unwrap();
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    let plan = plan.finish_observed(&FixtureControl).unwrap();
    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, package_admission());
    }
    extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

fn assert_full_outer_checked_exchange_placement(build_side: novarocks_physical_plan::JoinSide) {
    let mut packages = full_outer_exchange_input_packages(build_side);
    let package = packages.remove(&CONSUMER).unwrap();
    let root = &package.fragment().nodes()[&package.fragment().root()];
    assert_eq!(
        root.output_properties.distribution,
        Distribution::Unconstrained
    );
    assert_eq!(
        root.output_properties.row_multiplicity,
        RowMultiplicity::SingleCopy
    );
    for input in root.inputs.iter() {
        let source = &package.fragment().nodes()[input];
        assert!(matches!(
            source.kind,
            novarocks_physical_plan::NodeKind::ExchangeSource { .. }
        ));
        assert!(matches!(
            source.output_properties.distribution,
            Distribution::Hash { .. }
        ));
    }
    let program = compile(package, Some(1)).unwrap();
    assert_eq!(program.exchange_inputs().len(), 2);
    assert!(program.graph().nodes().iter().any(|node| matches!(
        node.kind(),
        ProgramNodeKind::Join {
            join_type: novarocks_local_program::JoinType::FullOuter,
            ..
        },
    )));
    let root = &program.graph().nodes()[program.graph().root().index()];
    assert_eq!(root.output_layout().schema().fields().len(), 4);
    assert!(
        root.output_layout()
            .schema()
            .fields()
            .iter()
            .all(|field| field.data_type() == &DataType::Int64 && field.is_nullable())
    );
}

#[test]
fn full_outer_hash_exchange_inputs_keep_instance_placement_with_right_build() {
    assert_full_outer_checked_exchange_placement(novarocks_physical_plan::JoinSide::Right);
}

#[test]
fn full_outer_hash_exchange_inputs_keep_instance_placement_with_left_build() {
    assert_full_outer_checked_exchange_placement(novarocks_physical_plan::JoinSide::Left);
}
