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

//! Exercise internal scope proofs, grouped writer constant closure and private definition checks.

use crate::testkit::plan::{dop, encoded, ty, unconstrained, version, write_target_ordinal};
use crate::testkit::runtime_filter::{aggregate_topn_filter, local_runtime_filter_cuts};
use crate::testkit::runtime_filter::{append_literal, scan_lineage_filter};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorReadRelationKind, ConnectorReadRelationPayload,
};
use novarocks_expression_types::{BoundFunction, ExprKind};

use std::collections::BTreeMap;

fn local_required_scope_fixture() -> (Fragment, RuntimeFilter, NodeId) {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = scan_lineage_filter(true, true, false, false, &mut constants);
    let mut parts = fragment.into_parts();
    let producer = &mut filter.producers[0];
    let join = parts.nodes.get_mut(&producer.endpoint.node).unwrap();
    let NodeKind::HashJoin {
        kind,
        condition,
        distribution,
        ..
    } = &mut join.kind
    else {
        unreachable!();
    };
    *kind = JoinKind::LeftSemi;
    *distribution = JoinDistribution::Singleton;
    for key in condition.keys_mut() {
        key.null_safe = true;
    }
    let probe = join.inputs[0];
    let scan = parts
        .nodes
        .get_mut(&filter.consumers[0].endpoint.node)
        .unwrap();
    let NodeKind::Scan { relation, .. } = &mut scan.kind else {
        unreachable!()
    };
    let Relation::Metadata(metadata) = relation.as_ref() else {
        unreachable!()
    };
    let mut read = metadata.read.clone();
    read.relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        encoded(&read.binding, ConnectorCodecCategory::ReadTable, 1),
        encoded(&read.binding, ConnectorCodecCategory::ReadView, 2),
    );
    **relation = Relation::Data(crate::DataRelation {
        read,
        selection_digest: metadata.selection_digest,
        schema: metadata.schema.clone(),
        predicate_guarantees: metadata.predicate_guarantees.clone(),
        provided_properties: metadata.provided_properties.clone(),
    });
    producer.target = RuntimeFilterProducerTarget::JoinBuildPresence;
    producer.endpoint.values = Box::default();
    let witness = producer.witness;
    filter.domain = RuntimeFilterDomain::Membership {
        ty: ty(DataType::Boolean, false),
        null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
    };
    filter.equality_witnesses = Box::default();
    let all_of = RuntimeFilterCoverage {
        nodes: Box::new([
            RuntimeFilterCoverageNode::Witness(witness),
            RuntimeFilterCoverageNode::AllOf {
                children: Box::new([0]),
            },
        ]),
        root: 1,
    };
    filter.availability_coverage = all_of.clone();
    filter.terminal_coverage = all_of;
    filter.consumers[0].endpoint.values = Box::default();
    filter.consumers[0].target =
        RuntimeFilterConsumerTarget::RequiredScopeScan { producer: witness };
    filter.consumers[0].activation = RuntimeFilterConsumerActivation::BlockingSnapshot;
    (parts.into(), filter, probe)
}

#[test]
fn required_scope_reaches_only_its_exact_singleton_semijoin_probe() {
    use crate::validation::{ValidationContext, validate_fragment_runtime_filter_cuts};

    let (fragment, filter, probe) = local_required_scope_fixture();
    let diagnostics = |fragment: &Fragment, filter: &RuntimeFilter| {
        let mut errors = ValidationContext::new();
        validate_fragment_runtime_filter_cuts(
            fragment,
            &local_runtime_filter_cuts(fragment, filter),
            "scope",
            &mut errors,
        );
        errors.into_vec()
    };
    assert!(diagnostics(&fragment, &filter).is_empty());
    let consumer = &filter.consumers[0];
    assert!(consumer.is_required_scope_scan());
    assert!(!consumer.constrains_connector_scan_value());

    let mut ordinary_column = consumer.clone();
    ordinary_column.target = RuntimeFilterConsumerTarget::ScanField {
        equality: RuntimeFilterEqualityWitnessId::new(101),
        lineage: Box::default(),
    };
    // An ordinary malformed zero-width consumer must reach the original
    // width check; the predicate is about its authored target, not its width.
    assert!(ordinary_column.endpoint.values.is_empty());
    assert!(!ordinary_column.is_required_scope_scan());
    assert!(ordinary_column.constrains_connector_scan_value());

    let mut field_filter = filter.clone();
    field_filter.consumers[0].endpoint.values = Box::new([fragment.nodes()
        [&filter.consumers[0].endpoint.node]
        .output
        .columns[0]]);
    assert!(!diagnostics(&fragment, &field_filter).is_empty());
    let mut optional = filter.clone();
    optional.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        };
    assert!(!diagnostics(&fragment, &optional).is_empty());

    let mut shared = fragment.into_parts();
    let join = shared
        .nodes
        .get_mut(&filter.producers[0].endpoint.node)
        .unwrap();
    join.inputs[1] = probe;
    let shared: Fragment = shared.into();
    assert!(!diagnostics(&shared, &filter).is_empty());
    let mut graph = crate::wait_graph::WaitGraph::build(
        &std::collections::BTreeMap::from([(shared.id(), shared)]),
        &std::collections::BTreeMap::new(),
        std::slice::from_ref(&filter),
    )
    .unwrap();
    assert!(matches!(
        graph.resolve(),
        Err(crate::wait_graph::WaitGraphError::UnresolvableFilterConsumer(_))
    ));
}

fn split_scope_probe_fixture(kind: JoinKind, adjacent_count: usize) -> PhysicalPlan {
    let (fragment, mut filter, probe) = local_required_scope_fixture();
    let mut producer_fragment = fragment.clone().into_parts();
    let producer = filter.producers[0].endpoint.node;
    let first_scan = filter.consumers[0].endpoint.node;
    let next_id = producer_fragment
        .nodes
        .keys()
        .map(|node| node.get())
        .max()
        .unwrap()
        + 1;
    let second_scan = NodeId::new(next_id);
    let cross = NodeId::new(next_id + 1);
    let mut repeated = producer_fragment.nodes[&first_scan].clone();
    repeated.id = second_scan;
    repeated.output.node = second_scan;
    let NodeKind::Scan { occurrence, .. } = &mut repeated.kind else {
        unreachable!();
    };
    *occurrence = ConnectorReadOccurrenceId::new(91);
    producer_fragment.nodes.insert(second_scan, repeated);
    let join_kind = match kind {
        JoinKind::Inner => {
            let NodeKind::HashJoin { condition, .. } = &fragment.nodes()[&producer].kind else {
                unreachable!();
            };
            NodeKind::HashJoin {
                kind,
                condition: condition.clone(),
                build_side: JoinSide::Right,
                distribution: JoinDistribution::Singleton,
                null_extended: Box::default(),
            }
        }
        _ => NodeKind::NestLoopJoin {
            kind,
            distribution: crate::NestLoopJoinDistribution::Singleton,
            predicate: None,
            null_extended: Box::default(),
        },
    };
    producer_fragment.nodes.insert(
        cross,
        PhysicalNode {
            expressions: None,
            id: cross,
            inputs: Box::new([probe, second_scan]),
            required_inputs: Box::new([unconstrained(), unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: cross,
                columns: fragment.nodes()[&probe].output.columns.clone(),
            },
            kind: join_kind,
        },
    );
    producer_fragment.nodes.get_mut(&producer).unwrap().inputs[0] = cross;
    let mut consumers = filter.consumers.to_vec();
    let mut consumer = consumers[0].clone();
    consumer.endpoint.node = second_scan;
    consumers.push(consumer);
    let mut fragments = BTreeMap::new();
    let mut edges = BTreeMap::new();
    for (index, consumer) in consumers.iter_mut().take(adjacent_count).enumerate() {
        let node = consumer.endpoint.node;
        let source_id = FragmentId::new(201 + index as u32);
        let edge = EdgeId::new(201 + index as u32);
        let original = producer_fragment.nodes.get_mut(&node).unwrap();
        let scan = original.clone();
        // The test isolates runtime-filter placement. No scan field participates
        // in the required Boolean channel or the stream endpoint proof.
        original.kind = NodeKind::ExchangeSource {
            edge,
            imports: Box::default(),
        };
        original.output.columns = Box::default();
        let mut source = fragment.clone().into_parts();
        source.id = source_id;
        source.root = node;
        source.nodes = BTreeMap::from([(node, scan)]);
        source.sink = FragmentSink::Stream { edge };
        consumer.endpoint.fragment = source_id;
        fragments.insert(source_id, source.into());
        edges.insert(
            edge,
            Edge {
                id: edge,
                role: crate::OutputRole::Relational,
                delivery: crate::DeliveryRequirement::MustDrain,
                kind: EdgeKind::Stream,
                source: EdgeSource {
                    fragment: source_id,
                    port: crate::FragmentOutputPort::Root,
                    projection: Box::default(),
                },
                destination: EdgeDestination {
                    fragment: fragment.id(),
                    node,
                    receive_mapping: Box::default(),
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Unconstrained,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            },
        );
    }
    fragments.insert(fragment.id(), producer_fragment.into());
    filter.producers[0].progress.non_build_edges = edges.keys().copied().collect();
    filter.consumers = consumers.into_boxed_slice();
    scope_plan(fragments, edges, filter)
}

fn scope_plan(
    fragments: BTreeMap<FragmentId, Fragment>,
    edges: BTreeMap<EdgeId, Edge>,
    filter: RuntimeFilter,
) -> PhysicalPlan {
    crate::plan::PhysicalPlanParts {
        constants: ConstantPools::empty(),
        parameters: novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        version: version(),
        fragments,
        edges,
        runtime_filters: BTreeMap::from([(filter.id, filter)]),
        result_port: None,
        annotations: Box::default(),
        write_layouts: BTreeMap::new(),
    }
    .into()
}

fn scope_filter_is_valid(plan: &PhysicalPlan) -> bool {
    let mut errors = crate::validation::ValidationContext::new();
    crate::validation::validate_runtime_filters(plan, &mut errors);
    errors.into_vec().is_empty()
}

#[test]
fn required_scope_covers_exact_local_and_adjacent_join_probe_leaves() {
    for kind in [JoinKind::Inner, JoinKind::Cross] {
        for adjacent_count in 0..=2 {
            let plan = split_scope_probe_fixture(kind, adjacent_count);
            let filter = plan.runtime_filters().values().next().unwrap();
            assert_eq!(filter.producers.len(), 1);
            assert_eq!(filter.consumers.len(), 2);
            let scans = filter
                .consumers
                .iter()
                .map(|consumer| {
                    let fragment = &plan.fragments()[&consumer.endpoint.fragment];
                    let NodeKind::Scan {
                        occurrence,
                        relation,
                        ..
                    } = &fragment.nodes()[&consumer.endpoint.node].kind
                    else {
                        unreachable!();
                    };
                    (*occurrence, relation.read())
                })
                .collect::<Vec<_>>();
            assert_ne!(scans[0].0, scans[1].0);
            assert_eq!(scans[0].1, scans[1].1);
            assert!(scope_filter_is_valid(&plan));

            for fragment in plan.fragments().values() {
                let cuts = crate::validation::fragment_cuts(&plan, fragment.id()).unwrap();
                let mut errors = crate::validation::ValidationContext::new();
                crate::validation::validate_fragment_runtime_filter_cuts(
                    fragment,
                    &cuts,
                    "scope",
                    &mut errors,
                );
                let diagnostics = errors.into_vec();
                assert!(diagnostics.is_empty(), "{diagnostics:?}");
            }

            for bad_leaves in [
                vec![filter.consumers[0].clone()],
                vec![filter.consumers[0].clone(), filter.consumers[0].clone()],
            ] {
                let mut wrong = filter.clone();
                wrong.consumers = bad_leaves.into_boxed_slice();
                let invalid = scope_plan(plan.fragments().clone(), plan.edges().clone(), wrong);
                assert!(!scope_filter_is_valid(&invalid));
            }
            let mut graph = crate::wait_graph::WaitGraph::build(
                plan.fragments(),
                plan.edges(),
                std::slice::from_ref(filter),
            )
            .unwrap();
            assert!(graph.resolve().unwrap().is_acyclic());
        }
    }
}

#[test]
fn required_scope_rejects_extra_uses_wrong_adjacent_cuts_and_self_waits() {
    assert!(!scope_filter_is_valid(&split_scope_probe_fixture(
        JoinKind::LeftOuter,
        0
    )));
    let plan = split_scope_probe_fixture(JoinKind::Cross, 2);
    let filter = plan.runtime_filters().values().next().unwrap();
    let producer = &filter.producers[0].endpoint;
    let mut edges = plan.edges().clone();
    edges.values_mut().next().unwrap().source.port =
        crate::FragmentOutputPort::Summary(crate::SummaryKind::WriteCounts);
    assert!(!scope_filter_is_valid(&scope_plan(
        plan.fragments().clone(),
        edges,
        filter.clone()
    )));

    let mut fragments = plan.fragments().clone();
    let source = filter.consumers[1].endpoint.fragment;
    let mut part = fragments[&source].clone().into_parts();
    part.sink = FragmentSink::Noop;
    fragments.insert(source, part.into());
    assert!(!scope_filter_is_valid(&scope_plan(
        fragments,
        plan.edges().clone(),
        filter.clone()
    )));

    let mut fragments = plan.fragments().clone();
    let mut fragment = fragments[&producer.fragment].clone().into_parts();
    let second_input = plan.edges().values().last().unwrap().destination.node;
    fragment.nodes.get_mut(&producer.node).unwrap().inputs[1] = second_input;
    fragments.insert(producer.fragment, fragment.into());
    let invalid = scope_plan(fragments, plan.edges().clone(), filter.clone());
    assert!(!scope_filter_is_valid(&invalid));
    let mut graph = crate::wait_graph::WaitGraph::build(
        invalid.fragments(),
        invalid.edges(),
        std::slice::from_ref(filter),
    )
    .unwrap();
    assert!(matches!(
        graph.resolve(),
        Err(crate::wait_graph::WaitGraphError::UnresolvableFilterConsumer(_))
    ));
}

#[derive(Clone, Copy)]
enum TableFunctionFixture {
    Valid,
    PassThroughAsResult,
    NonNullableOuterResult,
}

fn table_function_fragment(
    left_outer: bool,
    fixture: TableFunctionFixture,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(101));
    let (input, outer_value) = append_literal(&mut builder, false, fixture_constants);
    let node = builder.reserve_node_id().unwrap();
    let argument = builder
        .define(
            node,
            ty(DataType::Int64, false),
            ExprKind::input(outer_value),
        )
        .unwrap();
    let argument = builder.root_definition(
        node,
        argument,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let nullable = left_outer && !matches!(fixture, TableFunctionFixture::NonNullableOuterResult);
    let text_result = builder
        .add_value(
            ty(DataType::Utf8, nullable),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let number_result = if matches!(fixture, TableFunctionFixture::PassThroughAsResult) {
        outer_value
    } else {
        builder
            .add_value(
                ty(DataType::Int64, nullable),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: 2,
                },
            )
            .unwrap()
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([text_result, outer_value, number_result]),
            },
            kind: NodeKind::TableFunction {
                function: BoundTableFunction {
                    legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
                        semantic_parameters: Box::default(),
                        volatility: FunctionVolatility::Immutable,
                        argument_evaluation: FunctionArgumentEvaluation::Eager,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        intrinsic_row_error:
                            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError,
                    }),
                    function_id: FunctionId::try_new("builtin/test_relation/v1").unwrap(),
                    overload: FunctionOverloadId::try_new("i64-to-i64-utf8").unwrap(),
                    argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                        Box::from([FunctionArgumentType::Value(ty(DataType::Int64, false))]),
                    ),
                    result_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                        Box::from([ty(DataType::Int64, false), ty(DataType::Utf8, false)]),
                    ),
                },
                arguments: Box::from([argument]),
                outputs: Box::from([
                    TableFunctionOutput::FunctionResult {
                        result_ordinal: 1,
                        value: text_result,
                    },
                    TableFunctionOutput::PassThrough(outer_value),
                    TableFunctionOutput::FunctionResult {
                        result_ordinal: 0,
                        value: number_result,
                    },
                ]),
                left_outer,
            },
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        node,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment = crate::tests::original_call_requests::with_original_relational_requests(
        fragment,
        &GroupedConstantControl,
    );
    let fragment = crate::testkit::unit_fixture::with_immutable_relation_claims(fragment);
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}

#[test]
fn table_function_relation_results_and_outer_occurrences_have_separate_mappings() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    for left_outer in [false, true] {
        let fragment = table_function_fragment(
            left_outer,
            TableFunctionFixture::Valid,
            &mut fixture_constants,
        )
        .unwrap();
        let root = &fragment.nodes()[&fragment.root()];
        let columns = &root.output.columns;
        assert_eq!(
            fragment.values()[&columns[0]].ty,
            ty(DataType::Utf8, left_outer)
        );
        assert_eq!(
            fragment.values()[&columns[1]].ty,
            ty(DataType::Int64, false)
        );
        assert_eq!(
            fragment.values()[&columns[2]].ty,
            ty(DataType::Int64, left_outer)
        );
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        let plan =
            crate::testkit::constant_fixture::publish_plan(builder, &fixture_constants).unwrap();
        let fragment_id = FragmentId::new(101);
        validate_fragment(
            &plan.fragments()[&fragment_id],
            &fragment_cuts(&plan, fragment_id).unwrap(),
        )
        .unwrap();
    }
}

#[test]
fn table_function_cannot_claim_outer_input_as_a_function_result() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = table_function_fragment(
        false,
        TableFunctionFixture::PassThroughAsResult,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table function result value is not owned by its output occurrence"));
}

#[test]
fn left_outer_table_function_requires_nullable_function_results() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = table_function_fragment(
        true,
        TableFunctionFixture::NonNullableOuterResult,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table function result type differs from its bound schema"));
}

#[derive(Clone, Copy)]
enum GroupedWriterFixture {
    SharedChannel,
    SingleStatisticsTarget,
    MissingTarget,
    NonFinalInput,
    UnmappedFinalOutput,
    WrongConstantType,
    MissingGroupedUnpivot,
    DuplicateMapping,
    NonLiteralScalar,
    MismatchedValueOutputType,
    OverlappingOutputRoles,
    UncoveredAuxiliaryOutput,
    EmptyMapKey,
    UnsortedMapKeys,
    DuplicateMapKey,
    InputSchemaDrift,
    AggregateInputDrift,
    MultiArgumentBinding,
    GroupingRoleDrift,
    PassthroughOriginDrift,
    OutputLimitExceeded,
    NestedLiteralBudgetExceeded,
}

fn writer_schema_role(ordinal: usize) -> WriterRelationFieldRole {
    match ordinal {
        0 => WriterRelationFieldRole::Kind,
        1 => WriterRelationFieldRole::TargetOrdinal,
        2 => WriterRelationFieldRole::RowCount,
        3 => WriterRelationFieldRole::CommitFragment,
        _ => WriterRelationFieldRole::Auxiliary,
    }
}

// These are explicit finite test-source admission ceilings, not production
// defaults or a replacement for the mandatory special-consumer gate.
fn grouped_constant_policy() -> novarocks_constant_types::ConstantPolicy {
    novarocks_constant_types::ConstantPolicy {
        max_rows: 3,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 16_777_216,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 67_108_864,
        max_library_validation_bytes: 67_108_864,
    }
}
#[derive(Default)]
struct GroupedConstantControl;
impl novarocks_scalar_types::PureCompileControl for GroupedConstantControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        units: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn grouped_collection_pools(
    fixture: GroupedWriterFixture,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> ConstantPools {
    use arrow_array::{
        Array,
        builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder},
    };
    use arrow_schema::Field;
    use std::sync::Arc;
    let mut lists = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int32,
        false,
    )));
    // The first row is deliberately unused; selected rows are nonzero ordinals.
    for row in 0..3 {
        let n = if row == 1 && matches!(fixture, GroupedWriterFixture::NestedLiteralBudgetExceeded)
        {
            PlanLimits::FROZEN.unpivot_collection_items + 1
        } else {
            1
        };
        for _ in 0..n {
            lists
                .values()
                .append_value(if row == 0 { 99 } else { row + 10 });
        }
        lists.append(true);
    }
    let lists = lists.finish();
    let mut maps = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
        .with_keys_field(Arc::new(Field::new("key", DataType::Utf8, false)))
        .with_values_field(Arc::new(Field::new("value", DataType::Utf8, false)));
    for row in 0..3 {
        let pairs: &[(&str, &str)] = match (row, fixture) {
            (0, _) => &[("unused", "prefix")],
            (1, GroupedWriterFixture::EmptyMapKey) => &[("", "value")],
            (1, GroupedWriterFixture::UnsortedMapKeys) => &[("zeta", "first"), ("alpha", "second")],
            (1, GroupedWriterFixture::DuplicateMapKey) => &[("same", "first"), ("same", "second")],
            _ => &[],
        };
        for (key, value) in pairs {
            maps.keys().append_value(key);
            maps.values().append_value(value);
        }
        maps.append(true).unwrap();
    }
    let maps = maps.finish();
    let mut pools = ConstantPools::empty();
    for (id, data) in [(0, lists.to_data()), (u32::MAX, maps.to_data())] {
        let source = ty(data.data_type().clone(), false);
        let field = Arc::new(source.try_to_field("grouped_collection_source").unwrap());
        let pool = novarocks_constant_types::ConstantPool::try_new(
            field,
            source,
            data,
            grouped_constant_policy(),
            novarocks_scalar_types::CompilePhase::Validate,
            control,
        )
        .unwrap();
        pools.insert(ConstantPoolId::new(id), pool).unwrap();
    }
    pools
}
fn grouped_reference(pool: u32, target: usize) -> ConstantReference {
    ConstantReference {
        pool: ConstantPoolId::new(pool),
        ordinal: u32::try_from(target + 1).unwrap(),
    }
}
fn grouped_writer_fragment(
    fixture: GroupedWriterFixture,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Result<Fragment, PlanConstructionError> {
    grouped_writer_fragment_with_sources(fixture, fixture_constants).map(|(fragment, _)| fragment)
}
// This helper exercises structure first, then the original mandatory observed
// constant consumer. It is not a complete FragmentPackage or runtime fixture.
fn grouped_writer_fragment_with_sources(
    fixture: GroupedWriterFixture,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Result<(Fragment, ConstantPools), PlanConstructionError> {
    use std::sync::Arc;

    use arrow_schema::{Field, Fields};

    const WRITE_RELATION_COLUMN_COUNT: usize = 4;
    const WRITE_RELATION_TARGET_INDEX: usize = 1;
    const ROOT_WRITE_RESULT_TARGET_INDEX: usize = 1;
    const ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX: usize = 4;
    const ROOT_WRITE_RESULT_BLOB_TYPE_INDEX: usize = 5;
    const ROOT_WRITE_RESULT_BODY_INDEX: usize = 6;
    const ROOT_WRITE_RESULT_PROPERTIES_INDEX: usize = 7;
    const WRITER_MULTIPLEX_SCHEMA_REVISION: u32 = 1;
    const ROOT_WRITE_RESULT_SCHEMA_REVISION: u32 = 2;

    let control = GroupedConstantControl;
    let mut pools = grouped_collection_pools(fixture, &control);
    let mut builder = FragmentBuilder::new(FragmentId::new(103));
    let input = builder.reserve_node_id().unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let writer_fields = [
        ("kind", DataType::Int8, false),
        ("write_target_ordinal", DataType::Int32, false),
        ("row_count", DataType::Int64, true),
        ("commit_fragment", DataType::Binary, true),
        ("shared_statistics", DataType::Binary, true),
    ];
    let input_fields = writer_fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, data_type, nullable))| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::NodeOutput {
                        node: input,
                        output_ordinal: u32::try_from(ordinal).unwrap(),
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role: writer_schema_role(ordinal),
            }
        })
        .collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: input,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: input,
                columns: input_fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::Values {
                rows: Box::default(),
            },
        })
        .unwrap();

    let input_item = Arc::new(Field::new("item", DataType::Int32, false));
    let property_entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ])),
        false,
    ));
    let root_fields = [
        ("kind", DataType::Int8, false),
        ("write_target_ordinal", DataType::Int32, true),
        ("row_count", DataType::Int64, true),
        ("commit_fragment", DataType::Binary, true),
        ("input_fields", DataType::List(input_item), true),
        ("blob_type", DataType::Utf8, true),
        ("body", DataType::Binary, true),
        ("properties", DataType::Map(property_entries, false), true),
        ("requested", DataType::Int64, true),
        ("matched", DataType::Int64, true),
        ("insufficient_keys", DataType::Int64, true),
        (
            "insufficient_fingerprint",
            DataType::FixedSizeBinary(16),
            true,
        ),
    ];
    let output_fields = root_fields
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, data_type, nullable))| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind: match writer_schema_role(ordinal) {
                            WriterRelationFieldRole::TargetOrdinal => {
                                if matches!(fixture, GroupedWriterFixture::PassthroughOriginDrift) {
                                    WriterDerivedKind::AffectedRows
                                } else {
                                    WriterDerivedKind::WriteTargetOrdinal
                                }
                            }
                            WriterRelationFieldRole::RowCount => WriterDerivedKind::AffectedRows,
                            WriterRelationFieldRole::CommitFragment => {
                                WriterDerivedKind::CommitFragment
                            }
                            WriterRelationFieldRole::Kind => WriterDerivedKind::RelationKind,
                            WriterRelationFieldRole::Auxiliary => {
                                WriterDerivedKind::RelationAuxiliary
                            }
                        },
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role: writer_schema_role(ordinal),
            }
        })
        .collect::<Vec<_>>();
    let grouping_output = builder
        .add_value(
            ty(DataType::Int32, false),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::GroupingKey,
            },
        )
        .unwrap();
    let shared_final_output = builder
        .add_value(
            ty(DataType::Binary, true),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::RelationAuxiliary,
            },
        )
        .unwrap();
    let shared_state_input = input_fields[WRITE_RELATION_COLUMN_COUNT].value;
    let final_aggregate = WriterAggregateCall {
        input: if matches!(fixture, GroupedWriterFixture::AggregateInputDrift) {
            shared_final_output
        } else {
            shared_state_input
        },
        binding: AggregateBinding {
            function: BoundFunction {
                legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
                    semantic_parameters: Box::default(),
                    volatility: FunctionVolatility::Immutable,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    intrinsic_row_error:
                        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
                }),
                function_id: FunctionId::try_new("builtin/test_statistics/v1").unwrap(),
                overload: FunctionOverloadId::try_new("i64-to-binary").unwrap(),
                kind: FunctionKind::Aggregate,
                argument_types: if matches!(fixture, GroupedWriterFixture::MultiArgumentBinding) {
                    novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                    ]))
                } else {
                    novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(ty(DataType::Int64, true)),
                    ]))
                },
                result_type: ty(DataType::Binary, true),
            },
            phase: AggregatePhase::Final {
                sequence: AggregateSequenceId::new(1),
            },
            logical_argument_count: if matches!(fixture, GroupedWriterFixture::MultiArgumentBinding)
            {
                2
            } else {
                1
            },
            merge_state: Some(crate::AggregateMergeBinding {
                state_interpretation: None,
                state_argument_contract:
                    novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                intermediate_type: ty(DataType::Binary, true),
                state_format: AggregateStateFormatId::try_new("test_statistics/state-v1").unwrap(),
            }),
        },
        output: shared_final_output,
    };
    let mut final_aggregates = vec![final_aggregate];
    if matches!(fixture, GroupedWriterFixture::UnmappedFinalOutput) {
        let mut extra = final_aggregates[0].clone();
        extra.output = builder
            .add_value(
                ty(DataType::Binary, true),
                ValueOrigin::WriterDerived {
                    writer_node: finish,
                    kind: WriterDerivedKind::RelationAuxiliary,
                },
            )
            .unwrap();
        final_aggregates.push(extra);
    }
    let mut mappings = Vec::new();
    for target in 0..if matches!(
        fixture,
        GroupedWriterFixture::MissingTarget | GroupedWriterFixture::SingleStatisticsTarget
    ) {
        1
    } else {
        2
    } {
        let scalar_constant = if matches!(fixture, GroupedWriterFixture::NonLiteralScalar) {
            // A valid, closed, non-literal scalar isolates the grouped-Unpivot
            // constant-only law without borrowing this node's own output.
            let ty = output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].ty.clone();
            let literal = builder
                .define(
                    finish,
                    ty.clone(),
                    fixture_constants.utf8("statistics", &ty),
                )
                .unwrap();
            builder
                .define(
                    finish,
                    ty,
                    ExprKind::Cast {
                        cast_mode: novarocks_scalar_types::TrinoCastMode::Implicit,
                        expr: literal,
                        target: DataType::Utf8,
                    },
                )
                .unwrap()
        } else if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType) {
            builder
                .define(
                    finish,
                    (ty(DataType::Binary, false)).clone(),
                    fixture_constants.binary(
                        &(format!("target-{target}-statistics").into_bytes()),
                        &(ty(DataType::Binary, false)),
                    ),
                )
                .unwrap()
        } else {
            builder
                .define(
                    finish,
                    (ty(DataType::Utf8, false)).clone(),
                    fixture_constants.utf8(
                        &(format!("target-{target}-statistics")),
                        &(ty(DataType::Utf8, false)),
                    ),
                )
                .unwrap()
        };
        let scalar_constant = builder.root_definition(
            finish,
            scalar_constant,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let mut constants = vec![
            if matches!(fixture, GroupedWriterFixture::WrongConstantType) {
                UnpivotConstant::Utf8Map(grouped_reference(u32::MAX, target))
            } else {
                UnpivotConstant::Int32List(grouped_reference(0, target))
            },
            UnpivotConstant::Scalar(scalar_constant),
            UnpivotConstant::Utf8Map(grouped_reference(u32::MAX, target)),
        ];
        if matches!(fixture, GroupedWriterFixture::UncoveredAuxiliaryOutput) {
            constants.pop();
        }
        mappings.push(WriterGroupedUnpivotMapping {
            write_target_ordinal: write_target_ordinal(u32::try_from(target).unwrap()),
            input: if matches!(fixture, GroupedWriterFixture::NonFinalInput) {
                shared_state_input
            } else {
                shared_final_output
            },
            constants: constants.into_boxed_slice(),
        });
    }
    if matches!(fixture, GroupedWriterFixture::DuplicateMapping) {
        let mut repeated = mappings[0].clone();
        for constant in &mut repeated.constants {
            if let UnpivotConstant::Scalar(root) = constant {
                let definition = builder.construction_unit(finish).unwrap().roots()
                    [root.get() as usize]
                    .definition;
                *root = builder.root_definition(
                    finish,
                    definition,
                    novarocks_scalar_types::EvaluationDemand::Value,
                    novarocks_expression_types::RootScope::Port(0),
                );
            }
        }
        mappings.insert(1, repeated);
    }
    let value_output = if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType) {
        output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value
    } else {
        output_fields[ROOT_WRITE_RESULT_BODY_INDEX].value
    };
    let mut literal_outputs = if matches!(fixture, GroupedWriterFixture::MismatchedValueOutputType)
    {
        vec![
            output_fields[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_BODY_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
        ]
    } else {
        vec![
            output_fields[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value,
            output_fields[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
        ]
    };
    if matches!(fixture, GroupedWriterFixture::OverlappingOutputRoles) {
        literal_outputs[0] = value_output;
    } else if matches!(fixture, GroupedWriterFixture::UncoveredAuxiliaryOutput) {
        literal_outputs.pop();
    }
    let grouped_unpivot = WriterGroupedUnpivotSpec {
        statistics_target_ordinals: if matches!(
            fixture,
            GroupedWriterFixture::SingleStatisticsTarget
        ) {
            Box::from([write_target_ordinal(0)])
        } else {
            Box::from([write_target_ordinal(0), write_target_ordinal(1)])
        },
        grouping_input: input_fields[WRITE_RELATION_TARGET_INDEX].value,
        grouping_output,
        passthrough_output: output_fields[ROOT_WRITE_RESULT_TARGET_INDEX].value,
        value_output,
        literal_outputs: literal_outputs.into_boxed_slice(),
        mappings: mappings.into_boxed_slice(),
        max_output_rows: if matches!(fixture, GroupedWriterFixture::OutputLimitExceeded) {
            MAX_UNPIVOT_OUTPUT_ROWS + 1
        } else {
            4096
        },
        max_output_bytes: 64 * 1024,
    };
    let mut finish_input_fields = input_fields.clone();
    if matches!(fixture, GroupedWriterFixture::InputSchemaDrift) {
        finish_input_fields.swap(0, 1);
    }
    if matches!(fixture, GroupedWriterFixture::GroupingRoleDrift) {
        finish_input_fields[WRITE_RELATION_TARGET_INDEX].role = WriterRelationFieldRole::Auxiliary;
    }
    let output = OutputPort {
        node: finish,
        columns: output_fields.iter().map(|field| field.value).collect(),
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([input]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output,
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: crate::FinishCountMode::WriterReported,
                inputs: crate::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([
                    write_target_ordinal(0),
                    write_target_ordinal(1),
                ]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: finish_input_fields.into_boxed_slice(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: output_fields.into_boxed_slice(),
                },
                final_aggregates: final_aggregates.into_boxed_slice(),
                grouped_unpivot: if matches!(fixture, GroupedWriterFixture::MissingGroupedUnpivot) {
                    None
                } else {
                    Some(grouped_unpivot)
                },
            }),
        })
        .unwrap();
    let fragment = builder.finish_fixture_structure(
        finish,
        FragmentSink::Noop,
        dop(),
        crate::StagePlacementPolicy::Singleton,
    )?;
    let fragment =
        crate::tests::original_call_requests::with_original_relational_requests(fragment, &control);
    let fragment = crate::testkit::unit_fixture::with_immutable_relation_claims(fragment);
    crate::validate_fragment_definition(&fragment)?;
    for (id, pool) in fixture_constants.for_fragment(&fragment).entries() {
        pools.insert(*id, pool.clone()).unwrap();
    }
    crate::constants::validate_fragment_constants_observed(
        &fragment,
        &pools,
        true,
        PlanLimits::FROZEN,
        &control,
    )?;
    Ok((fragment, pools))
}

#[test]
fn writer_grouped_unpivot_allows_a_write_target_without_statistics() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let fragment = grouped_writer_fragment(
        GroupedWriterFixture::SingleStatisticsTarget,
        &mut fixture_constants,
    )
    .unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected a table finish node");
    };
    let unpivot = finish.grouped_unpivot.as_ref().unwrap();
    assert_eq!(
        finish.expected_target_ordinals.as_ref(),
        [write_target_ordinal(0), write_target_ordinal(1)]
    );
    assert_eq!(
        unpivot.statistics_target_ordinals.as_ref(),
        [write_target_ordinal(0)]
    );
    assert_eq!(unpivot.mappings.len(), 1);
}

#[test]
fn writer_grouped_unpivot_keeps_target_local_mappings_for_a_shared_aggregate_channel() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, pools) = grouped_writer_fragment_with_sources(
        GroupedWriterFixture::SharedChannel,
        &mut fixture_constants,
    )
    .unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        panic!("expected a table finish node");
    };
    let unpivot = finish.grouped_unpivot.as_ref().unwrap();
    assert_eq!(finish.final_aggregates.len(), 1);
    assert_eq!(unpivot.mappings.len(), 2);
    assert_eq!(
        unpivot.mappings[0].write_target_ordinal,
        write_target_ordinal(0)
    );
    assert_eq!(
        unpivot.mappings[1].write_target_ordinal,
        write_target_ordinal(1)
    );
    assert_eq!(unpivot.mappings[0].input, unpivot.mappings[1].input);
    assert_ne!(unpivot.mappings[0].constants, unpivot.mappings[1].constants);
    assert!(fragment.values()[&unpivot.passthrough_output].ty.nullable());
    assert!(!fragment.values()[&unpivot.grouping_output].ty.nullable());

    let control = GroupedConstantControl;
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .unwrap();
    for (target, expected) in [11, 12].into_iter().enumerate() {
        let UnpivotConstant::Int32List(reference) = unpivot.mappings[target].constants[0] else {
            panic!("selected list source");
        };
        assert_eq!(reference, grouped_reference(0, target));
        let selected = pools.resolve_source_observed(reference, &mut work).unwrap();
        work.flush().unwrap();
        let view = selected
            .int32_list_observed(novarocks_scalar_types::CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        work.flush().unwrap();
        assert_eq!(view.len(), 1);
        assert_eq!(view.item_observed(0, &mut work).unwrap(), Some(expected));
        assert_eq!(selected.ordinal(), u32::try_from(target + 1).unwrap());
        assert!(!selected.value_type().nullable());
        let UnpivotConstant::Utf8Map(reference) = unpivot.mappings[target].constants[2] else {
            panic!("selected map source");
        };
        assert_eq!(reference, grouped_reference(u32::MAX, target));
        let selected = pools.resolve_source_observed(reference, &mut work).unwrap();
        work.flush().unwrap();
        let view = selected
            .utf8_map_observed(novarocks_scalar_types::CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        work.flush().unwrap();
        assert!(view.is_empty());
    }
    work.finish().unwrap();
}

#[test]
fn writer_grouped_unpivot_requires_every_expected_target() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error =
        grouped_writer_fragment(GroupedWriterFixture::MissingTarget, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer grouped Unpivot mappings do not cover every statistics target"));
}

#[test]
fn writer_grouped_unpivot_cannot_expand_an_intermediate_input_as_a_final_result() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error =
        grouped_writer_fragment(GroupedWriterFixture::NonFinalInput, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer grouped Unpivot mapping input is not a final aggregate output"));
}

#[test]
fn writer_grouped_unpivot_cannot_drop_a_declared_final_aggregate_output() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UnmappedFinalOutput,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("writer grouped Unpivot mappings do not cover every final aggregate output")
    );
}

#[test]
fn writer_grouped_unpivot_constants_must_match_the_root_relation_field_types() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::WrongConstantType,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot constant type differs from its literal output"));
}

#[test]
fn writer_final_aggregates_require_a_grouped_unpivot_contract() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MissingGroupedUnpivot,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "table finish final aggregates and grouped Unpivot must be both absent or both present"
    ));
}

#[test]
fn writer_grouped_unpivot_rejects_a_duplicate_target_input_pair() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::DuplicateMapping,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot repeats a target and aggregate output mapping"));
}

#[test]
fn writer_grouped_unpivot_scalar_constants_must_be_literals() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::NonLiteralScalar,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot constant type differs from its literal output"));
}

#[test]
fn writer_grouped_unpivot_value_output_type_must_match_the_final_aggregate() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MismatchedValueOutputType,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer grouped Unpivot aggregate type differs from its value output"));
}

#[test]
fn writer_grouped_unpivot_value_and_literal_roles_cannot_overlap() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::OverlappingOutputRoles,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot roles do not exactly cover distinct auxiliary finish fields"
    ));
}

#[test]
fn writer_grouped_unpivot_roles_must_cover_every_auxiliary_output() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UncoveredAuxiliaryOutput,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot roles do not exactly cover distinct auxiliary finish fields"
    ));
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_non_empty() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(GroupedWriterFixture::EmptyMapKey, &mut fixture_constants)
        .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_strictly_ordered() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::UnsortedMapKeys,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn writer_grouped_unpivot_map_keys_must_be_unique() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::DuplicateMapKey,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::InvalidConsumer(
            "unpivot map keys must be non-empty and strictly increasing",
        ))
    );
}

#[test]
fn table_finish_input_schema_must_equal_its_exact_child_port() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::InputSchemaDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table finish input schema differs from its exact child output"));
}

#[test]
fn table_finish_aggregate_input_must_come_from_its_exact_child_port() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::AggregateInputDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("table finish aggregate input is absent from its exact child output"));
}

#[test]
fn writer_aggregate_single_input_carrier_rejects_multi_argument_bindings() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::MultiArgumentBinding,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("writer aggregate carrier supports exactly one logical argument"));
}

#[test]
fn writer_grouped_unpivot_grouping_input_must_have_the_target_ordinal_role() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::GroupingRoleDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains(
            "writer grouped Unpivot grouping input is not the finish target ordinal field"
        )
    );
}

#[test]
fn writer_grouped_unpivot_passthrough_must_be_owned_as_the_target_ordinal() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::PassthroughOriginDrift,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains(
        "writer grouped Unpivot passthrough output is not this finish node's target ordinal"
    ));
}

#[test]
fn writer_grouped_unpivot_rejects_output_bounds_above_the_contract_maximum() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::OutputLimitExceeded,
        &mut fixture_constants,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("unpivot row/byte bounds are zero or exceed the contract maximum"));
}

#[test]
fn writer_grouped_unpivot_rejects_nested_literal_collections_above_the_budget() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let error = grouped_writer_fragment(
        GroupedWriterFixture::NestedLiteralBudgetExceeded,
        &mut fixture_constants,
    )
    .unwrap_err();
    assert_eq!(
        error,
        PlanConstructionError::Constants(ConstantReferenceError::Control(
            novarocks_scalar_types::CompileControlError::ResourceExhausted,
        ))
    );
}

#[test]
fn writer_grouped_unpivot_source_gate_preserves_each_original_control_and_ordinary_tail() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            if let Some((stop, _)) = self.refusal {
                assert!(at <= stop, "callback after original refusal");
            }
            trace.push((phase, units));
            match self.refusal.clone() {
                Some((stop, cause)) if stop == at => Err(cause),
                _ => Ok(()),
            }
        }
    }
    let (fragment, pools) = grouped_writer_fragment_with_sources(
        GroupedWriterFixture::SharedChannel,
        &mut fixture_constants,
    )
    .unwrap();
    let mut parts = fragment.clone().into_parts();
    let NodeKind::TableFinish(finish) = &mut parts.nodes.get_mut(&fragment.root()).unwrap().kind
    else {
        unreachable!()
    };
    let UnpivotConstant::Int32List(reference) =
        &mut finish.grouped_unpivot.as_mut().unwrap().mappings[0].constants[0]
    else {
        unreachable!()
    };
    reference.pool = ConstantPoolId::new(42);
    let missing: Fragment = parts.into();
    for (source, ordinary) in [(&fragment, false), (&missing, true)] {
        let baseline = Control {
            trace: Mutex::default(),
            refusal: None,
        };
        let result = crate::constants::validate_fragment_constants_observed(
            source,
            &pools,
            true,
            PlanLimits::FROZEN,
            &baseline,
        );
        if ordinary {
            assert_eq!(
                result,
                Err(ConstantReferenceError::Table(
                    novarocks_constant_types::ConstantTableError::MissingPool(ConstantPoolId::new(
                        42
                    ))
                ))
            );
        } else {
            result.unwrap();
        }
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(trace.len() >= 2);
        for at in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let refusal = Control {
                    trace: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert_eq!(
                    crate::constants::validate_fragment_constants_observed(
                        source,
                        &pools,
                        true,
                        PlanLimits::FROZEN,
                        &refusal
                    ),
                    Err(ConstantReferenceError::Control(cause))
                );
                assert_eq!(*refusal.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn package_parameter_closure_includes_writer_final_state_calls() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_scalar_types::{
        ArgumentControl, CallEffects, CallProofScope, CompileControlError, CompilePhase,
        FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
        RelationCallId, RelationEffectContext, SemanticParameterError, SemanticParameterId,
        SemanticParameterKey, SemanticParameterProjectionError, SemanticParameterRef,
        SemanticParameterValue, SemanticParameters,
    };
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let fragment =
        grouped_writer_fragment(GroupedWriterFixture::SharedChannel, &mut fixture_constants)
            .unwrap();
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    // This is a real checked writer definition. Complete occurrence claims
    // remain independent of its legacy binding metadata and are not an owner
    // authentication receipt or a fabricated writer-cut package.
    let site = PhysicalCallSite::WriterFinal {
        node: fragment.root(),
        call: 0,
    };
    let call = FrozenPhysicalCall {
        materialized_writer_input: Some(RelationEffectContext::materialized_input(
            RelationCallId::new(u32::MAX),
        )),
        decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        site,
        context: RelationEffectContext::call(RelationCallId::new(u32::MAX)),
        effects: CallEffects {
            value_stability: FunctionVolatility::Stable,
            own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::Aggregate,
            instance_state: FunctionInstanceState::AggregateInstance,
            observable_effects: ObservableEffects::NONE,
            environment: Box::from([reference]),
            proof_scope: CallProofScope::Unconditional,
        },
    };
    let calls = FrozenFragmentCalls::try_new(&fragment, vec![call.clone()], &Control).unwrap();
    let NodeKind::TableFinish(finish) = &fragment.nodes()[&fragment.root()].kind else {
        unreachable!()
    };
    let Some(PhysicalCallBinding::Aggregate(binding)) = calls.binding(&fragment, site) else {
        unreachable!()
    };
    assert!(std::ptr::eq(binding, &finish.final_aggregates[0].binding));
    assert!(
        binding
            .function
            .legacy_metadata
            .as_ref()
            .unwrap()
            .semantic_parameters
            .is_empty()
    );
    assert_eq!(
        calls.parameter_references().collect::<Vec<_>>(),
        vec![reference]
    );
    let mut wrong_site = call;
    wrong_site.site = PhysicalCallSite::WriterPartial {
        node: fragment.root(),
        call: 0,
    };
    assert_eq!(
        FrozenFragmentCalls::try_new(&fragment, vec![wrong_site], &Control),
        Err(FrozenCallError::MissingSite(site))
    );
    let required = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    let parameters = SemanticParameters::try_new([
        (
            reference.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(0),
            SemanticParameterValue::StatementStartUtc(
                novarocks_scalar_types::StatementStartUtc::try_new(1, 0).unwrap(),
            ),
        ),
    ])
    .unwrap();
    assert_eq!(
        parameters
            .project_observed(
                calls.parameter_references(),
                CompilePhase::Validate,
                &Control
            )
            .unwrap(),
        required
    );
    assert_eq!(
        SemanticParameters::default().project_observed(
            calls.parameter_references(),
            CompilePhase::Validate,
            &Control
        ),
        Err(SemanticParameterProjectionError::Parameter(
            SemanticParameterError::MissingId(reference.id)
        ))
    );
    let wrong_key = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::StatementStartUtc(
            novarocks_scalar_types::StatementStartUtc::try_new(1, 0).unwrap(),
        ),
    )])
    .unwrap();
    assert_eq!(
        wrong_key.project_observed(
            calls.parameter_references(),
            CompilePhase::Validate,
            &Control
        ),
        Err(SemanticParameterProjectionError::Parameter(
            SemanticParameterError::KeyMismatch(reference)
        ))
    );
}

// RF owner-local proof regressions: reuse the original complete aggregate
// sequence and validate both real publication boundaries. These tests own no
// service/input fixture and run with the existing short RF owner lane.
fn grouped_runtime_filter_parent_fixture(nullable: bool) -> (Fragment, RuntimeFilter) {
    let fragment =
        super::aggregate_sequence_contract::runtime_filter_grouped_utf8_fragment(nullable);
    let grouped = fragment
        .nodes()
        .values()
        .find(|n| {
            matches!(
                n.kind,
                NodeKind::TopN {
                    reduction: TopNReduction::GroupedStates { .. },
                    ..
                }
            )
        })
        .unwrap();
    let aggregate = &fragment.nodes()[&grouped.inputs[0]];
    let scan = &fragment.nodes()[&aggregate.inputs[0]];
    assert!(matches!(scan.kind, NodeKind::Scan { .. }));
    let NodeKind::Aggregate {
        group_by,
        calls,
        grouping: AggregateGrouping::Partial,
    } = &aggregate.kind
    else {
        panic!("original partial aggregate required")
    };
    let input = crate::expression_value(&fragment, aggregate.id, group_by[0].0).unwrap();
    let NodeKind::TopN {
        order_by,
        limit,
        offset,
        phase,
        reduction:
            TopNReduction::GroupedStates {
                calls: merged_calls,
                ..
            },
    } = &grouped.kind
    else {
        unreachable!()
    };
    let AggregatePhase::Partial { sequence } = calls[0].binding.phase else {
        unreachable!()
    };
    assert_eq!(
        merged_calls[0].binding.phase,
        AggregatePhase::Intermediate { sequence }
    );
    assert_ne!(merged_calls[0].output, calls[0].output);
    let TopNPhase::Partial {
        sequence: topn_sequence,
    } = phase
    else {
        unreachable!()
    };
    assert_ne!(
        sequence.get(),
        topn_sequence.get(),
        "separate identity domains"
    );
    let (_, mut filter) = aggregate_topn_filter();
    let RuntimeFilterDomain::Ordered { key, .. } = &mut filter.domain else {
        unreachable!()
    };
    key.ty = fragment.values()[&input].ty.clone();
    key.direction = order_by[0].direction;
    key.null_ordering = order_by[0].null_ordering;
    filter.producers[0].endpoint = RuntimeFilterEndpoint {
        fragment: fragment.id(),
        node: aggregate.id,
        values: Box::from([input]),
    };
    filter.producers[0].target = RuntimeFilterProducerTarget::AggregateTopNKey {
        group_key_ordinal: 0,
        topn: grouped.id,
        phase: *phase,
        order_key_ordinal: 0,
        limit: *limit,
        offset: *offset,
        direction: order_by[0].direction,
        null_ordering: order_by[0].null_ordering,
    };
    filter.consumers[0].endpoint = RuntimeFilterEndpoint {
        fragment: fragment.id(),
        node: scan.id,
        values: Box::from([input]),
    };
    let mut parts = fragment.into_parts();
    parts.runtime_filters = Box::from([filter.id]);
    (parts.into(), filter)
}

#[test]
fn runtime_filter_grouped_parent_accepts_exact_sequence_at_both_boundaries() {
    for nullable in [false, true] {
        let (fragment, filter) = grouped_runtime_filter_parent_fixture(nullable);
        let cuts = local_runtime_filter_cuts(&fragment, &filter);
        validate_fragment(&fragment, &cuts).unwrap();
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        builder.add_runtime_filter(filter).unwrap();
        builder.finish_observed(&GroupedConstantControl).unwrap();
    }
}

#[test]
fn runtime_filter_grouped_parent_preserves_the_exact_frozen_witness_at_both_boundaries() {
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(true);
    let mut wrong = filter.clone();
    let RuntimeFilterProducerTarget::AggregateTopNKey { phase, .. } =
        &mut wrong.producers[0].target
    else {
        unreachable!()
    };
    *phase = TopNPhase::Single;
    let mut reversed = filter;
    let RuntimeFilterProducerTarget::AggregateTopNKey { direction, .. } =
        &mut reversed.producers[0].target
    else {
        unreachable!()
    };
    *direction = SortDirection::Descending;
    for invalid in [wrong, reversed] {
        let cuts = local_runtime_filter_cuts(&fragment, &invalid);
        let cut_error = validate_fragment(&fragment, &cuts).unwrap_err();
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment.clone()).unwrap();
        builder.add_runtime_filter(invalid).unwrap();
        let plan_error = builder
            .finish_observed(&GroupedConstantControl)
            .unwrap_err();
        for error in [cut_error.to_string(), plan_error.to_string()] {
            assert!(error.contains("runtime filter Aggregate TopN producer target does not match its exact group key"), "{error}");
        }
    }
}

#[test]
fn runtime_filter_grouped_parent_reuses_complete_type_state_and_work_proofs() {
    use crate::validation::{SemanticTraceWorkBudget, aggregate_topn_grouped_parent_matches};
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(true);
    let aggregate = &fragment.nodes()[&filter.producers[0].endpoint.node];
    let RuntimeFilterProducerTarget::AggregateTopNKey { topn, .. } = filter.producers[0].target
    else {
        unreachable!()
    };
    let grouped = &fragment.nodes()[&topn];
    let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
    let initial = budget.remaining;
    assert!(aggregate_topn_grouped_parent_matches(
        &fragment,
        aggregate,
        grouped,
        &mut budget
    ));
    let used = initial - budget.remaining;
    assert!(used > 0);
    let mut exact = SemanticTraceWorkBudget { remaining: used };
    assert!(aggregate_topn_grouped_parent_matches(
        &fragment, aggregate, grouped, &mut exact
    ));
    assert_eq!(exact.remaining, 0);
    assert!(
        !aggregate_topn_grouped_parent_matches(&fragment, aggregate, grouped, &mut exact),
        "same caller budget cannot reset for another producer"
    );
    let mut short = SemanticTraceWorkBudget {
        remaining: used - 1,
    };
    assert!(!aggregate_topn_grouped_parent_matches(
        &fragment, aggregate, grouped, &mut short
    ));
    let mut wrong_state = grouped.clone();
    let NodeKind::TopN {
        reduction: TopNReduction::GroupedStates { calls, .. },
        ..
    } = &mut wrong_state.kind
    else {
        unreachable!()
    };
    calls[0].binding.phase = AggregatePhase::Intermediate {
        sequence: AggregateSequenceId::new(999),
    };
    let mut wrong_parent = grouped.clone();
    wrong_parent.inputs = aggregate.inputs.clone();
    for invalid in [wrong_state, wrong_parent] {
        let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
        assert!(!aggregate_topn_grouped_parent_matches(
            &fragment,
            aggregate,
            &invalid,
            &mut budget
        ));
    }
    let NodeKind::Aggregate { group_by, .. } = &aggregate.kind else {
        unreachable!()
    };
    let mut parts = fragment.clone().into_parts();
    let definition = parts.values.get_mut(&group_by[0].1).unwrap();
    definition.ty = definition.ty.with_nullable(false).unwrap();
    let changed: Fragment = parts.into();
    let mut budget = SemanticTraceWorkBudget::new(&PlanLimits::FROZEN);
    assert!(
        !aggregate_topn_grouped_parent_matches(&changed, aggregate, grouped, &mut budget),
        "exact key nullability is not a physical layout guess"
    );
}

#[test]
fn runtime_filter_grouped_parent_observed_control_retains_every_first_refusal() {
    use novarocks_scalar_types::{
        CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    };
    use std::sync::Mutex;
    struct Control {
        trace: Mutex<Vec<u32>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            assert!(units <= novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            trace.push(units);
            if let Some((refuse_at, cause)) = self.refusal.clone()
                && at == refuse_at
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    let (fragment, filter) = grouped_runtime_filter_parent_fixture(false);
    let aggregate = &fragment.nodes()[&filter.producers[0].endpoint.node];
    let RuntimeFilterProducerTarget::AggregateTopNKey { topn, .. } = filter.producers[0].target
    else {
        unreachable!()
    };
    let grouped = &fragment.nodes()[&topn];
    let evaluate = |control: &Control| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let valid = crate::aggregate_topn_grouped_parent_matches_observed(
            &fragment, aggregate, grouped, &mut work,
        )?;
        work.finish()?;
        Ok::<_, CompileControlError>(valid)
    };
    let control = Control {
        trace: Mutex::default(),
        refusal: None,
    };
    assert_eq!(evaluate(&control), Ok(true));
    let trace = control.trace.into_inner().unwrap();
    assert!(trace.iter().any(|units| *units > 0));
    for at in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Mutex::default(),
                refusal: Some((at, cause.clone())),
            };
            assert_eq!(evaluate(&control), Err(cause));
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}
