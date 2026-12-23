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

use crate::testkit::scan::{FixtureControl, binding, int64, options, payload, public_schema};
use crate::testkit::units::PureUnitFixture;
use arrow_schema::DataType;
use novarocks_connector_types::*;
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_physical_plan::{FragmentPackage, NodeId, *};
use novarocks_scalar_types::EvaluationDemand;
use std::collections::BTreeMap;
use std::sync::Arc;

fn zero_port_root(
    builder: &mut FragmentBuilder,
    node: NodeId,
    ty: ValueType,
    kind: ExprKind,
) -> RootOrdinal {
    builder
        .scoped_value_root(node, ty, kind, RootScope::AllPorts)
        .unwrap()
}
fn seal_fixture_units(builder: &mut FragmentBuilder) {
    let nodes = builder
        .construction_nodes()
        .filter_map(|(&id, _)| builder.construction_unit(id).is_some().then_some(id))
        .collect::<Vec<_>>();
    for node in nodes {
        builder.finish_fixture_unit(node, &FixtureControl).unwrap();
    }
}
pub trait FixtureFinish {
    fn finish_fixture_definition(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors>;
    fn finish_fixture_structure(
        self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Fragment;
}
impl FixtureFinish for FragmentBuilder {
    fn finish_fixture_definition(
        mut self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Result<Fragment, ValidationErrors> {
        seal_fixture_units(&mut self);
        self.finish_definition(root, sink, dop, placement)
    }
    fn finish_fixture_structure(
        mut self,
        root: NodeId,
        sink: FragmentSink,
        dop: PipelineDopDomain,
        placement: StagePlacementPolicy,
    ) -> Fragment {
        seal_fixture_units(&mut self);
        self.finish_structure(
            root,
            sink,
            dop,
            PlanLimits::FROZEN,
            &FixtureControl,
            placement,
        )
        .unwrap()
    }
}

/// The scan fragment of every shape; it also hosts the join when the join
/// is not partitioned.
pub const PROBE: FragmentId = FragmentId::new(1);
pub const GATHER: FragmentId = FragmentId::new(2);
pub const BUILD: FragmentId = FragmentId::new(3);
/// The partitioned join fragment.
pub const EDGE: EdgeId = EdgeId::new(5);
pub const BUILD_EDGE: EdgeId = EdgeId::new(6);
pub const SCAN: NodeId = NodeId::new(10);
pub const BUILD_RECEIVER: NodeId = NodeId::new(12);
pub const JOIN: NodeId = NodeId::new(13);
pub const AGGREGATE: NodeId = NodeId::new(15);
pub const TOPN: NodeId = NodeId::new(16);
pub const RECEIVER: NodeId = NodeId::new(20);
pub const VALUES: NodeId = NodeId::new(30);
pub const FILTER: RuntimeFilterId = RuntimeFilterId::new(31);
const EQUALITY: RuntimeFilterEqualityWitnessId = RuntimeFilterEqualityWitnessId::new(41);
pub const WITNESS: RuntimeFilterWitnessId = RuntimeFilterWitnessId::new(51);

pub fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}

pub fn nullable_int64(nullable: bool) -> ValueType {
    ValueType::new(DataType::Int64, nullable)
}

pub fn hash(keys: &[ValueId]) -> Distribution {
    Distribution::Hash {
        keys: Box::from(keys),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([61; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([62; 32]).unwrap(),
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

pub fn properties(distribution: Distribution, multiplicity: RowMultiplicity) -> PhysicalProperties {
    PhysicalProperties {
        distribution,
        row_multiplicity: multiplicity,
        ordering: Box::default(),
    }
}

fn relation_payload() -> ConnectorReadRelationPayload {
    let binding = binding();
    ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(&binding, ConnectorCodecCategory::ReadTable, b"table"),
        payload(&binding, ConnectorCodecCategory::ReadView, b"view"),
    )
}

/// The first `width` connector columns `c0, c1`, read as `v0, v1`.
pub fn columns(width: usize) -> Vec<ConnectorColumnReference> {
    let binding = binding();
    [b"c0" as &'static [u8], b"c1"][..width]
        .iter()
        .map(|bytes| ConnectorColumnReference {
            column_payload: payload(&binding, ConnectorCodecCategory::ReadColumn, bytes),
        })
        .collect()
}

/// `SELECT v0, v1 FROM t`: one runtime-split read whose output is its two
/// connector columns.
pub fn add_scan(builder: &mut FragmentBuilder, distribution: Distribution) -> [ValueId; 2] {
    let [v0, v1] = add_scan_columns(builder, distribution, 2)[..] else {
        unreachable!("two connector columns")
    };
    [v0, v1]
}

/// One runtime-split read whose output is its first `width` connector columns.
pub fn add_scan_columns(
    builder: &mut FragmentBuilder,
    distribution: Distribution,
    width: usize,
) -> Vec<ValueId> {
    add_scan_typed(builder, distribution, &vec![int64(); width])
}

pub fn add_scan_typed(
    builder: &mut FragmentBuilder,
    distribution: Distribution,
    types: &[ValueType],
) -> Vec<ValueId> {
    add_scan_typed_at(
        builder,
        distribution,
        types,
        SCAN,
        ConnectorReadOccurrenceId::new(0),
    )
}

pub fn add_scan_typed_at(
    builder: &mut FragmentBuilder,
    distribution: Distribution,
    types: &[ValueType],
    node: NodeId,
    occurrence: ConnectorReadOccurrenceId,
) -> Vec<ValueId> {
    let columns = columns(types.len());
    let connector = columns
        .iter()
        .zip(types)
        .map(|(column, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::ConnectorField {
                        scan_node: node,
                        field: column.clone(),
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .add_scan(
            node,
            NodeKind::Scan {
                occurrence,
                relation: Box::new(Relation::Data(DataRelation {
                    read: ConnectorReadReference {
                        binding: binding(),
                        input_version: ExactInputVersion::try_new([9]).unwrap(),
                        relation: relation_payload(),
                    },

                    selection_digest: [7; 32],
                    schema: columns
                        .iter()
                        .zip(types)
                        .map(|(column, ty)| RelationField {
                            column: column.clone(),
                            ty: ty.clone(),
                        })
                        .collect(),
                    predicate_guarantees: Box::default(),
                    provided_properties: properties(distribution, RowMultiplicity::SingleCopy),
                })),
                connector_outputs: columns.iter().cloned().zip(connector.clone()).collect(),
                residuals: Box::default(),
            },
            connector.clone().into_boxed_slice(),
        )
        .unwrap();
    connector
}

/// The complete frozen read of the scan, whose dynamic filters name the
/// runtime filters its scan-source consumers read.
pub fn frozen_read(
    singleton: bool,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    frozen_read_columns(singleton, 2, dynamic_filters)
}

/// The frozen read of a scan of the first `width` connector columns.
pub fn frozen_read_columns(
    singleton: bool,
    width: usize,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    let schema = public_schema();
    frozen_read_typed(
        singleton,
        &vec![ConnectorValueType::BigInt; width],
        arrow_schema::Schema::new(schema.fields()[..width].to_vec()),
        dynamic_filters,
    )
}

pub fn frozen_read_typed(
    singleton: bool,
    types: &[ConnectorValueType],
    schema: arrow_schema::Schema,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    let values = schema
        .fields()
        .iter()
        .map(|field| ValueType::new(field.data_type().clone(), field.is_nullable()))
        .collect::<Vec<_>>()
        .into_boxed_slice();
    frozen_read_declared_typed(singleton, types, schema, values, dynamic_filters)
}

fn frozen_read_declared_typed(
    singleton: bool,
    types: &[ConnectorValueType],
    schema: arrow_schema::Schema,
    values: Box<[ValueType]>,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    let width = types.len();
    let draft = ConnectorReadRelationRecipeDraft::try_new(
        binding(),
        relation_payload(),
        columns(width)
            .iter()
            .map(|column| column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let scan = FrozenConnectorScan::try_new(
        draft,
        ["v0", "v1"][..width]
            .iter()
            .zip(types)
            .map(|(name, ty)| StaticScanAssignment::new(Arc::from(*name), *ty))
            .collect(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        dynamic_filters,
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(
            if singleton {
                ConnectorReadDistribution::Singleton
            } else {
                ConnectorReadDistribution::Unconstrained
            },
            vec![],
        )
        .unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap();
    let public = crate::testkit::scan::typed_public_schema_with_types(source, None, schema, values);
    FrozenConnectorRead::try_new(scan, public).unwrap()
}

/// `VALUES (7), (8), (20)` as the one-column build source of `edge`.
pub fn build_fragment(edge: EdgeId, nullable: bool) -> (Fragment, ValueId, ConstantPools) {
    let mut constants = ConstantPools::empty();
    let mut build = FragmentBuilder::new(BUILD);
    let column = build
        .add_value(
            nullable_int64(nullable),
            ValueOrigin::NodeOutput {
                node: VALUES,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let rows = [7, 8, 20]
        .map(|value| {
            Box::from([zero_port_root(
                &mut build,
                VALUES,
                nullable_int64(nullable),
                crate::testkit::constants::i64(
                    &mut constants,
                    &nullable_int64(nullable),
                    value,
                    options(None).constants,
                ),
            )])
        })
        .into_iter()
        .collect();
    build.add_values(VALUES, rows, Box::from([column])).unwrap();
    let fragment = build
        .finish_fixture_definition(
            VALUES,
            FragmentSink::Stream { edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    (fragment, column, constants)
}

pub fn receive(
    builder: &mut FragmentBuilder,
    node: NodeId,
    edge: EdgeId,
    sources: &[ValueId],
    ty: ValueType,
    distribution: impl Fn(&[ValueId]) -> Distribution,
    multiplicity: RowMultiplicity,
) -> Vec<ValueId> {
    let imports = sources
        .iter()
        .map(|&source_value| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::ExchangeImport { edge, source_value },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .add_exchange_source(
            node,
            edge,
            sources
                .iter()
                .copied()
                .zip(imports.iter().copied())
                .collect(),
            imports.clone().into_boxed_slice(),
            distribution(&imports),
            multiplicity,
        )
        .unwrap();
    imports
}

pub fn edge(
    id: EdgeId,
    from: (FragmentId, &[ValueId]),
    to: (FragmentId, NodeId, &[ValueId]),
    source: Distribution,
    destination: Distribution,
) -> Edge {
    let replicated = destination == Distribution::Broadcast;
    Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: from.0,
            projection: Box::from(from.1),
        },
        destination: EdgeDestination {
            fragment: to.0,
            node: to.1,
            receive_mapping: from.1.iter().copied().zip(to.2.iter().copied()).collect(),
        },
        partitioning: EdgePartitioning {
            source,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination,
            destination_multiplicity: if replicated {
                RowMultiplicity::Replicated
            } else {
                RowMultiplicity::SingleCopy
            },
            routing_only: Box::default(),
        },
    }
}

/// `JOIN ON probe = build` with the build on the right, publishing the probe
/// columns.
pub fn add_join(
    builder: &mut FragmentBuilder,
    probe: (NodeId, &[ValueId]),
    build: (NodeId, ValueId),
    distribution: JoinDistribution,
    null_safe: bool,
) {
    let key_type = |builder: &FragmentBuilder, value| builder.value(value).unwrap().ty.clone();
    let left_type = key_type(builder, probe.1[0]);
    let right_type = key_type(builder, build.1);
    let key = JoinKey {
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        left: builder
            .fixture_value_root(JOIN, left_type, ExprKind::input(probe.1[0]))
            .unwrap(),
        right: {
            let definition = builder
                .fixture_definition(JOIN, right_type, ExprKind::input(build.1))
                .unwrap();
            builder
                .fixture_occurrence(
                    JOIN,
                    definition,
                    EvaluationDemand::Value,
                    RootScope::Port(1),
                )
                .unwrap()
        },
        null_safe,
    };
    let probe_properties = builder.node_output_properties(probe.0).unwrap().clone();
    let build_properties = builder.node_output_properties(build.0).unwrap().clone();
    let output_distribution = probe_properties.distribution.clone();
    builder
        .add_join(
            JOIN,
            [probe.0, build.0],
            Box::from([probe_properties, build_properties]),
            Box::from(probe.1),
            output_distribution,
            NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                distribution,
                null_extended: Box::default(),
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([key]),
                    residual: None,
                },
            },
        )
        .unwrap();
}

/// The single-producer coverage each join mode requires.
fn coverage(distribution: JoinDistribution) -> RuntimeFilterCoverage {
    match distribution {
        JoinDistribution::BroadcastBuild => RuntimeFilterCoverage {
            nodes: Box::from([
                RuntimeFilterCoverageNode::Witness(WITNESS),
                RuntimeFilterCoverageNode::AnyOf {
                    children: Box::from([0]),
                },
            ]),
            root: 1,
        },
        JoinDistribution::Partitioned => RuntimeFilterCoverage {
            nodes: Box::from([
                RuntimeFilterCoverageNode::Witness(WITNESS),
                RuntimeFilterCoverageNode::AllOf {
                    children: Box::from([0]),
                },
            ]),
            root: 1,
        },
        JoinDistribution::Colocated | JoinDistribution::Singleton => RuntimeFilterCoverage {
            nodes: Box::from([RuntimeFilterCoverageNode::Witness(WITNESS)]),
            root: 0,
        },
    }
}

/// Which consumer the join's filter has.
#[derive(Clone, Copy, PartialEq)]
pub enum Consumer {
    /// A blocking scan-source consumer of the probe scan's `v0`.
    BlockingScan,
    /// The same scan consumer under a non-blocking activation.
    LiveScan,
    StartUnfilteredScan,
    /// A blocking consumer of the join's own probe key.
    ProbeKey,
    StartUnfilteredProbe,
    LiveProbe,
    RowStartUnfilteredScan,
}

#[derive(Clone, Copy)]
pub struct Rf {
    pub null_safe: bool,
    pub consumer: Consumer,
    /// An ordered-hull domain instead of a membership domain.
    pub ordered: bool,
}
impl Rf {
    pub const fn blocking() -> Self {
        Self {
            null_safe: false,
            consumer: Consumer::BlockingScan,
            ordered: false,
        }
    }
    const fn scan_consumer(self) -> bool {
        !matches!(
            self.consumer,
            Consumer::ProbeKey | Consumer::StartUnfilteredProbe | Consumer::LiveProbe
        )
    }
}

/// The filter of the build-key producer at `JOIN` in `producer_fragment`
/// and its one consumer, built from the build-side equality witness.
pub fn join_filter(
    rf: Rf,
    distribution: JoinDistribution,
    producer_fragment: FragmentId,
    build_value: ValueId,
    progress: RuntimeFilterProducerProgress,
    consumer_fragment: FragmentId,
    consumer_value: ValueId,
) -> RuntimeFilter {
    let late_apply = LateApplyGranularity::Batch;
    let consumer = match rf.consumer {
        Consumer::ProbeKey | Consumer::StartUnfilteredProbe | Consumer::LiveProbe => {
            RuntimeFilterConsumer {
                endpoint: RuntimeFilterEndpoint {
                    fragment: producer_fragment,
                    node: JOIN,
                    values: Box::from([consumer_value]),
                },
                apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
                capabilities: Box::default(),
                activation: match rf.consumer {
                    Consumer::StartUnfilteredProbe => {
                        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                            late_apply,
                        }
                    }
                    Consumer::LiveProbe => {
                        RuntimeFilterConsumerActivation::NonBlockingLive { late_apply }
                    }
                    _ => RuntimeFilterConsumerActivation::BlockingSnapshot,
                },
                target: RuntimeFilterConsumerTarget::JoinProbeKey { equality: EQUALITY },
            }
        }
        other => RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: consumer_fragment,
                node: SCAN,
                values: Box::from([consumer_value]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::default(),
            activation: match other {
                Consumer::LiveScan => {
                    RuntimeFilterConsumerActivation::NonBlockingLive { late_apply }
                }
                Consumer::StartUnfilteredScan => {
                    RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete { late_apply }
                }
                Consumer::RowStartUnfilteredScan => {
                    RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                        late_apply: LateApplyGranularity::Row,
                    }
                }
                _ => RuntimeFilterConsumerActivation::BlockingSnapshot,
            },
            target: RuntimeFilterConsumerTarget::ScanField { equality: EQUALITY },
        },
    };
    let (domain, reduction, contributions, completion, capabilities, coverage) = if rf.ordered {
        let all_of = coverage(JoinDistribution::Partitioned);
        (
            RuntimeFilterDomain::Ordered {
                key: RuntimeFilterOrderKey {
                    ty: int64(),
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::Last,
                },
                inclusive: true,
                comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
            },
            RuntimeFilterReduction::UnionOrderedHull,
            [
                RuntimeFilterContributionKind::FinalOrderedHullShard,
                RuntimeFilterContributionKind::ProducerClosed,
            ],
            RuntimeFilterCompletion::FencedCommittedDomain,
            [
                RuntimeFilterArtifactCapability::OrderedRange,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ],
            all_of,
        )
    } else {
        (
            RuntimeFilterDomain::Membership {
                ty: nullable_int64(rf.null_safe),
                null_semantics: if rf.null_safe {
                    RuntimeFilterNullSemantics::NullSafeEqual
                } else {
                    RuntimeFilterNullSemantics::NeverMatches
                },
            },
            RuntimeFilterReduction::SetUnion,
            [
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ],
            RuntimeFilterCompletion::ProducerClosed,
            [
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ],
            coverage(distribution),
        )
    };
    let mut consumer = consumer;
    consumer.capabilities = Box::from(capabilities);
    RuntimeFilter {
        id: FILTER,
        kind: if rf.ordered {
            RuntimeFilterKind::MinMax
        } else {
            RuntimeFilterKind::InList
        },
        domain,
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction,
        availability_coverage: coverage.clone(),
        terminal_coverage: coverage,
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: EQUALITY,
            fragment: producer_fragment,
            join: JOIN,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness: WITNESS,
            endpoint: RuntimeFilterEndpoint {
                fragment: producer_fragment,
                node: JOIN,
                values: Box::from([build_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from(contributions),
            completion,
            progress,
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality: EQUALITY },
        }]),
        consumers: Box::from([consumer]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    }
}

/// Extract every fragment package of `plan` whose one scan reads `read`.
pub fn packages(
    plan: &PhysicalPlan,
    read: Option<FrozenConnectorRead>,
) -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    let scans = read
        .map(|read| BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]))
        .unwrap_or_default();
    packages_with_reads(plan, scans)
}

pub fn packages_with_reads(
    plan: &PhysicalPlan,
    scans: BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>,
) -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        admissions.insert(id, crate::testkit::ADMISSION);
    }
    extract_fragment_packages(plan, &scans, &BTreeMap::new(), &admissions, &FixtureControl)
        .unwrap_or_else(|error| panic!("runtime-filter packages extract: {error:?}"))
        .into_iter()
        .map(|(id, package)| (id, Arc::new(package)))
        .collect()
}

pub fn dynamic_filter() -> StaticScanDynamicFilter {
    StaticScanDynamicFilter::new(FILTER.get(), Arc::from("v0"))
}

/// `SELECT v0, v1 FROM t JOIN broadcast(VALUES (7), (8), (20)) ON v0 = c0`
/// in one fragment that streams to a gather. The join produces the filter
/// and, unless `rf` names another consumer, its probe scan consumes it.
pub fn broadcast(rf: Rf) -> Arc<FragmentPackage> {
    let mut builder = FragmentBuilder::new(PROBE);
    let scan = add_scan(&mut builder, Distribution::Unconstrained);
    let (build, build_column, constants) = build_fragment(BUILD_EDGE, rf.null_safe);
    let imported = receive(
        &mut builder,
        BUILD_RECEIVER,
        BUILD_EDGE,
        &[build_column],
        nullable_int64(rf.null_safe),
        |_| Distribution::Broadcast,
        RowMultiplicity::Replicated,
    )[0];
    add_join(
        &mut builder,
        (SCAN, &scan),
        (BUILD_RECEIVER, imported),
        JoinDistribution::BroadcastBuild,
        rf.null_safe,
    );
    builder.attach_runtime_filter(FILTER).unwrap();
    let probe = builder
        .finish_fixture_definition(
            JOIN,
            FragmentSink::Stream { edge: EDGE },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut gather = FragmentBuilder::new(GATHER);
    let received = receive(
        &mut gather,
        RECEIVER,
        EDGE,
        &scan,
        int64(),
        |_| Distribution::Singleton,
        RowMultiplicity::SingleCopy,
    );
    let gather = gather
        .finish_fixture_definition(
            RECEIVER,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(probe).unwrap();
    plan.add_fragment(gather).unwrap();
    plan.add_fragment(build).unwrap();
    plan.add_edge(edge(
        BUILD_EDGE,
        (BUILD, &[build_column]),
        (PROBE, BUILD_RECEIVER, &[imported]),
        Distribution::Broadcast,
        Distribution::Broadcast,
    ))
    .unwrap();
    plan.add_edge(edge(
        EDGE,
        (PROBE, &scan),
        (GATHER, RECEIVER, &received),
        Distribution::Singleton,
        Distribution::Singleton,
    ))
    .unwrap();
    plan.set_result_port(result_port(GATHER, RECEIVER, &received))
        .unwrap();
    plan.add_runtime_filter(join_filter(
        rf,
        JoinDistribution::BroadcastBuild,
        PROBE,
        imported,
        RuntimeFilterProducerProgress {
            build_edges: Box::from([BUILD_EDGE]),
            non_build_edges: Box::default(),
        },
        PROBE,
        scan[0],
    ))
    .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the broadcast runtime-filter plan validates: {error:?}"));
    let dynamic = if rf.scan_consumer() {
        vec![dynamic_filter()]
    } else {
        vec![]
    };
    packages(&plan, Some(frozen_read(false, dynamic)))
        .remove(&PROBE)
        .unwrap()
}

pub fn result_port(fragment: FragmentId, node: NodeId, output: &[ValueId]) -> ResultPort {
    ResultPort {
        fragment,
        output: OutputPort {
            node,
            columns: Box::from(output),
        },
        fields: output
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("c{ordinal}").into(),
                alias: None,
                value: *value,
                ty: int64(),
            })
            .collect(),
    }
}

/// `t` hash-partitioned on `v0` and `VALUES (7), (8), (20)` hash-partitioned
/// on `c0` into a partitioned join fragment that publishes the result. The
/// join fragment produces the filter; the scan fragment consumes it through
/// its selected scan endpoint.
/// `SELECT v0 FROM t GROUP BY v0 ORDER BY v0 LIMIT 5` whose aggregate
/// produces an ordered bound its scan consumes.
pub fn ordered_filter(
    fragment: FragmentId,
    aggregate: NodeId,
    scan: NodeId,
    topn: NodeId,
    phase: TopNPhase,
    value: ValueId,
    ty: ValueType,
    direction: SortDirection,
    null_ordering: NullOrdering,
    limit: u64,
) -> RuntimeFilter {
    let bound = RuntimeFilterCoverage {
        nodes: Box::from([
            RuntimeFilterCoverageNode::Witness(WITNESS),
            RuntimeFilterCoverageNode::AllOf {
                children: Box::from([0]),
            },
        ]),
        root: 1,
    };
    RuntimeFilter {
        id: FILTER,
        kind: RuntimeFilterKind::MinMax,
        domain: RuntimeFilterDomain::Ordered {
            key: RuntimeFilterOrderKey {
                ty,
                direction,
                null_ordering,
            },
            inclusive: true,
            comparator: novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        lifecycle: RuntimeFilterLifecycle::MonotonicUpdates,
        reduction: RuntimeFilterReduction::TightenOrderedBound,
        availability_coverage: bound.clone(),
        terminal_coverage: bound,
        equality_witnesses: Box::default(),
        producers: Box::from([RuntimeFilterProducer {
            witness: WITNESS,
            endpoint: RuntimeFilterEndpoint {
                fragment,
                node: aggregate,
                values: Box::from([value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::OrderedBoundUpdate,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::AggregateTopNKey {
                group_key_ordinal: 0,
                topn,
                phase,
                order_key_ordinal: 0,
                limit,
                offset: 0,
                direction,
                null_ordering,
            },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment,
                node: scan,
                values: Box::from([value]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([RuntimeFilterArtifactCapability::OrderedRange]),
            activation: RuntimeFilterConsumerActivation::NonBlockingLive {
                late_apply: LateApplyGranularity::Batch,
            },
            target: RuntimeFilterConsumerTarget::AggregateTopNScanField { producer: WITNESS },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    }
}

pub fn aggregate_topn() -> Arc<FragmentPackage> {
    aggregate_topn_typed(int64(), int64())
}

pub fn aggregate_topn_typed(ty: ValueType, domain: ValueType) -> Arc<FragmentPackage> {
    try_aggregate_topn_typed(ty, domain)
        .unwrap_or_else(|error| panic!("the aggregate TopN filter plan validates: {error:?}"))
}

pub fn try_aggregate_topn_typed(
    ty: ValueType,
    domain: ValueType,
) -> Result<Arc<FragmentPackage>, novarocks_physical_plan::PlanConstructionError> {
    let mut builder = FragmentBuilder::new(PROBE);
    let scan = add_scan_typed(
        &mut builder,
        Distribution::Singleton,
        std::slice::from_ref(&ty),
    );
    // The group key republishes the scan value itself.
    let grouped = scan[0];
    let group_key = builder
        .fixture_value_root(AGGREGATE, ty.clone(), ExprKind::input(grouped))
        .unwrap();
    builder
        .add_row_consuming(
            AGGREGATE,
            Box::from([SCAN]),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            Box::from([grouped]),
            NodeKind::Aggregate {
                group_by: Box::from([(group_key, grouped)]),
                calls: Box::default(),
                grouping: AggregateGrouping::Complete,
            },
        )
        .unwrap();
    let order_key = builder
        .fixture_value_root(TOPN, ty.clone(), ExprKind::input(grouped))
        .unwrap();
    builder
        .add_top_n(
            TOPN,
            AGGREGATE,
            Box::from([SortExpr {
                expr: order_key,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]),
            5,
            0,
            TopNPhase::Single,
        )
        .unwrap();
    builder.attach_runtime_filter(FILTER).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            TOPN,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut result = result_port(PROBE, TOPN, &[grouped]);
    result.fields[0].ty = ty.clone();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(result).unwrap();
    plan.add_runtime_filter(ordered_filter(
        PROBE,
        AGGREGATE,
        SCAN,
        TOPN,
        TopNPhase::Single,
        scan[0],
        domain,
        SortDirection::Ascending,
        NullOrdering::Last,
        5,
    ))
    .unwrap();
    let plan = plan.finish_observed(&FixtureControl)?;
    let read = frozen_read_declared_typed(
        true,
        &[connector_type_for_value_type(&ty).unwrap()],
        arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "v0",
            ty.data_type().clone(),
            ty.nullable(),
        )]),
        Box::from([ty]),
        vec![dynamic_filter()],
    );
    Ok(packages(&plan, Some(read)).remove(&PROBE).unwrap())
}

pub const JOINER: FragmentId = FragmentId::new(4);
pub const PROBE_EDGE: EdgeId = EdgeId::new(7);
const PROBE_RECEIVER: NodeId = NodeId::new(14);

/// A scan and a literal build stream into one partitioned join. Its
/// runtime filter travels from the join back to the scan.
pub fn partitioned_packages() -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    let mut builder = FragmentBuilder::new(PROBE);
    let scan = add_scan(&mut builder, Distribution::Unconstrained);
    builder.attach_runtime_filter(FILTER).unwrap();
    let probe = builder
        .finish_fixture_definition(
            SCAN,
            FragmentSink::Stream { edge: PROBE_EDGE },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let (build, build_column, constants) = build_fragment(BUILD_EDGE, false);

    let mut joiner = FragmentBuilder::new(JOINER);
    let probe_columns = receive(
        &mut joiner,
        PROBE_RECEIVER,
        PROBE_EDGE,
        &scan,
        int64(),
        |imports| hash(&imports[..1]),
        RowMultiplicity::SingleCopy,
    );
    let build_columns = receive(
        &mut joiner,
        BUILD_RECEIVER,
        BUILD_EDGE,
        &[build_column],
        int64(),
        |imports| hash(&imports[..1]),
        RowMultiplicity::SingleCopy,
    );
    add_join(
        &mut joiner,
        (PROBE_RECEIVER, &probe_columns),
        (BUILD_RECEIVER, build_columns[0]),
        JoinDistribution::Partitioned,
        false,
    );
    joiner.attach_runtime_filter(FILTER).unwrap();
    let joiner = joiner
        .finish_fixture_definition(
            JOIN,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([7; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(probe).unwrap();
    plan.add_fragment(build).unwrap();
    plan.add_fragment(joiner).unwrap();
    plan.add_edge(edge(
        PROBE_EDGE,
        (PROBE, &scan),
        (JOINER, PROBE_RECEIVER, &probe_columns),
        hash(&scan[..1]),
        hash(&probe_columns[..1]),
    ))
    .unwrap();
    plan.add_edge(edge(
        BUILD_EDGE,
        (BUILD, &[build_column]),
        (JOINER, BUILD_RECEIVER, &build_columns),
        hash(&[build_column]),
        hash(&build_columns),
    ))
    .unwrap();
    plan.set_result_port(result_port(JOINER, JOIN, &probe_columns))
        .unwrap();
    plan.add_runtime_filter(join_filter(
        Rf::blocking(),
        JoinDistribution::Partitioned,
        JOINER,
        build_columns[0],
        RuntimeFilterProducerProgress {
            build_edges: Box::from([BUILD_EDGE]),
            non_build_edges: Box::from([PROBE_EDGE]),
        },
        PROBE,
        scan[0],
    ))
    .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the partitioned runtime-filter plan validates: {error:?}"));
    packages(&plan, Some(frozen_read(false, vec![dynamic_filter()])))
}
