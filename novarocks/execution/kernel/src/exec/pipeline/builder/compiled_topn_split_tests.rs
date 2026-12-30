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

//! Row-count TopN and unordered LIMIT splits run end to end through compiled programs
//! only. A Values fragment hashes its rows to two Partial TopN instances, each
//! running two drivers; each instance keeps its own top `limit + offset` rows
//! and an ordered gather (or a strict Final TopN) merges the prefixes and
//! publishes the frozen window. The whole three-fragment plan is validated, so
//! the two phases retain their own local windows.
//!
//! The frames travel unmodified through the real compiled stream sinks and
//! positional receivers, which present each receiver's frozen fields.
//!
//! The oracle is an independent stable Rust sort. Equal keys may resolve to
//! different rows than a one-stage stable sort, because each partial instance
//! breaks its own ties, so a window is checked by its exact key sequence and
//! by drawing every key group from the input rows with that key: exactly that
//! group whenever the window covers the whole group.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    KernelAbiVersion, LimitScope, LocalExchangeAction, LocalProgram, ProgramNodeKind,
};
use novarocks_physical_plan::{
    Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
    FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentSink, HashDefinition,
    HashPartitionScheme, LimitPhase, LimitSequenceId, NodeId, NullOrdering, PartitionCountDomain,
    PartitionCountParameter, PartitionCountParameterId, PartitionSpaceId, PhysicalPlan,
    PipelineDopDomain, PlanVersionId, PropertyProofProjectionLimits, ResultField, ResultPort,
    RowMultiplicity, SortDirection, SortExpr, TopNPhase, ValueId, ValueOrigin,
    extract_fragment_packages,
};
use novarocks_scalar_types::EvaluationDemand;

use super::aggregate_fixture::{PreparedUnitRecording, register};
use super::family_fixture::{FixtureControl, cell, constant_policy, int64, values};
use crate::exec::chunk::Chunk;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::ExchangeBindings;
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::endpoint::{RuntimeEndpoint, TaskDestination};
use crate::runtime::task::instance::TaskSinkAssignment;
use crate::runtime::task::io::exchange::test_support::{Fixture, UnitLoopback};
use crate::runtime::task::io::{ExchangeFrameTransmitter, NoopTaskEventSink};
use crate::runtime::task::sink::materialize_compiled_sink;

const SOURCE: FragmentId = FragmentId::new(1);
const PARTIAL: FragmentId = FragmentId::new(2);
const FINAL: FragmentId = FragmentId::new(3);
const HASH_EDGE: EdgeId = EdgeId::new(5);
const GATHER_EDGE: EdgeId = EdgeId::new(6);
/// Drivers of each partial instance before its local reduction.
const PARTIAL_DOP: usize = 2;

const SOURCE_FINST: UniqueId = UniqueId::new(0x81, 0x01);
const PARTIAL_FINSTS: [UniqueId; 2] = [UniqueId::new(0x82, 0x01), UniqueId::new(0x82, 0x02)];
const FINAL_FINST: UniqueId = UniqueId::new(0x83, 0x01);

/// One literal row `(a, b)`: `a` has NULLs and ties, `b` is unique, so `b`
/// alone identifies a row.
type Row = (Option<i64>, i64);

const ROWS: [Row; 16] = [
    (Some(5), 1),
    (None, 2),
    (Some(3), 3),
    (Some(5), 4),
    (Some(-1), 5),
    (Some(3), 6),
    (None, 7),
    (Some(8), 8),
    (Some(5), 9),
    (Some(0), 10),
    (Some(3), 11),
    (None, 12),
    (Some(8), 13),
    (Some(2), 14),
    (Some(5), 15),
    (Some(-7), 16),
];

#[derive(Clone, Copy, Debug)]
struct Key {
    /// 0 reads `a`, 1 reads `b`.
    column: usize,
    ascending: bool,
    nulls_first: bool,
}

const A_DESC_NULLS_FIRST: Key = Key {
    column: 0,
    ascending: false,
    nulls_first: true,
};
const A_ASC_NULLS_LAST: Key = Key {
    column: 0,
    ascending: true,
    nulls_first: false,
};
const A_ASC_NULLS_FIRST: Key = Key {
    column: 0,
    ascending: true,
    nulls_first: true,
};
const B_DESC: Key = Key {
    column: 1,
    ascending: false,
    nulls_first: false,
};

fn pick(row: &Row, key: Key) -> Option<i64> {
    if key.column == 0 { row.0 } else { Some(row.1) }
}

fn compare(left: Option<i64>, right: Option<i64>, key: Key) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) if key.nulls_first => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) if key.nulls_first => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(l), Some(r)) if key.ascending => l.cmp(&r),
        (Some(l), Some(r)) => r.cmp(&l),
    }
}

fn key_of(row: &Row, keys: &[Key]) -> Vec<Option<i64>> {
    keys.iter().map(|key| pick(row, *key)).collect()
}

/// Independent stable sort of `rows` by `keys`, then `[offset, offset+limit)`.
fn oracle(rows: &[Row], keys: &[Key], limit: usize, offset: usize) -> Vec<Row> {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|left, right| {
        keys.iter()
            .map(|key| compare(pick(left, *key), pick(right, *key), *key))
            .find(|ordering| *ordering != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    });
    sorted.into_iter().skip(offset).take(limit).collect()
}

/// `actual` is exactly a `[offset, offset+limit)` window of `input` under
/// `keys`: the oracle's key sequence, in order, drawn from distinct input rows
/// with those keys, and every key group the window covers whole is that group.
fn assert_window(actual: &[Row], input: &[Row], keys: &[Key], limit: usize, offset: usize) {
    let expected = oracle(input, keys, limit, offset);
    assert_eq!(
        actual
            .iter()
            .map(|row| key_of(row, keys))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|row| key_of(row, keys))
            .collect::<Vec<_>>(),
        "window key sequence: actual {actual:?}, oracle {expected:?}"
    );
    let input_rows = input.iter().copied().collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    for row in actual {
        assert!(input_rows.contains(row), "row {row:?} is not an input row");
        assert!(seen.insert(row.1), "row {row:?} is emitted twice");
    }
    let mut groups = BTreeMap::<Vec<Option<i64>>, usize>::new();
    for row in &expected {
        *groups.entry(key_of(row, keys)).or_default() += 1;
    }
    for (group, count) in groups {
        let whole = input
            .iter()
            .filter(|row| key_of(row, keys) == group)
            .copied()
            .collect::<BTreeSet<_>>();
        if whole.len() == count {
            let kept = actual
                .iter()
                .filter(|row| key_of(row, keys) == group)
                .copied()
                .collect::<BTreeSet<_>>();
            assert_eq!(kept, whole, "a covered tie group {group:?} is kept whole");
        }
    }
}

fn sort_exprs(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    node: NodeId,
    columns: [ValueId; 2],
    keys: &[Key],
) -> Box<[SortExpr]> {
    keys.iter()
        .map(|key| SortExpr {
            expr: builder
                .unit(node)
                .unwrap()
                .add(
                    None,
                    int64(key.column == 0),
                    ExprKind::input(columns[key.column]),
                )
                .and_then(|definition| {
                    builder.unit(node).unwrap().root(
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )
                })
                .unwrap(),
            direction: if key.ascending {
                SortDirection::Ascending
            } else {
                SortDirection::Descending
            },
            null_ordering: if key.nulls_first {
                NullOrdering::First
            } else {
                NullOrdering::Last
            },
        })
        .collect()
}

fn dop(max: u32) -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max,
        requires_power_of_two: false,
    }
}

/// A exchange hash scheme over `b` alone.
fn hash(key: ValueId) -> Distribution {
    Distribution::Hash {
        keys: Box::from([key]),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([51; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([52; 32]).unwrap(),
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

fn merge_keys(keys: &[Key], columns: [ValueId; 2]) -> Box<[novarocks_physical_plan::OrderingKey]> {
    keys.iter()
        .map(|key| novarocks_physical_plan::OrderingKey {
            value: columns[key.column],
            direction: if key.ascending {
                SortDirection::Ascending
            } else {
                SortDirection::Descending
            },
            null_ordering: if key.nulls_first {
                NullOrdering::First
            } else {
                NullOrdering::Last
            },
        })
        .collect()
}

/// Imports `(a, b)` of `edge` into `builder` as an ExchangeSource at `node`.
fn receive(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    node: NodeId,
    edge: EdgeId,
    sources: [ValueId; 2],
    distribution: impl Fn([ValueId; 2]) -> Distribution,
    order: &[Key],
) -> [ValueId; 2] {
    let imports = [0, 1].map(|column| {
        builder
            .add_value(
                int64(column == 0),
                ValueOrigin::ExchangeImport {
                    edge,
                    source_value: sources[column],
                },
            )
            .unwrap()
    });
    builder
        .add_exchange_source_with_ordering(
            node,
            edge,
            Box::from([(sources[0], imports[0]), (sources[1], imports[1])]),
            Box::from(imports),
            distribution(imports),
            RowMultiplicity::SingleCopy,
            merge_keys(order, imports),
        )
        .unwrap();
    imports
}

fn edge(
    id: EdgeId,
    from: (FragmentId, [ValueId; 2]),
    to: (FragmentId, NodeId, [ValueId; 2]),
    source: Distribution,
    destination: Distribution,
) -> Edge {
    Edge {
        merge_keys: None,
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
            receive_mapping: Box::from([(from.1[0], to.2[0]), (from.1[1], to.2[1])]),
        },
        partitioning: EdgePartitioning {
            source,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    }
}

/// `Values(a, b) -> Stream(Hash[b])` | `ExchangeSource -> Partial ->
/// Stream(Gather)` | `ExchangeSource -> Final -> Result`.
fn plan(
    keys: Option<&[Key]>,
    limit: u64,
    offset: u64,
    filtered: bool,
    strict: bool,
) -> PhysicalPlan {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let mut source = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = source.reserve_node_id().unwrap();
    let rows = ROWS
        .iter()
        .map(|(a, b)| vec![cell(*a), cell(Some(*b))])
        .collect::<Vec<_>>();
    let columns = values(
        &mut source,
        values_node,
        &[int64(true), int64(false)],
        &rows,
    );
    let columns = [columns[0], columns[1]];
    super::family_fixture::seal_no_call_units(&mut source);
    let source = source
        .finish_definition(
            values_node,
            FragmentSink::Stream { edge: HASH_EDGE },
            dop(1),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut partial =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            PARTIAL,
            &fixture_sources,
        );
    let partial_receiver = partial.reserve_node_id().unwrap();
    let partial_columns = receive(
        &mut partial,
        partial_receiver,
        HASH_EDGE,
        columns,
        |c| hash(c[1]),
        &[],
    );
    let imported = partial_columns;
    let (partial_input, partial_columns) = if filtered {
        use super::family_fixture::{boolean, constant_sources};
        let filter = partial.reserve_node_id().unwrap();
        let truth = partial.constant(filter, boolean(false), constant_sources::boolean(true));
        let predicate = partial
            .unit(filter)
            .unwrap()
            .root(truth, EvaluationDemand::TruthOnly, RootScope::Port(0))
            .unwrap();
        partial
            .add_filter(filter, partial_receiver, Box::from([predicate]))
            .unwrap();
        let project = partial.reserve_node_id().unwrap();
        let expressions = [0, 1].map(|i| {
            let ty = int64(i == 0);
            let unit = partial.unit(project).unwrap();
            let input = unit
                .add(None, ty.clone(), ExprKind::input(imported[i]))
                .unwrap();
            let root = unit
                .root(input, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let value = partial
                .add_value(
                    ty,
                    ValueOrigin::Expr {
                        node: project,
                        root,
                    },
                )
                .unwrap();
            (root, value)
        });
        let output = expressions.map(|(_, id)| id);
        partial
            .add_project(project, filter, Box::from(expressions), Box::from(output))
            .unwrap();
        (project, output)
    } else {
        (partial_receiver, imported)
    };
    let partial_root = partial.reserve_node_id().unwrap();
    // A partial carries the whole final window as its row budget, no offset.
    match keys {
        Some(keys) => {
            let order = sort_exprs(&mut partial, partial_root, partial_columns, keys);
            partial
                .add_top_n(
                    partial_root,
                    partial_receiver,
                    order,
                    limit + offset,
                    0,
                    TopNPhase::Partial,
                )
                .unwrap();
        }
        None => partial
            .add_limit(
                partial_root,
                partial_input,
                Some(limit + offset),
                0,
                LimitPhase::Partial {
                    sequence: LimitSequenceId::new(9),
                },
            )
            .unwrap(),
    }
    // An ordered sender hands over one stream, so its lanes merge first.
    let partial_root = match keys.filter(|_| !strict) {
        Some(order) => {
            let merged = partial.reserve_node_id().unwrap();
            let merge = novarocks_physical_plan::LocalExchange::MergeLanes {
                keys: merge_keys(order, partial_columns),
                limit: NonZeroU64::new(limit + offset),
            };
            partial
                .add_local_exchange(merged, partial_root, merge)
                .unwrap();
            merged
        }
        None => partial_root,
    };
    super::family_fixture::seal_no_call_units(&mut partial);
    let partial = partial
        .finish_definition(
            partial_root,
            FragmentSink::Stream { edge: GATHER_EDGE },
            dop(u32::try_from(PARTIAL_DOP).unwrap()),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut last = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        FINAL,
        &fixture_sources,
    );
    let final_receiver = last.reserve_node_id().unwrap();
    let merging = keys.filter(|_| !strict);
    let final_columns = receive(
        &mut last,
        final_receiver,
        GATHER_EDGE,
        partial_columns,
        |_| Distribution::Singleton,
        merging.unwrap_or_default(),
    );
    let final_root = last.reserve_node_id().unwrap();
    match keys {
        Some(_) if merging.is_some() => last
            .add_limit(
                final_root,
                final_receiver,
                Some(limit),
                offset,
                LimitPhase::OrderedFinal,
            )
            .unwrap(),
        Some(keys) => {
            let order = sort_exprs(&mut last, final_root, final_columns, keys);
            last.add_top_n(
                final_root,
                final_receiver,
                order,
                limit,
                offset,
                TopNPhase::Final,
            )
            .unwrap();
        }
        None => last
            .add_limit(
                final_root,
                final_receiver,
                Some(limit),
                offset,
                LimitPhase::Final {
                    sequence: LimitSequenceId::new(9),
                },
            )
            .unwrap(),
    }
    super::family_fixture::seal_no_call_units(&mut last);
    let last = last
        .finish_definition(
            final_root,
            FragmentSink::Result,
            dop(if keys.is_some() {
                1
            } else {
                PARTIAL_DOP as u32
            }),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let output = last.nodes()[&final_root].output.clone();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([83; 16]).unwrap(),
        &fixture_sources,
    );
    plan.add_fragment(source).unwrap();
    plan.add_fragment(partial).unwrap();
    plan.add_fragment(last).unwrap();
    plan.add_edge(edge(
        HASH_EDGE,
        (SOURCE, columns),
        (PARTIAL, partial_receiver, imported),
        hash(columns[1]),
        hash(imported[1]),
    ))
    .unwrap();
    let mut gather = edge(
        GATHER_EDGE,
        (PARTIAL, partial_columns),
        (FINAL, final_receiver, final_columns),
        Distribution::Singleton,
        Distribution::Singleton,
    );
    gather.merge_keys = merging.map(|order| novarocks_physical_plan::MergeKeys {
        source: merge_keys(order, partial_columns),
        destination: merge_keys(order, final_columns),
    });
    if strict {
        gather.delivery = novarocks_physical_plan::DeliveryRequirement::MustDrain;
    }
    plan.add_edge(gather).unwrap();
    plan.set_result_port(ResultPort {
        fragment: FINAL,
        output,
        fields: Box::from([
            ResultField {
                domain: crate::test_result_domain::result_value_domain(&int64(true)),
                name: "a".into(),
                alias: None,
                value: final_columns[0],
                ty: int64(true),
            },
            ResultField {
                domain: crate::test_result_domain::result_value_domain(&int64(false)),
                name: "b".into(),
                alias: None,
                value: final_columns[1],
                ty: int64(false),
            },
        ]),
    })
    .unwrap();
    plan.finish_observed(&crate::exec::operators::family_fixture::constant_sources::control())
        .unwrap_or_else(|error| panic!("the split plan validates: {error:?}"))
}

// Explicit small-fixture admission; these are test inputs, not defaults.
fn admission() -> FragmentPackageAdmission {
    FragmentPackageAdmission {
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

fn packages(plan: &PhysicalPlan) -> BTreeMap<FragmentId, FragmentPackage> {
    let admissions = plan
        .fragments()
        .keys()
        .map(|id| (*id, admission()))
        .collect::<BTreeMap<_, _>>();
    extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

fn compile(package: FragmentPackage, pipeline_dop: usize, result: bool) -> Arc<LocalProgram> {
    let functions = crate::test_catalogue::random();
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(package), &connectors, &FixtureControl).unwrap();
    let options = LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
        // Only a Result root has a frozen placement; a stream sink has none.
        root_sink_dop: result.then(|| NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: constant_policy(),
    };
    Arc::new(
        compile_fragment(validated, &functions, options, &FixtureControl)
            .unwrap_or_else(|error| panic!("split fragment compiles: {error}")),
    )
}

/// Delivers every encoded frame to the receive endpoint, as the data plane
/// does after its wire hop, and records the rows each frame carried between
/// each sender and destination instance.
struct RecordingTransmitter {
    unit: Arc<UnitLoopback>,
    rows: Mutex<
        BTreeMap<
            (
                novarocks_execution_types::TaskIdentity,
                novarocks_execution_types::TaskIdentity,
            ),
            Vec<Row>,
        >,
    >,
    recordings:
        Mutex<BTreeMap<(novarocks_execution_types::TaskIdentity, i32), Arc<PreparedUnitRecording>>>,
}

impl RecordingTransmitter {
    fn rows(
        &self,
        sender: novarocks_execution_types::TaskIdentity,
        destination: novarocks_execution_types::TaskIdentity,
    ) -> Vec<Row> {
        self.rows
            .lock()
            .unwrap()
            .get(&(sender, destination))
            .cloned()
            .unwrap_or_default()
    }
}

impl ExchangeFrameTransmitter for RecordingTransmitter {
    fn exchange_delivery_fits(
        &self,
        request: crate::runtime::task::io::exchange_unit::ExchangeDeliverySizing<'_>,
    ) -> bool {
        self.unit.exchange_delivery_fits(request)
    }
    fn exchange_backlog_fits(
        &self,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        backlog: &crate::runtime::task::io::exchange_unit::ExchangeBacklog,
    ) -> bool {
        self.unit.exchange_backlog_fits(stream, backlog)
    }

    fn deliver_unit(
        &self,
        frame: crate::runtime::task::io::exchange_unit::ExchangeUnitFrame,
        stop: novarocks_resource_api::stop::StopToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: crate::runtime::task::io::exchange_unit::ExchangeDeliveryCallback,
    ) {
        let key = (
            frame.receiver.stream.source().task(),
            frame.receiver.stream.destination_node().get(),
        );
        let recording = self
            .recordings
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .expect("sender installed its exact branch before Unit delivery");
        let carried = frame
            .receiver
            .units
            .iter()
            .flat_map(|unit| recording.chunks(&unit.payload))
            .flat_map(|chunk| rows_of(&chunk));
        self.rows
            .lock()
            .unwrap()
            .entry((
                frame.receiver.stream.source().task(),
                frame.receiver.stream.destination(),
            ))
            .or_default()
            .extend(carried);
        self.unit.deliver_unit(frame, stop, activity, done);
    }
    fn register_unit_demands(
        &self,
        destination: RuntimeEndpoint,
        entries: Vec<crate::runtime::task::io::exchange_unit::ExchangeDemandEntry>,
        stop: novarocks_resource_api::stop::StopToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: crate::runtime::task::io::exchange_unit::ExchangeDemandCallback,
    ) {
        self.unit
            .register_unit_demands(destination, entries, stop, activity, done)
    }
    fn watch_unit_facts(
        &self,
        destination: RuntimeEndpoint,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        wake: crate::runtime::task::io::exchange_unit::ExchangeGrantWake,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration,
        novarocks_failure_types::FailureFact,
    > {
        self.unit.watch_unit_facts(destination, stream, wake)
    }
    fn schedule_unit_retry(
        &self,
        delay: Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
    ) {
        self.unit.schedule_unit_retry(delay, activity, task)
    }
}

/// Rows of a chunk whose two columns are `(a, b)`.
fn rows_of(chunk: &Chunk) -> Vec<Row> {
    let column = |index: usize| {
        chunk
            .record_batch()
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 column")
            .clone()
    };
    let (a, b) = (column(0), column(1));
    (0..chunk.len())
        .map(|row| ((!a.is_null(row)).then(|| a.value(row)), b.value(row)))
        .collect()
}

fn start(
    fixture: &Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) -> crate::exec::pipeline::executor::RunningPipelineExecution {
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        bindings,
        Some((instance.high(), instance.low())),
        dop,
        fixture.state(instance),
        Arc::new(NoopTaskEventSink),
    )
    .expect("compiled split fragment prepares drivers")
    .start()
}
fn destination(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    instance: UniqueId,
    ordinal: u32,
    count: u32,
) -> TaskDestination {
    fixture.destination(instance, ordinal, count)
}

fn stream_sink(
    fixture: &Fixture,
    program: &Arc<LocalProgram>,
    instance: UniqueId,
    destinations: Vec<TaskDestination>,
    transmitter: &Arc<RecordingTransmitter>,
) -> Box<dyn OperatorFactory> {
    let (node, recording) = PreparedUnitRecording::new(program, fixture.creation(instance));
    assert!(
        transmitter
            .recordings
            .lock()
            .unwrap()
            .insert((fixture.task(instance), node), Arc::new(recording))
            .is_none(),
        "each source branch has one original recording declaration"
    );
    fixture
        .sink(
            program,
            &TaskSinkAssignment::StreamDestinations { destinations },
            instance,
            Arc::clone(transmitter) as Arc<dyn ExchangeFrameTransmitter>,
            None,
            None,
        )
        .expect("compiled stream sink")
}

/// What one split run observed.
struct SplitRun {
    /// Rows each partial instance received from the hash stream.
    partial_inputs: [Vec<Row>; 2],
    /// Rows each partial instance sent over the gather stream, in order.
    partial_outputs: [Vec<Row>; 2],
    /// The Final's published rows, in order.
    result: Vec<Row>,
}

fn run_split(keys: Option<&[Key]>, limit: u64, offset: u64) -> SplitRun {
    run_plan(keys, limit, offset, false, false)
}

pub(super) fn filtered_limit_stages() -> ([Vec<Row>; 2], [Vec<Row>; 2], Vec<Row>) {
    let run = run_plan(None, 2, 1, true, false);
    (run.partial_inputs, run.partial_outputs, run.result)
}

fn run_plan(
    keys: Option<&[Key]>,
    limit: u64,
    offset: u64,
    filtered: bool,
    strict: bool,
) -> SplitRun {
    let plan = plan(keys, limit, offset, filtered, strict);
    let mut packages = packages(&plan);
    let source = compile(packages.remove(&SOURCE).unwrap(), 1, false);
    let partial = compile(packages.remove(&PARTIAL).unwrap(), PARTIAL_DOP, false);
    let final_dop = if keys.is_some() { 1 } else { PARTIAL_DOP };
    let last = compile(packages.remove(&FINAL).unwrap(), final_dop, true);

    let window = usize::try_from(limit + offset).unwrap();
    let limit = usize::try_from(limit).unwrap();
    let offset = usize::try_from(offset).unwrap();
    for (program, bound, skipped, scope) in [
        (&partial, window, 0, LimitScope::PerInstance),
        (&last, limit, offset, LimitScope::WholeInput),
    ] {
        let graph = program.graph();
        let mut actual = graph.nodes()[graph.root().index()].kind();
        if let ProgramNodeKind::LocalExchange {
            input,
            action: LocalExchangeAction::MergeLanes { limit, .. },
        } = actual
        {
            assert_eq!(limit.map(NonZeroUsize::get), Some(bound));
            actual = graph.nodes()[input.index()].kind();
        }
        if keys.is_some() && scope == LimitScope::WholeInput && !strict {
            let ProgramNodeKind::Limit {
                limit: Some(k),
                offset: m,
                scope: LimitScope::OrderedFinal,
                input,
            } = actual
            else {
                panic!("expected ordered final limit: {actual:?}")
            };
            assert_eq!((*k, *m), (bound, skipped));
            assert_eq!(
                program.exchange_inputs()[input].order,
                novarocks_local_program::ExchangeInputOrder::MergeSorted
            );
            continue;
        }
        match (keys, actual) {
            (
                Some(_),
                ProgramNodeKind::Sort {
                    mode:
                        novarocks_local_program::LocalSortMode::RowsTopN {
                            limit,
                            offset,
                            with_ties: false,
                            ..
                        },
                    ..
                },
            ) => assert_eq!((*limit, *offset), (bound, skipped)),
            (
                None,
                ProgramNodeKind::Limit {
                    limit,
                    offset,
                    scope: actual_scope,
                    ..
                },
            ) => {
                assert_eq!(
                    (*limit, *offset, *actual_scope),
                    (Some(bound), skipped, scope)
                );
            }
            (_, other) => panic!("unexpected split root {other:?}"),
        }
    }
    assert_eq!(partial.graph().profile().pipeline_dop().get(), PARTIAL_DOP);

    let fixture = Fixture::new();
    let measured = fixture.measured_state(FINAL_FINST);
    let transmitter = Arc::new(RecordingTransmitter {
        unit: fixture.transport.clone(),
        rows: Mutex::default(),
        recordings: Mutex::default(),
    });
    let partial_bindings =
        PARTIAL_FINSTS.map(|instance| register(&fixture, &partial, instance, &[SOURCE_FINST]));
    // Both partial instances send to the one Final.
    let final_bindings = register(&fixture, &last, FINAL_FINST, &PARTIAL_FINSTS);

    if keys.is_none() {
        assert_limit_pipeline_dop(
            &partial,
            partial_bindings[0].clone(),
            PARTIAL_DOP as i32,
            None,
        );
        assert_limit_pipeline_dop(&last, final_bindings.clone(), 1, Some(1));
    }

    let sink = stream_sink(
        &fixture,
        &source,
        SOURCE_FINST,
        PARTIAL_FINSTS
            .iter()
            .map(|instance| destination(&fixture, *instance, 0, 1))
            .collect(),
        &transmitter,
    );
    start(
        &fixture,
        &source,
        sink,
        ExchangeBindings::default(),
        SOURCE_FINST,
    )
    .join()
    .unwrap();

    let output = ResultSinkBuffer::new();
    let sink = materialize_compiled_sink(
        &last,
        &TaskSinkAssignment::None,
        FINAL_FINST,
        crate::runtime::task::io::exchange::discard_exchange_transmitter(),
        Some(Box::new(ResultSinkFactory::new(output.clone()))),
        None,
        &fixture.runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .expect("compiled result sink");
    let receiver = final_bindings
        .get(final_bindings.node_ids().next().unwrap())
        .unwrap();
    let run_partial = |ordinal: usize| {
        let instance = PARTIAL_FINSTS[ordinal];
        let bindings = partial_bindings[ordinal].clone();
        let sink = stream_sink(
            &fixture,
            &partial,
            instance,
            vec![destination(
                &fixture,
                FINAL_FINST,
                u32::try_from(ordinal).unwrap(),
                u32::try_from(PARTIAL_FINSTS.len()).unwrap(),
            )],
            &transmitter,
        );
        start(&fixture, &partial, sink, bindings, instance)
            .join()
            .unwrap();
    };
    run_partial(0);
    if !strict {
        run_partial(1);
    }
    let running = start(&fixture, &last, sink, final_bindings, FINAL_FINST);
    if strict {
        // The second sender has delivered neither its data nor its End.
        assert!(receiver.is_open());
        assert!(running.conclusion().is_none());
        run_partial(1);
    }
    running.join().unwrap();
    if strict {
        // A source records consumption. Only Task cleanup closes the
        // retained endpoint which continues to answer retries until then.
        assert!(receiver.unconsumed_required_stream().is_none());
        let closes = receiver.stream_closes();
        assert_eq!(closes.len(), 2);
        assert!(closes.iter().all(|fact| matches!(
            fact.disposition,
            novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
        )));
        receiver.shut(crate::runtime::exchange::EndpointClose::Normal);
        assert!(receiver.is_normally_closed());
        assert_eq!(receiver.stream_closes(), closes);
    }
    if keys.is_some() && !strict {
        let control = measured.error_state();
        let counters = control.execution_measurements().unwrap();
        let (operators, truncated) = counters.operator_snapshot();
        assert!(!truncated);
        let mut sources = operators
            .iter()
            .filter(|s| s.operator().as_str() == "remoteSource");
        let source = sources
            .next()
            .expect("the receiver owns the fused measurement");
        assert!(sources.next().is_none());
        let receiver = last
            .exchange_inputs()
            .values()
            .next()
            .unwrap()
            .receiver_node;
        assert_eq!(source.plan_node_id(), receiver as i32);
        let metric = |name: &str| {
            source
                .counters()
                .iter()
                .find(|c| c.name().as_str() == name)
                .unwrap()
                .value() as u64
        };
        let merged = ROWS.len().min(window);
        let skipped = merged.min(offset);
        assert_eq!(counters.snapshot().processed_rows, Some(merged as u64));
        assert_eq!(
            counters.snapshot().internal_network_input_rows,
            Some(metric("receivedRows"))
        );
        assert_eq!(metric("mergedRows"), merged as u64);
        assert_eq!(metric("skippedRows"), skipped as u64);
        assert_eq!(source.output_rows(), Some((merged - skipped) as u64));
        assert!((merged as u64..=ROWS.len() as u64).contains(&metric("receivedRows")));
    }

    SplitRun {
        partial_inputs: PARTIAL_FINSTS
            .map(|instance| transmitter.rows(fixture.task(SOURCE_FINST), fixture.task(instance))),
        partial_outputs: PARTIAL_FINSTS
            .map(|instance| transmitter.rows(fixture.task(instance), fixture.task(FINAL_FINST))),
        result: output.take_chunks().iter().flat_map(rows_of).collect(),
    }
}

/// Runs the split and checks every observed stage against the oracle.
fn assert_split(keys: &[Key], limit: usize, offset: usize) -> SplitRun {
    let run = run_split(Some(keys), limit as u64, offset as u64);
    // The hash stream placed every row on exactly one partial instance, and
    // both instances hold rows, so the Final really merges two prefixes.
    let mut placed = run.partial_inputs.concat();
    placed.sort_by_key(|row| row.1);
    assert_eq!(placed, ROWS.to_vec());
    assert!(
        run.partial_inputs.iter().all(|rows| !rows.is_empty()),
        "both partial instances receive rows: {:?}",
        run.partial_inputs
    );
    // Each partial emits its own instance's top `limit + offset` rows as one
    // ordered stream, which is exactly what it declares.
    for (input, output) in run.partial_inputs.iter().zip(&run.partial_outputs) {
        assert_window(output, input, keys, limit + offset, 0);
    }
    // The Final publishes the frozen window of the whole relation.
    assert_window(&run.result, &ROWS, keys, limit, offset);
    run
}

fn assert_limit_pipeline_dop(
    program: &Arc<LocalProgram>,
    bindings: ExchangeBindings,
    limit_dop: i32,
    root_sink_dop: Option<i32>,
) {
    let pipeline_dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    let graph = super::build_compiled_pipeline_graph_for_test(
        program,
        bindings,
        crate::exec::pipeline::binding::ScanBindings::default(),
        crate::runtime::task::CompiledWriterBindings::default(),
        None,
        crate::exec::pipeline::dependency::DependencyManager::new(),
        pipeline_dop,
        root_sink_dop,
        crate::runtime::execution_runtime::test_execution_function_set(),
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    )
    .unwrap();
    let counting_pipelines: Vec<_> = graph
        .pipelines
        .iter()
        .filter(|pipeline| {
            pipeline
                .factories
                .iter()
                .any(|factory| factory.name().starts_with("LIMIT"))
        })
        .map(|pipeline| pipeline.dop)
        .collect();
    assert_eq!(counting_pipelines, [limit_dop]);
}

#[test]
fn split_limit_retains_input_drivers_and_counts_each_instance_independently() {
    let run = run_split(None, 2, 1);
    for (input, output) in run.partial_inputs.iter().zip(&run.partial_outputs) {
        // Both instances have enough input to spend their entire task-local budget.
        assert!(input.len() > 3);
        assert_eq!(output.len(), 3);
        assert!(output.iter().all(|row| input.contains(row)));
        assert_eq!(output.iter().collect::<BTreeSet<_>>().len(), output.len());
    }
    let sent = run.partial_outputs.concat();
    assert_eq!(run.result.len(), 2);
    assert!(run.result.iter().all(|row| sent.contains(row)));
    assert_ne!(run.result[0], run.result[1]);
}

#[test]
fn split_topn_with_ties_and_nulls_publishes_the_frozen_window_through_two_partials() {
    // `a DESC NULLS FIRST`: three NULLs, then two 8s, then four 5s. The
    // window [2, 5) takes one of the NULL rows and both 8s.
    let run = assert_split(&[A_DESC_NULLS_FIRST], 3, 2);
    assert_eq!(
        run.result.iter().map(|row| row.0).collect::<Vec<_>>(),
        [None, Some(8), Some(8)]
    );
    // The window [1, 6) cuts both the NULL and the 5s tie groups: any of
    // their rows are a correct answer, checked by key and membership.
    let run = assert_split(&[A_DESC_NULLS_FIRST], 5, 1);
    assert_eq!(
        run.result.iter().map(|row| row.0).collect::<Vec<_>>(),
        [None, None, Some(8), Some(8), Some(5)]
    );
}

#[test]
fn split_topn_with_a_total_order_matches_the_oracle_row_for_row() {
    // `b` breaks every `a` tie, so the window is a unique row sequence.
    let keys = [A_ASC_NULLS_LAST, B_DESC];
    let run = assert_split(&keys, 4, 1);
    assert_eq!(run.result, oracle(&ROWS, &keys, 4, 1));
    assert_eq!(
        run.result,
        [(Some(-1), 5), (Some(0), 10), (Some(2), 14), (Some(3), 11)]
    );
}

#[test]
fn split_topn_window_past_the_input_keeps_only_the_rows_that_exist() {
    // NULLS FIRST ascending: the last two rows are the two 8s.
    let run = assert_split(&[A_ASC_NULLS_FIRST], 4, 14);
    assert_eq!(
        run.result.iter().map(|row| row.0).collect::<Vec<_>>(),
        [Some(8), Some(8)]
    );
    // An offset beyond every row publishes nothing, though each partial
    // still forwards its whole instance input under the larger budget.
    let run = assert_split(&[A_ASC_NULLS_FIRST], 2, 20);
    assert!(run.result.is_empty());
    assert_eq!(
        run.partial_outputs.iter().map(Vec::len).sum::<usize>(),
        ROWS.len()
    );
}

#[test]
fn strict_split_keeps_the_final_sort_and_reads_both_streams() {
    let keys = [A_ASC_NULLS_LAST, B_DESC];
    for (k, m) in [(0, 1), (1, 0), (4, 1)] {
        let run = run_plan(Some(&keys), k, m, false, true);
        assert_eq!(run.result, oracle(&ROWS, &keys, k as usize, m as usize));
        for (input, output) in run.partial_inputs.iter().zip(&run.partial_outputs) {
            assert!(!output.is_empty());
            assert_window(output, input, &keys, (k + m) as usize, 0);
        }
    }
}
