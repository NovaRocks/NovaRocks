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

//! Compiled runtime filters: blocking and Batch live membership consumers at
//! compiled scan sources and join probe keys, and join build-key producers.
//!
//! These fixtures retain their compiled graph and append units with exact
//! input declarations for runtime-filter roots. The Task's runtime-filter
//! session is a test double that records what the operators ask of it.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::datatypes::DataType;
use novarocks_local_program::{
    BindingRequirement, BindingRequirements, CompiledProgramFacts, FilterConsumerActivation,
    FilterConsumerAtExpr, FilterLateApplyGranularity, FilterNullOrder, FilterNullSemantics,
    FilterOrderKey, FilterProducerAtExpr, FilterProducerKind, FilterReduction, FilterSortDirection,
    LocalOperatorId, LocalOperatorOrigin, LocalOperatorProvenance, LocalProgram, LocalProgramGraph,
    ProgramChannelLayoutRole, ProgramChannelSite, ProgramNode, ProgramNodeId, ProgramNodeKind,
    ProgramRootRef, ProgramUnitId, StaticFilterConsumer, StaticFilterContract,
    StaticFilterProducer,
};
use novarocks_physical_plan::{JoinKind, JoinSide};
use novarocks_spi::connector::ConnectorScalarValue;
use novarocks_type_contract::{
    CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};

use super::aggregate_fixture::result_sink;
use super::family_fixture::int64_rows;
use super::join_tests::{
    Family, LEFT_ROWS, Overflow, RIGHT_ROWS, Rows, SINGLE, SINGLE_FINST, Spec, compile, oracle,
    overflow_plan, packages, single_plan, sorted,
};
use crate::exec::chunk::Chunk;
use crate::exec::node::scan::ScanOp;
use crate::exec::operators::scan::StreamScanSourceFactory;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::executor::{
    PreparedPipelineExecution, prepare_compiled_program_pipeline_execution,
    prepare_compiled_program_pipeline_execution_with_profiler,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::runtime::query_options::QueryOptions;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::ExecutionResult;
use crate::runtime::task::io::{NoopTaskEventSink, TaskEvent, TaskEventSink};
use crate::runtime::task::scan::compiled_fixture::{
    FixtureScanOp, SCAN_NODE, rows, scan_chunk, scan_program,
};
use crate::runtime_filter as execution;
use novarocks_types::SlotId;

struct NoControl;
impl PureCompileControl for NoControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

/// Actual units and fragment facts added by one fixture author.
#[derive(Default)]
struct Additions {
    root: Option<ProgramNodeId>,
    units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
    requirements: Vec<BindingRequirement>,
    channels: Vec<(ProgramChannelSite, FunctionValueType)>,
    operators: Vec<LocalOperatorProvenance>,
}

/// Publish the same actual graph with real unit-table and relation facts.
fn rebuild(
    program: &LocalProgram,
    nodes: Vec<ProgramNode>,
    additions: Additions,
) -> Result<Arc<LocalProgram>, String> {
    let control = NoControl;
    let graph = program.graph();
    let mut entries = graph.requirements().entries().to_vec();
    entries.extend(additions.requirements);
    let mut units = program.units().to_vec();
    units.extend(additions.units);
    let graph = LocalProgramGraph::try_new_with_outputs(
        nodes,
        additions.root.unwrap_or(graph.root()),
        &units,
        graph.profile(),
        BindingRequirements::try_new(entries).map_err(|error| format!("{error:?}"))?,
        graph.sink().cloned(),
        graph.summaries().to_vec(),
    )
    .map_err(|error| error.to_string())?;
    let calls = program
        .resolved_calls()
        .calls()
        .iter()
        .map(|(site, call)| (*site, call.specialization().clone()))
        .collect();
    let channels = program
        .channels()
        .channels()
        .iter()
        .map(|(site, value)| (*site, value.clone()))
        .chain(additions.channels)
        .collect();
    let operators = program
        .provenance()
        .operators()
        .values()
        .cloned()
        .chain(additions.operators)
        .collect::<Vec<_>>();
    let allowed = operators
        .iter()
        .flat_map(|operator| operator.sources.iter().copied())
        .chain(
            graph
                .nodes()
                .iter()
                .flat_map(|node| node.physical_sources().iter().copied()),
        )
        .collect::<BTreeSet<_>>();
    LocalProgram::try_new(
        graph,
        units,
        calls,
        channels,
        operators,
        &allowed,
        CompiledProgramFacts {
            input_completion: novarocks_local_program::InputCompletion::MayShortCircuit,
            writes: program.write_recipes().clone(),
            exchange_inputs: program.exchange_inputs().clone(),
            scan_inputs: program.scan_inputs().clone(),
            aggregates: program.aggregates().clone(),
        },
        &control,
    )
    .map(Arc::new)
    .map_err(|error| error.to_string())
}

struct AuthoredInputRoot {
    unit: Arc<novarocks_expression::CompiledExprSet>,
    root: novarocks_expression_types::RootOrdinal,
}

/// Author an independent root for a Scan consumer over the original input facts.
fn read_unit_like(program: &LocalProgram, like: ProgramRootRef) -> AuthoredInputRoot {
    use novarocks_expression::{EvaluationEnvironment, ScopeLayouts, compile_expr_set_pure};
    use novarocks_expression_types::{BoundExprSetBuilder, ExprKind, ExprPort, UnitLimits};
    use novarocks_type_contract::{CompileCheckpoints, SemanticParameters};
    let source = program.unit(like.unit).unwrap();
    let root = source.root(like.root).unwrap();
    assert!(matches!(
        source.definitions().node(root.definition).unwrap().kind(),
        novarocks_expression::StaticExprKind::Input
    ));
    let input = source.input(root.use_id).unwrap();
    assert_eq!(input.scope, root.scope);
    let scope = source.scope(input.scope).unwrap();
    let column = scope
        .columns()
        .iter()
        .find(|column| column.ordinal == input.ordinal)
        .unwrap();
    let ports = source
        .scopes()
        .iter()
        .map(|scope| ExprPort {
            values: scope
                .columns()
                .iter()
                .map(|column| (column.value, column.ty.clone()))
                .collect(),
        })
        .collect();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::Validate).unwrap();
    let mut draft = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: novarocks_type_contract::MAX_CONTROL_DEPTH,
    });
    let definition = draft
        .add(None, column.ty.clone(), ExprKind::input(column.value))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, root.scope)
        .unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let functions = novarocks_functions::testkit::rng_subset();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::LowerProgram).unwrap();
    let compiled = compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &pools,
            parameters: &parameters,
        },
        ScopeLayouts {
            ports: source.scopes(),
            all_ports: source.scope(novarocks_expression_types::RootScope::AllPorts),
        },
        super::family_fixture::constant_policy(),
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    AuthoredInputRoot {
        unit: compiled,
        root,
    }
}

/// The added consumer reads the same probe value as published by the actual Join output.
fn read_join_output_unit(
    program: &LocalProgram,
    like: ProgramRootRef,
    layout: &novarocks_local_program::StaticLayout,
    ordinal: usize,
) -> AuthoredInputRoot {
    use novarocks_expression::{
        EvaluationEnvironment, ScopeColumn, ScopeLayout, ScopeLayouts, compile_expr_set_pure,
    };
    use novarocks_expression_types::{
        BoundExprSetBuilder, ExprKind, ExprPort, RootScope, UnitLimits,
    };
    use novarocks_type_contract::{
        CompileCheckpoints, SemanticParameters, ValueTypeStorageLifetime,
    };
    let source = program.unit(like.unit).unwrap();
    let root = source.root(like.root).unwrap();
    let binding = source.input(root.use_id).unwrap();
    let value = source
        .scope(binding.scope)
        .unwrap()
        .columns()
        .iter()
        .find(|column| column.ordinal == binding.ordinal)
        .unwrap()
        .value;
    let types = (0..layout.slots().len())
        .map(|at| {
            FunctionValueType::try_from_typed_binding(layout.value_binding_at(at).unwrap().clone())
                .unwrap()
        })
        .collect::<Vec<_>>();
    let ty = types[ordinal].clone();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::Validate).unwrap();
    let mut draft = BoundExprSetBuilder::new(UnitLimits {
        expression_semantic_depth: novarocks_type_contract::MAX_CONTROL_DEPTH,
    });
    let definition = draft.add(None, ty.clone(), ExprKind::input(value)).unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let unit = draft
        .seal(
            vec![ExprPort {
                values: Box::from([(value, ty.clone())]),
            }],
            &mut work,
        )
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::LowerProgram).unwrap();
    let scope = ScopeLayout::try_new(
        layout.schema().clone(),
        types.into(),
        Arc::from([ScopeColumn {
            value,
            ordinal: u32::try_from(ordinal).unwrap(),
            ty,
        }]),
        ValueTypeStorageLifetime::pure(),
        &mut work,
    )
    .unwrap();
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let catalog = novarocks_functions::testkit::rng_subset();
    let compiled = compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &pools,
            parameters: &parameters,
        },
        ScopeLayouts {
            ports: &[scope],
            all_ports: None,
        },
        super::family_fixture::constant_policy(),
        &catalog,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    AuthoredInputRoot {
        unit: compiled,
        root,
    }
}

fn appended_root(
    program: &LocalProgram,
    added: usize,
    root: novarocks_expression_types::RootOrdinal,
) -> ProgramRootRef {
    ProgramRootRef::new(ProgramUnitId::new(program.units().len() + added), root)
}

fn project_root(program: &LocalProgram, node: ProgramNodeId, output: usize) -> ProgramRootRef {
    let ProgramNodeKind::Project { exprs, .. } = program.graph().nodes()[node.index()].kind()
    else {
        panic!("actual Project source")
    };
    exprs[output]
}

fn scan_consumer_root(program: &LocalProgram, scan: ProgramNodeId) -> ProgramRootRef {
    let ProgramNodeKind::Scan {
        runtime_filters, ..
    } = program.graph().nodes()[scan.index()].kind()
    else {
        panic!("the fixture consumer belongs to a Scan");
    };
    assert_eq!(runtime_filters.len(), 1);
    runtime_filters[0].expr_id
}

fn probe_root(program: &LocalProgram, node: ProgramNodeId, key: usize) -> ProgramRootRef {
    let ProgramNodeKind::Join { condition, .. } = program.graph().nodes()[node.index()].kind()
    else {
        panic!("actual Join source")
    };
    condition.keys()[key].probe
}

/// `program`'s nodes with the node at `id` replaced by `kind`.
fn with_kind(program: &LocalProgram, id: ProgramNodeId, kind: ProgramNodeKind) -> Vec<ProgramNode> {
    program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .map(|(index, node)| {
            let kind = if index == id.index() {
                kind.clone()
            } else {
                node.kind().clone()
            };
            ProgramNode::new_local(
                node.local_id()
                    .expect("a compiled node has a local identity"),
                node.physical_sources().to_vec(),
                kind,
                node.output_layout().clone(),
            )
        })
        .collect()
}

fn requirement(binding_id: u32) -> BindingRequirement {
    BindingRequirement::RuntimeFilter {
        binding_id: i32::try_from(binding_id).unwrap(),
    }
}

fn membership(data_type: &DataType, null_semantics: FilterNullSemantics) -> StaticFilterContract {
    // These fixtures declare nullable scalar keys before any row is evaluated.
    let declared = FunctionValueType::new(data_type.clone(), true);
    StaticFilterContract::membership(&declared, null_semantics).expect("membership contract")
}

// Canonical vector for an ascending nullable INT64 key with NULLs first.
// Validate it before testing shape admission, so digest corruption cannot
// replace the specific unsupported-shape refusal the caller intends to pin.
fn ordered_int64_contract() -> StaticFilterContract {
    use execution::contribution::{
        RuntimeOrderContract, RuntimeOrderKey, RuntimeOrderNullOrder, RuntimeOrderSortDirection,
    };
    const COMPARATOR: [u8; 32] = [
        158, 44, 110, 71, 60, 4, 201, 17, 60, 183, 191, 230, 197, 165, 217, 97, 252, 8, 107, 193,
        30, 11, 64, 71, 100, 226, 118, 121, 250, 188, 138, 254,
    ];
    const ORDER: [u8; 32] = [
        96, 52, 127, 179, 84, 179, 212, 155, 42, 163, 147, 170, 172, 113, 186, 152, 247, 217, 123,
        253, 151, 126, 100, 10, 137, 217, 226, 211, 239, 1, 50, 184,
    ];
    let declared = FunctionValueType::new(DataType::Int64, true);
    RuntimeOrderContract::from_fragment_contract(
        [RuntimeOrderKey::with_value_type(
            declared.clone(),
            RuntimeOrderSortDirection::Ascending,
            RuntimeOrderNullOrder::First,
        )],
        COMPARATOR,
        ORDER,
    )
    .expect("the shape fixture carries the independently frozen canonical order");
    StaticFilterContract::Ordered {
        keys: novarocks_local_program::FilterOrderKeys::from_legacy(Arc::from([FilterOrderKey {
            value_type: declared,
            direction: FilterSortDirection::Ascending,
            null_order: FilterNullOrder::First,
        }])),
        comparator_digest: COMPARATOR,
        contract_digest: ORDER,
    }
}

// Independent installed declaration: this author precedes the LocalProgram
// projection and never derives expected types from an operator's request.
fn declared_membership_contract(
    declared: FunctionValueType,
    semantics: execution::RuntimeFilterNullSemantics,
) -> execution::RuntimeFilterExecutionContract {
    let canonical = novarocks_local_program::FilterMembershipSchema::try_new(
        declared.data_type(),
        semantics.canonical(),
    )
    .unwrap();
    execution::RuntimeFilterExecutionContract::Membership(
        execution::RuntimeFilterMembershipSchema::from_canonical_value_type(canonical, declared)
            .expect("independent complete membership declaration"),
    )
}

#[test]
fn checked_filter_contracts_keep_complete_installed_types_and_owned_canonical_storage() {
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use execution::contribution::{
        RuntimeOrderContract, RuntimeOrderKey, RuntimeOrderNullOrder, RuntimeOrderSortDirection,
    };
    use novarocks_local_program::{FilterMembershipSchema, FilterMembershipSchemaError};

    // UUID and physical fixed binary share the same artifact bytes. The
    // declared domain and root NULL guarantee survive static adoption and thaw.
    for nullable in [false, true] {
        let declared = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            nullable,
            novarocks_type_contract::ValueLogicalType::Uuid,
        )
        .unwrap();
        let source = crate::exec::chunk::typed_fixture::columns(
            &["key"],
            &[SlotId::new(1)],
            std::slice::from_ref(&declared),
            vec![Arc::new(
                arrow::array::FixedSizeBinaryArray::try_from_iter([[0u8; 16]].into_iter()).unwrap(),
            )],
            1,
        );
        let tracker =
            crate::runtime::mem_tracker::MemTracker::new_root("frozen RF canonical owner");
        let state = RuntimeState::default();
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            state.error_state(),
        )
        .unwrap();
        let factory_weak = Arc::downgrade(&factory);
        let owner = factory
            .begin_typed_construction(source.chunk_schema())
            .unwrap();
        let canonical =
            FilterMembershipSchema::try_new_with_storage_observed::<FilterMembershipSchemaError>(
                declared.data_type(),
                FilterNullSemantics::NeverMatches,
                owner.storage_lifetime(),
                |layout| {
                    owner.request(layout).expect("actual canonical creator");
                    Ok(())
                },
                |units| {
                    owner
                        .observe(
                            0,
                            &[],
                            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                                units,
                            },
                        )
                        .expect("original canonical construction control");
                    Ok(())
                },
            )
            .unwrap();
        let original_backing = canonical.canonical_bytes().as_ptr();
        // The neutral static owner adopts the original admitted artifact and
        // independent complete domain. No execution tree or runtime request
        // authors these facts; the real runtime projection is checked below.
        let frozen = StaticFilterConsumer::try_new(
            7,
            7,
            FilterConsumerActivation::BlockingSnapshot,
            StaticFilterContract::membership_from_canonical(canonical.clone(), declared.clone())
                .unwrap(),
            FilterReduction::SetUnion,
        )
        .unwrap();
        let installed = execution::RuntimeFilterConsumerContract::membership_blocking(
            execution::RuntimeFilterBindingId::new(7),
            execution::RuntimeFilterChannelId::new(7),
            execution::RuntimeFilterExecutionContract::Membership(
                execution::RuntimeFilterMembershipSchema::from_canonical_value_type(
                    canonical,
                    declared.clone(),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        let StaticFilterContract::Membership {
            canonical,
            value_type,
        } = frozen.contract()
        else {
            panic!("the frozen membership keeps its two original authors");
        };
        assert_eq!(value_type, &declared);
        assert_eq!(canonical.canonical_bytes().as_ptr(), original_backing);
        let runtime = super::runtime_filter_consumer_contract(&frozen).unwrap();
        assert_eq!(runtime, installed, "the installed contract remains exact");
        let execution::RuntimeFilterExecutionContract::Membership(schema) = runtime.contract()
        else {
            unreachable!()
        };
        assert_eq!(schema.value_type(), Some(&declared));
        assert_eq!(schema.canonical_bytes().as_ptr(), original_backing);
        assert_ne!(
            runtime.contract(),
            &declared_membership_contract(
                FunctionValueType::new(DataType::FixedSizeBinary(16), nullable),
                execution::RuntimeFilterNullSemantics::NeverMatches,
            ),
            "physical artifact equality cannot erase UUID",
        );
        drop((installed, frozen, owner, source, factory, state, declared));
        assert!(factory_weak.upgrade().is_none());
        let retained = tracker.current();
        assert!(
            retained > 0,
            "the remaining runtime contract owns its canonical backing"
        );
        let last = runtime.clone();
        assert_eq!(
            tracker.current(),
            retained,
            "contract cloning shares the original backing"
        );
        drop(runtime);
        assert_eq!(tracker.current(), retained);
        let execution::RuntimeFilterExecutionContract::Membership(schema) = last.contract() else {
            unreachable!()
        };
        assert_eq!(schema.canonical_bytes().as_ptr(), original_backing);
        drop(last);
        assert_eq!(
            tracker.current(),
            0,
            "the final canonical holder releases its finite owner"
        );
    }

    // Fixed canonical order vector: one ascending Int64 key, NULLs first. The
    // existing strict ordered constructor verifies these bytes and digests.
    const COMPARATOR: [u8; 32] = [
        158, 44, 110, 71, 60, 4, 201, 17, 60, 183, 191, 230, 197, 165, 217, 97, 252, 8, 107, 193,
        30, 11, 64, 71, 100, 226, 118, 121, 250, 188, 138, 254,
    ];
    const ORDER: [u8; 32] = [
        96, 52, 127, 179, 84, 179, 212, 155, 42, 163, 147, 170, 172, 113, 186, 152, 247, 217, 123,
        253, 151, 126, 100, 10, 137, 217, 226, 211, 239, 1, 50, 184,
    ];
    for nullable in [false, true] {
        let declared = FunctionValueType::new(DataType::Int64, nullable);
        let order = RuntimeOrderContract::from_fragment_contract(
            [RuntimeOrderKey::with_value_type(
                declared.clone(),
                RuntimeOrderSortDirection::Ascending,
                RuntimeOrderNullOrder::First,
            )],
            COMPARATOR,
            ORDER,
        )
        .unwrap();
        let keys = novarocks_local_program::FilterOrderKeys::try_single_observed::<
            novarocks_type_contract::owned_resources::layout::LayoutResourceError,
        >(
            FilterOrderKey {
                value_type: declared.clone(),
                direction: FilterSortDirection::Ascending,
                null_order: FilterNullOrder::First,
            },
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
        )
        .unwrap();
        let frozen = StaticFilterConsumer::try_new(
            12,
            12,
            FilterConsumerActivation::NonBlockingLive {
                late_apply: FilterLateApplyGranularity::Batch,
            },
            StaticFilterContract::Ordered {
                keys,
                comparator_digest: COMPARATOR,
                contract_digest: ORDER,
            },
            FilterReduction::TightenOrderedBound,
        )
        .unwrap();
        let installed = execution::RuntimeFilterConsumerContract::ordered_live(
            execution::RuntimeFilterBindingId::new(12),
            execution::RuntimeFilterChannelId::new(12),
            execution::RuntimeFilterLateApplyGranularity::Batch,
            execution::RuntimeFilterExecutionContract::Ordered(Arc::new(order).into()),
        )
        .unwrap();
        let StaticFilterContract::Ordered { keys, .. } = frozen.contract() else {
            panic!("the frozen ordered key keeps its full declaration");
        };
        assert_eq!(keys[0].value_type, declared);
        let runtime = super::runtime_filter_consumer_contract(&frozen).unwrap();
        assert_eq!(runtime, installed);
        let execution::RuntimeFilterExecutionContract::Ordered(order) = runtime.contract() else {
            unreachable!()
        };
        assert_eq!(order.keys()[0].value_type(), Some(&declared));
        assert_eq!(order.comparator_digest(), COMPARATOR);
        assert_eq!(order.digest(), ORDER);
    }
}

fn blocking_consumer(binding_id: u32) -> StaticFilterConsumer {
    StaticFilterConsumer::try_new(
        binding_id,
        binding_id,
        FilterConsumerActivation::BlockingSnapshot,
        membership(&DataType::Int64, FilterNullSemantics::NeverMatches),
        FilterReduction::SetUnion,
    )
    .expect("blocking membership consumer")
}

fn membership_producer(
    binding_id: u32,
    null_semantics: FilterNullSemantics,
) -> StaticFilterProducer {
    StaticFilterProducer::try_new(
        binding_id,
        binding_id,
        FilterProducerKind::Membership,
        membership(&DataType::Int64, null_semantics),
        FilterReduction::SetUnion,
    )
    .expect("membership producer")
}

// ---------------------------------------------------------------------------
// Scan consumers.

/// The scan fixture's project publishes `b = v1` then `a = v0`.
const V1_OUTPUT: u32 = 0;
const V0_OUTPUT: u32 = 1;

/// The compiled scan fixture (`SELECT v1 AS b, v0 AS a FROM t`) whose scan
/// consumes `consumers`: each is keyed by the scan column the project
/// publishes at the paired output ordinal.
fn scan_with_consumers(
    dop: usize,
    consumers: Vec<(StaticFilterConsumer, u32)>,
) -> Result<Arc<LocalProgram>, String> {
    let base = scan_program(dop, false);
    let scan = *base.scan_inputs().keys().next().expect("one scan");
    let project = base.graph().root();
    let ProgramNodeKind::Scan {
        source,
        residuals,
        limit,
        ..
    } = base.graph().nodes()[scan.index()].kind()
    else {
        panic!("the fixture scan is a Scan");
    };
    let mut runtime_filters = Vec::new();
    let mut units = Vec::new();
    let mut requirements = Vec::new();
    for (consumer, output) in consumers {
        let like = project_root(&base, project, output as usize);
        let unit = read_unit_like(&base, like);
        let definition = appended_root(&base, units.len(), unit.root);
        units.push(unit.unit);
        requirements.push(requirement(consumer.binding_id()));
        runtime_filters.push(FilterConsumerAtExpr {
            expr_id: definition,
            consumer,
        });
    }
    let kind = ProgramNodeKind::Scan {
        source: source.clone(),
        runtime_filters: runtime_filters.into(),
        residuals: residuals.clone(),
        limit: *limit,
    };
    rebuild(
        &base,
        with_kind(&base, scan, kind),
        Additions {
            requirements,
            units,
            ..Additions::default()
        },
    )
}

/// The scripted `(v0, v1)` rows, across a nonempty, an empty and a second
/// nonempty chunk.
const INPUT: [(i64, i64); 5] = [(1, 10), (8, 80), (9, 90), (7, 70), (20, 200)];

fn input(program: &LocalProgram) -> Vec<Chunk> {
    let column = |range: std::ops::Range<usize>, pick: fn(&(i64, i64)) -> i64| {
        INPUT[range].iter().map(pick).collect::<Vec<_>>()
    };
    vec![
        scan_chunk(
            program,
            &column(0..3, |row| row.0),
            &column(0..3, |row| row.1),
        ),
        scan_chunk(program, &[], &[]),
        scan_chunk(
            program,
            &column(3..5, |row| row.0),
            &column(3..5, |row| row.1),
        ),
    ]
}

/// `(b, a)` = `(v1, v0)` of every scripted row `keep` accepts.
fn expected(keep: impl Fn(i64, i64) -> bool) -> Vec<(i64, i64)> {
    let mut rows = INPUT
        .iter()
        .filter(|(v0, v1)| keep(*v0, *v1))
        .map(|(v0, v1)| (*v1, *v0))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

fn sorted_rows(chunks: &[Chunk]) -> Vec<(i64, i64)> {
    let mut rows = rows(chunks);
    rows.sort_unstable();
    rows
}

/// An Int64 membership artifact accepting exactly `accepted`.
struct Int64Membership {
    accepted: BTreeSet<i64>,
}

impl execution::RuntimeFilterArtifactQuery for Int64Membership {
    fn data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn matches_null(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(false)
    }

    fn has_non_null_matches(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(!self.accepted.is_empty())
    }

    fn non_null_value_may_match(
        &self,
        value: execution::RuntimeFilterScalarRef<'_>,
    ) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        match value {
            execution::RuntimeFilterScalarRef::Int64(value) => Ok(self.accepted.contains(&value)),
            _ => Err(execution::RuntimeFilterArtifactQueryError::ContractViolation),
        }
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
}

fn accepting(binding_id: u32, values: &[i64]) -> execution::SnapshotAcquireOutcome {
    execution::SnapshotAcquireOutcome::Published(Arc::new(execution::RuntimeFilterSnapshot::new(
        execution::RuntimeFilterBindingId::new(binding_id),
        execution::LogicalVersion::FIRST,
        [0; 32],
        Arc::new(Int64Membership {
            accepted: values.iter().copied().collect(),
        }),
    )))
}

/// A blocking subscription whose outcome the test publishes, keeping what
/// the consumer records.
struct ControlledSubscription {
    outcome: Mutex<Option<execution::SnapshotAcquireOutcome>>,
    published: Arc<Observable>,
    records: Mutex<Vec<&'static str>>,
}

impl ControlledSubscription {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            outcome: Mutex::new(None),
            published: Arc::new(Observable::new()),
            records: Mutex::new(Vec::new()),
        })
    }

    fn publish(&self, outcome: execution::SnapshotAcquireOutcome) {
        *self.outcome.lock().expect("outcome lock") = Some(outcome);
        self.published.notify_observers();
    }

    fn records(&self) -> Vec<&'static str> {
        self.records.lock().expect("records lock").clone()
    }
}

impl execution::BlockingSnapshotSubscription for ControlledSubscription {
    fn try_outcome(&self) -> Option<execution::SnapshotAcquireOutcome> {
        self.outcome.lock().expect("outcome lock").clone()
    }

    fn outcome_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.published)
    }

    fn record_consumer_outcome(&self, outcome: &execution::SnapshotAcquireOutcome) {
        self.records
            .lock()
            .expect("records lock")
            .push(match outcome {
                execution::SnapshotAcquireOutcome::Published(_) => "published",
                execution::SnapshotAcquireOutcome::Unsupported(_) => "unsupported",
                execution::SnapshotAcquireOutcome::Unavailable(_) => "unavailable",
                execution::SnapshotAcquireOutcome::Cancelled => "cancelled",
                execution::SnapshotAcquireOutcome::TimedOut => "timed_out",
            });
    }

    fn snapshot(&self) -> Option<Arc<execution::RuntimeFilterSnapshot>> {
        match &*self.outcome.lock().expect("outcome lock") {
            Some(execution::SnapshotAcquireOutcome::Published(snapshot)) => {
                Some(Arc::clone(snapshot))
            }
            _ => None,
        }
    }
}

/// What a producer was asked to do, in order.
#[derive(Debug, Eq, PartialEq)]
enum ProducerEvent {
    Submit {
        partition: u32,
        sequence: u64,
        contribution: execution::RuntimeFilterContribution,
    },
    Close {
        partition: u32,
        sequence: u64,
    },
    Fail(execution::RuntimeFilterProducerFailure),
}

#[derive(Default)]
struct RecordingProducer {
    events: Mutex<Vec<ProducerEvent>>,
}

impl execution::RuntimeFilterProducer for RecordingProducer {
    fn max_contribution_bytes(&self) -> usize {
        1 << 20
    }

    fn submit(
        &self,
        partition: execution::PartitionId,
        sequence: execution::ProducerSequence,
        contribution: execution::RuntimeFilterContribution,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Submit {
                partition: partition.get(),
                sequence: sequence.get(),
                contribution,
            });
        Ok(execution::RuntimeFilterSubmitOutcome::Applied)
    }

    fn close_partition(
        &self,
        partition: execution::PartitionId,
        sequence: execution::ProducerSequence,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Close {
                partition: partition.get(),
                sequence: sequence.get(),
            });
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }

    fn fail(
        &self,
        reason: execution::RuntimeFilterProducerFailure,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Fail(reason));
        Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop)
    }
}

/// A Task runtime-filter session double: blocking subscriptions and
/// recording producers by binding, and every request it was asked.
#[derive(Default)]
struct FakeSession {
    subscriptions: BTreeMap<u32, Arc<ControlledSubscription>>,
    live_subscriptions: BTreeMap<u32, Arc<ControlledLiveSubscription>>,
    producers: BTreeMap<u32, Arc<RecordingProducer>>,
    subscribed: Mutex<Vec<execution::RuntimeFilterConsumerContract>>,
    opened: Mutex<Vec<execution::RuntimeFilterProducerOpenRequest>>,
    installed_producers: BTreeMap<u32, execution::RuntimeFilterProducerContract>,
}

impl FakeSession {
    fn live(subscription: Arc<ControlledLiveSubscription>) -> Arc<Self> {
        Arc::new(Self {
            live_subscriptions: BTreeMap::from([(7, subscription)]),
            ..Self::default()
        })
    }

    fn consumers(subscriptions: &[(u32, &Arc<ControlledSubscription>)]) -> Arc<Self> {
        Arc::new(Self {
            subscriptions: subscriptions
                .iter()
                .map(|(binding, subscription)| (*binding, Arc::clone(subscription)))
                .collect(),
            ..Self::default()
        })
    }

    fn producers(producers: &[(u32, &Arc<RecordingProducer>)]) -> Arc<Self> {
        Arc::new(Self {
            producers: producers
                .iter()
                .map(|(binding, producer)| (*binding, Arc::clone(producer)))
                .collect(),
            ..Self::default()
        })
    }
}

impl execution::RuntimeFilterSession for FakeSession {
    fn open_producer(
        &self,
        request: execution::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterProducer>,
        execution::RuntimeFilterContractViolation,
    > {
        if let Some(installed) = self
            .installed_producers
            .get(&request.contract().binding_id().get())
            && request.contract() != installed
        {
            return Err(execution::RuntimeFilterContractViolation::new(
                execution::RuntimeFilterContractViolationKind::ContractMismatch,
                "producer contract differs from the independently installed complete declaration",
            ));
        }
        let producer = self
            .producers
            .get(&request.contract().binding_id().get())
            .cloned()
            .ok_or_else(|| {
                execution::RuntimeFilterContractViolation::new(
                    execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "fake session has no such producer",
                )
            })?;
        self.opened.lock().expect("opened").push(request);
        Ok(execution::RuntimeFilterBindOutcome::Bound(producer))
    }

    fn subscribe(
        &self,
        request: execution::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::RuntimeFilterSubscriptionPin>,
        execution::RuntimeFilterContractViolation,
    > {
        if let Some(subscription) = self
            .live_subscriptions
            .get(&request.contract().binding_id().get())
        {
            self.subscribed
                .lock()
                .expect("subscribed")
                .push(request.contract().clone());
            return Ok(execution::RuntimeFilterBindOutcome::Bound(
                execution::RuntimeFilterSubscriptionPin::Live(subscription.clone()),
            ));
        }
        let subscription = self
            .subscriptions
            .get(&request.contract().binding_id().get())
            .cloned()
            .ok_or_else(|| {
                execution::RuntimeFilterContractViolation::new(
                    execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "fake session has no such subscription",
                )
            })?;
        self.subscribed
            .lock()
            .expect("subscribed")
            .push(request.contract().clone());
        Ok(execution::RuntimeFilterBindOutcome::Bound(
            execution::RuntimeFilterSubscriptionPin::Blocking(subscription),
        ))
    }

    fn open_final_domain_completion(
        &self,
        _: execution::RuntimeFilterFinalDomainOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterFinalDomainCompletion>,
        execution::RuntimeFilterContractViolation,
    > {
        Err(execution::RuntimeFilterContractViolation::new(
            execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
            "fake session has no final-domain completion",
        ))
    }
}

/// Every runtime-filter row effect the fragment reported.
#[derive(Default)]
struct RecordingEvents {
    effects: Mutex<Vec<execution::RuntimeFilterRowEffect>>,
}

impl TaskEventSink for RecordingEvents {
    fn record(&self, event: TaskEvent) {
        if let TaskEvent::RuntimeFilterRowEffect(effect) = event {
            self.effects.lock().expect("effects").push(effect);
        }
    }
}

/// A runtime state whose general runtime-filter wait is `wait`, scan wait
/// `scan_wait`, bound to `session`.
fn state(
    session: Option<Arc<FakeSession>>,
    wait: Duration,
    scan_wait: Option<Duration>,
) -> Arc<RuntimeState> {
    Arc::new(
        RuntimeState::for_local_execution(
            Some(QueryOptions {
                runtime_filter_wait_timeout_ms: Some(i32::try_from(wait.as_millis()).unwrap()),
                runtime_filter_scan_wait_time_ms: scan_wait
                    .map(|wait| i64::try_from(wait.as_millis()).unwrap()),
                ..Default::default()
            }),
            None,
            None,
            None,
            None,
            Some(crate::runtime::mem_tracker::MemTracker::new_root(
                "compiled runtime filter tests",
            )),
            Some(crate::runtime::execution_runtime::test_execution_runtime()),
        )
        .with_runtime_filter_session(
            session.map(|session| session as execution::RuntimeFilterSessionRef),
        ),
    )
}

fn bound(op: &Arc<FixtureScanOp>) -> ScanBindings {
    let mut bindings = ScanBindings::default();
    bindings.insert(SCAN_NODE, Arc::clone(op) as Arc<dyn ScanOp>);
    bindings
}

fn prepare_scan(
    program: &Arc<LocalProgram>,
    op: &Arc<FixtureScanOp>,
    output: &ResultSinkBuffer,
    state: Arc<RuntimeState>,
    events: Arc<dyn TaskEventSink>,
) -> ExecutionResult<PreparedPipelineExecution> {
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    prepare_compiled_program_pipeline_execution_with_profiler(
        Arc::clone(program),
        Box::new(ResultSinkFactory::new(output.clone())),
        ExchangeBindings::default(),
        bound(op),
        crate::runtime::task::CompiledWriterBindings::default(),
        None,
        None,
        dop,
        state,
        events,
    )
}

fn scan_refusal(program: &Arc<LocalProgram>, session: Option<Arc<FakeSession>>) -> String {
    let op = FixtureScanOp::new(Vec::new(), false);
    match prepare_scan(
        program,
        &op,
        &ResultSinkBuffer::new(),
        state(session, Duration::from_secs(1), None),
        Arc::new(NoopTaskEventSink),
    ) {
        Ok(_) => panic!("compiled runtime-filter preparation must be refused"),
        Err(error) => {
            assert_eq!(op.claims(), 0, "a refused preparation claims no stream");
            error.to_string()
        }
    }
}

// The gate holds the scan's first read until the filter is published; the
// published membership then filters every row the scan reads, before the
// handoff to the downstream drivers and the downstream projection.
#[test]
fn a_compiled_scan_holds_its_first_read_until_its_filter_arrives_then_filters_rows() {
    for dop in [1, 2] {
        let program = scan_with_consumers(dop, vec![(blocking_consumer(7), V0_OUTPUT)])
            .unwrap_or_else(|error| panic!("dop {dop}: the scan consumer program builds: {error}"));
        let op = FixtureScanOp::new(input(&program), false);
        let subscription = ControlledSubscription::new();
        let session = FakeSession::consumers(&[(7, &subscription)]);
        let events = Arc::new(RecordingEvents::default());
        let output = ResultSinkBuffer::new();
        let running = prepare_scan(
            &program,
            &op,
            &output,
            state(Some(Arc::clone(&session)), Duration::from_secs(60), None),
            Arc::clone(&events) as Arc<dyn TaskEventSink>,
        )
        .unwrap_or_else(|error| panic!("dop {dop}: the scan prepares: {error}"))
        .start();
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(
            op.claims(),
            0,
            "dop {dop}: the pending filter holds the scan's first read"
        );
        assert!(subscription.records().is_empty());

        subscription.publish(accepting(7, &[8, 20]));
        running.join().expect("the compiled scan runs");
        assert_eq!(
            sorted_rows(&output.take_chunks()),
            expected(|v0, _| [8, 20].contains(&v0)),
            "dop {dop}"
        );
        assert_eq!(op.claims(), 1, "dop {dop}: one driver owns the scan stream");
        assert_eq!(subscription.records(), vec!["published"], "dop {dop}");
        let subscribed = session.subscribed.lock().unwrap();
        assert_eq!(subscribed.len(), 1, "dop {dop}: one subscription per scan");
        assert_eq!(subscribed[0].binding_id().get(), 7);
        assert_eq!(
            subscribed[0].activation(),
            execution::ConsumerActivation::BlockingSnapshot
        );
        // One evaluated effect per chunk the scan reads, the empty one
        // included, exactly as the v1 consumer reports them.
        let effects = events.effects.lock().unwrap();
        let effects = effects
            .iter()
            .map(|effect| {
                (
                    effect.binding_id().get(),
                    effect.input_rows(),
                    effect.output_rows(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(effects, vec![(7, 3, 1), (7, 0, 0), (7, 2, 1)], "dop {dop}");
    }
}

// Several blocking consumers of one scan share its one gate, settle in
// binding order, and each keys its own column through its own root.
#[test]
fn several_consumers_of_one_compiled_scan_share_its_gate_and_key_their_own_roots() {
    let program = scan_with_consumers(
        1,
        vec![
            (blocking_consumer(7), V0_OUTPUT),
            (blocking_consumer(8), V1_OUTPUT),
        ],
    )
    .expect("the two-consumer program builds");
    let op = FixtureScanOp::new(input(&program), false);
    let first = ControlledSubscription::new();
    let second = ControlledSubscription::new();
    let session = FakeSession::consumers(&[(7, &first), (8, &second)]);
    let output = ResultSinkBuffer::new();
    let running = prepare_scan(
        &program,
        &op,
        &output,
        state(Some(session), Duration::from_secs(60), None),
        Arc::new(NoopTaskEventSink),
    )
    .expect("the scan prepares")
    .start();
    second.publish(accepting(8, &[10, 90, 70, 200]));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(op.claims(), 0, "the earlier binding still holds the gate");
    first.publish(accepting(7, &[1, 8, 9, 20]));
    running.join().expect("the compiled scan runs");
    assert_eq!(
        sorted_rows(&output.take_chunks()),
        expected(|v0, v1| [1, 8, 9, 20].contains(&v0) && [10, 90, 70, 200].contains(&v1))
    );
    assert_eq!(first.records(), vec!["published"]);
    assert_eq!(second.records(), vec!["published"]);
}

// A filter that is not published within the wait passes the scan's rows
// through, recorded once as timed out, exactly as the v1 consumer does.
#[test]
fn an_expired_compiled_scan_wait_passes_rows_through_as_timed_out_once() {
    let program = scan_with_consumers(1, vec![(blocking_consumer(7), V0_OUTPUT)])
        .expect("the scan consumer program builds");
    let op = FixtureScanOp::new(input(&program), false);
    let subscription = ControlledSubscription::new();
    let session = FakeSession::consumers(&[(7, &subscription)]);
    let events = Arc::new(RecordingEvents::default());
    let output = ResultSinkBuffer::new();
    let started = Instant::now();
    prepare_scan(
        &program,
        &op,
        &output,
        state(Some(session), Duration::from_millis(50), None),
        Arc::clone(&events) as Arc<dyn TaskEventSink>,
    )
    .expect("the scan prepares")
    .start()
    .join()
    .expect("the timed-out scan still runs");
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert_eq!(sorted_rows(&output.take_chunks()), expected(|_, _| true));
    assert_eq!(subscription.records(), vec!["timed_out"]);
    // A late publication changes nothing: the binding already settled.
    subscription.publish(accepting(7, &[8]));
    assert_eq!(subscription.records(), vec!["timed_out"]);
    assert!(
        events.effects.lock().unwrap().is_empty(),
        "a pass-through binding evaluates no row"
    );
}

/// The gate deadline a scan source sets on its first read, bounded by the
/// instants just before and after that read.
fn first_read_wait(
    factory: &StreamScanSourceFactory,
    state: &RuntimeState,
) -> (Duration, Duration) {
    let mut operator = factory.create(1, 0);
    operator.prepare().expect("prepare scan");
    operator
        .bind_runtime_state(state)
        .expect("bind scan runtime state");
    let before = Instant::now();
    let step = operator
        .drive_for_test(state)
        .expect("a pending gate is not an error");
    let after = Instant::now();
    assert!(
        step.output.is_none(),
        "the pending gate holds the first read"
    );
    let crate::exec::pipeline::step::NextStep::Wait(wait) = step.next else {
        panic!("a pending gate reports its exact wait");
    };
    let deadline = wait.deadline.expect("a pending gate bounds the wait").at();
    (deadline - after, deadline - before)
}

// The scan-specific timeout takes precedence over the general timeout. The
// independent expected value must remain inside the actual first-read
// deadline's bracket; agreement with a retired carrier cannot prove it.
#[test]
fn a_compiled_scan_gate_honors_explicit_scan_specific_precedence() {
    let program = scan_with_consumers(1, vec![(blocking_consumer(7), V0_OUTPUT)])
        .expect("the scan consumer program builds");
    for (wait, scan_wait) in [
        (Duration::from_secs(600), Some(Duration::from_secs(5))),
        (Duration::from_secs(5), Some(Duration::from_secs(600))),
        (Duration::from_secs(300), None),
    ] {
        let subscription = ControlledSubscription::new();
        let session = FakeSession::consumers(&[(7, &subscription)]);
        let state = state(Some(session), wait, scan_wait);
        let op = FixtureScanOp::new(Vec::new(), true);
        let scan = *program.scan_inputs().keys().next().unwrap();

        let consumers =
            crate::exec::operators::runtime_filter::CompiledRuntimeFilterConsumers::try_new(
                "Scan",
                Arc::clone(&program),
                scan,
                vec![(
                    scan_consumer_root(&program, scan),
                    super::runtime_filter_consumer_contract(&blocking_consumer(7)).unwrap(),
                )],
                state.error_state(),
            )
            .expect("compiled consumers");
        let compiled = StreamScanSourceFactory::new_compiled(
            SCAN_NODE,
            Arc::clone(&op) as Arc<dyn ScanOp>,
            Some(Arc::new(consumers)),
        );

        let (compiled_low, compiled_high) = first_read_wait(&compiled, &state);
        let expected = scan_wait.unwrap_or(wait);
        assert!(
            compiled_low <= expected && expected <= compiled_high,
            "wait {wait:?} scan wait {scan_wait:?}: expected {expected:?} inside compiled deadline [{compiled_low:?}, {compiled_high:?}]"
        );
        assert_eq!(op.claims(), 0, "a pending gate claims no stream");
    }
}

#[test]
fn compiled_scan_runtime_filter_shapes_outside_m1_are_refused_by_name() {
    let subscription = ControlledSubscription::new();
    let session = || Some(FakeSession::consumers(&[(7, &subscription)]));

    // Ordered Batch live consumers have a dedicated compiled owner. This
    // blocking-only session cannot claim that the valid shape is unsupported;
    // it must fail at its actual subscription kind, without claiming a stream.
    let ordered = StaticFilterConsumer::try_new(
        7,
        7,
        FilterConsumerActivation::NonBlockingLive {
            late_apply: FilterLateApplyGranularity::Batch,
        },
        ordered_int64_contract(),
        FilterReduction::TightenOrderedBound,
    )
    .unwrap();
    let program = scan_with_consumers(1, vec![(ordered, V0_OUTPUT)]).unwrap();
    // The production builder installs its real ordered context. A valid
    // single-key contract reaches subscription binding; this blocking-only
    // session must be refused rather than treated as an unsupported plan.
    let ordered_session = session().unwrap();
    let message = scan_refusal(&program, Some(Arc::clone(&ordered_session)));
    assert!(
        message.contains("compiled ordered Scan received a non-live subscription"),
        "{message}"
    );
    let requests = ordered_session.subscribed.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].binding_id().get(), 7);
    assert!(matches!(
        requests[0].contract(),
        execution::RuntimeFilterExecutionContract::Ordered(_)
    ));
    drop(requests);

    let program = scan_with_consumers(1, vec![(live_consumer(7), V0_OUTPUT)]).unwrap();
    let message = scan_refusal(&program, session());
    assert!(
        message.contains("activation-mismatched subscription"),
        "{message}"
    );
    let non_batch = StaticFilterConsumer::try_new(
        7,
        7,
        FilterConsumerActivation::NonBlockingLive {
            late_apply: FilterLateApplyGranularity::Row,
        },
        membership(&DataType::Int64, FilterNullSemantics::NeverMatches),
        FilterReduction::SetUnion,
    )
    .unwrap();
    let program = scan_with_consumers(1, vec![(non_batch, V0_OUTPUT)]).unwrap();
    let message = scan_refusal(&program, session());
    assert!(
        message.contains(
            "runtime-filter binding_id=7 with NonBlockingLive Row activation is not executable yet"
        ),
        "{message}"
    );

    // A key root whose static type is not the membership key type.
    let mistyped = StaticFilterConsumer::try_new(
        7,
        7,
        FilterConsumerActivation::BlockingSnapshot,
        membership(&DataType::Int32, FilterNullSemantics::NeverMatches),
        FilterReduction::SetUnion,
    )
    .unwrap();
    let program = scan_with_consumers(1, vec![(mistyped, V0_OUTPUT)]).unwrap();
    let message = scan_refusal(&program, session());
    assert!(
        message.contains("key root at local node 0 has type Int64, not its membership type Int32"),
        "{message}"
    );

    // A forged digest is refused by the immutable canonical schema author.
    // It cannot be represented as an otherwise valid static contract anymore.
    let canonical = novarocks_local_program::FilterMembershipSchema::try_new(
        &DataType::Int64,
        FilterNullSemantics::NeverMatches,
    )
    .unwrap();
    assert_eq!(
        novarocks_local_program::FilterMembershipSchema::from_canonical(
            canonical.canonical_bytes(),
            [9; 32],
        ),
        Err(novarocks_local_program::FilterMembershipSchemaError::DigestMismatch),
    );
    assert!(subscription.records().is_empty());
}

#[test]
fn compiled_runtime_filter_bindings_must_match_the_requirements_and_a_session() {
    let program = scan_with_consumers(1, vec![(blocking_consumer(7), V0_OUTPUT)]).unwrap();
    let message = scan_refusal(&program, None);
    assert!(
        message.contains(
            "compiled runtime-filter binding_id=7 at local node 0 requires an execution runtime-filter session"
        ),
        "{message}"
    );

    // A requirement without a program site.
    let base = scan_program(1, false);
    let extra = rebuild(
        &base,
        with_kind(
            &base,
            base.graph().root(),
            base.graph().nodes()[base.graph().root().index()]
                .kind()
                .clone(),
        ),
        Additions {
            requirements: vec![requirement(9)],
            ..Additions::default()
        },
    )
    .expect("a program with an extra requirement still compiles");
    let subscription = ControlledSubscription::new();
    let message = scan_refusal(&extra, Some(FakeSession::consumers(&[(7, &subscription)])));
    assert!(
        message.contains(
            "compiled runtime-filter binding requirement binding_id=9 has no program site"
        ),
        "{message}"
    );

    // A program site without its requirement cannot even be compiled.
    let scan = *base.scan_inputs().keys().next().unwrap();
    let ProgramNodeKind::Scan { source, .. } = base.graph().nodes()[scan.index()].kind() else {
        unreachable!()
    };
    let like = project_root(&base, base.graph().root(), V0_OUTPUT as usize);
    let unit = read_unit_like(&base, like);
    let definition = appended_root(&base, 0, unit.root);
    let missing = rebuild(
        &base,
        with_kind(
            &base,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                runtime_filters: vec![FilterConsumerAtExpr {
                    expr_id: definition,
                    consumer: blocking_consumer(7),
                }]
                .into(),
                residuals: Vec::new(),
                limit: None,
            },
        ),
        Additions {
            units: vec![unit.unit],
            ..Additions::default()
        },
    );
    assert!(
        matches!(&missing, Err(error) if error.contains("InvalidRequirement")),
        "{:?}",
        missing.map(|_| ())
    );
}

// ---------------------------------------------------------------------------
// Hash join producers.

fn hash_spec(null_safe: bool) -> Spec {
    Spec {
        family: Family::Hash {
            build_side: JoinSide::Right,
            null_safe,
        },
        ..Spec::hash(JoinKind::Inner, false)
    }
}

fn join_node(program: &LocalProgram) -> ProgramNodeId {
    let index = program
        .graph()
        .nodes()
        .iter()
        .position(|node| matches!(node.kind(), ProgramNodeKind::Join { .. }))
        .expect("one compiled hash join");
    ProgramNodeId::new(index)
}

/// `program` whose hash join produces `producers`, each over the build key
/// at its ordinal.
fn join_with_producers(
    program: &LocalProgram,
    producers: Vec<(usize, StaticFilterProducer)>,
) -> Result<Arc<LocalProgram>, String> {
    let join = join_node(program);
    let mut kind = program.graph().nodes()[join.index()].kind().clone();
    let ProgramNodeKind::Join {
        condition,
        runtime_filters,
        ..
    } = &mut kind
    else {
        unreachable!()
    };
    let mut requirements = Vec::new();
    for (key_ordinal, producer) in producers {
        requirements.push(requirement(producer.binding_id()));
        runtime_filters.push(FilterProducerAtExpr {
            expr_id: condition.keys()[key_ordinal].build,
            key_ordinal,
            producer,
        });
    }
    rebuild(
        program,
        with_kind(program, join, kind),
        Additions {
            requirements,
            ..Additions::default()
        },
    )
}

fn single_join(null_safe: bool) -> Arc<LocalProgram> {
    let mut packages = packages(&single_plan(hash_spec(null_safe), &LEFT_ROWS, &RIGHT_ROWS));
    compile(packages.remove(&SINGLE).unwrap(), 1, true)
}

fn run_join(program: &Arc<LocalProgram>, session: Arc<FakeSession>) -> ExecutionResult<Rows> {
    let output = ResultSinkBuffer::new();
    let sink: Box<dyn OperatorFactory> = result_sink(program, SINGLE_FINST, &output);
    let runtime = state(Some(session), Duration::from_secs(1), None);
    let runtime = Arc::new(Arc::unwrap_or_clone(runtime).with_test_query_memory());
    prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        ExchangeBindings::default(),
        Some((SINGLE_FINST.high(), SINGLE_FINST.low())),
        1,
        runtime,
        Arc::new(NoopTaskEventSink),
    )?
    .start()
    .join()?;
    Ok(sorted(int64_rows(&output.take_chunks())))
}

/// The union of every membership contribution `events` submitted, and the
/// partition and sequence it closed with.
pub(crate) type PublishedMembership = (BTreeSet<i64>, bool, Option<(u32, u64)>);

fn published_membership(events: &[ProducerEvent], digest: [u8; 32]) -> PublishedMembership {
    let mut values = BTreeSet::new();
    let mut contains_null = false;
    let mut close = None;
    for (ordinal, event) in events.iter().enumerate() {
        match event {
            ProducerEvent::Submit {
                partition,
                sequence,
                contribution,
            } => {
                assert_eq!(*partition, 0, "the one build driver is partition 0");
                assert_eq!(*sequence, u64::try_from(ordinal).unwrap());
                assert_eq!(contribution.contract_digest(), digest);
                let decoded = execution::contribution::decode_contribution(
                    contribution.canonical_bytes(),
                    &contribution.contract_digest(),
                    execution::contribution::ContributionCodecExpectation::membership(
                        &DataType::Int64,
                        digest,
                    ),
                    usize::MAX,
                )
                .expect("a canonical membership contribution");
                let execution::contribution::RuntimeFilterContribution::Membership(domain) =
                    decoded
                else {
                    panic!("a membership producer submits membership: {decoded:?}");
                };
                let execution::contribution::MembershipValues::Int64(submitted) = domain.values()
                else {
                    panic!("an Int64 key submits Int64 values");
                };
                values.extend(submitted.iter().copied());
                contains_null |= domain.contains_null();
            }
            ProducerEvent::Close {
                partition,
                sequence,
            } => {
                assert!(close.is_none(), "the partition closes once");
                close = Some((*partition, *sequence));
            }
            ProducerEvent::Fail(reason) => panic!("a completed build fails nothing: {reason:?}"),
        }
    }
    (values, contains_null, close)
}

pub(crate) fn observe_int64_membership_producer(
    binding: u32,
    digest: [u8; 32],
) -> (
    execution::RuntimeFilterSessionRef,
    impl Fn() -> PublishedMembership,
) {
    let observed = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(binding, &observed)]);
    let report = move || published_membership(&observed.events.lock().unwrap(), digest);
    (session, report)
}

// The build driver publishes exactly the membership of its evaluated build
// keys: NULL keys included as a NULL fact, for whichever NULL semantics the
// key's equality fixes, then closes its one partition after the build.
#[test]
fn a_compiled_hash_join_publishes_the_exact_membership_of_its_build_keys() {
    let build_keys = RIGHT_ROWS
        .iter()
        .filter_map(|(key, _)| *key)
        .collect::<BTreeSet<_>>();
    for (null_safe, null_semantics) in [
        (false, FilterNullSemantics::NeverMatches),
        (true, FilterNullSemantics::NullSafeEqual),
    ] {
        let base = single_join(null_safe);
        let producer = membership_producer(11, null_semantics);
        let StaticFilterContract::Membership { canonical, .. } = producer.contract().clone() else {
            unreachable!()
        };
        let program = join_with_producers(&base, vec![(0, producer)])
            .expect("the join producer program builds");
        let recording = Arc::new(RecordingProducer::default());
        let installed = execution::RuntimeFilterProducerContract::membership(
            execution::RuntimeFilterBindingId::new(11),
            execution::RuntimeFilterChannelId::new(11),
            declared_membership_contract(
                FunctionValueType::new(DataType::Int64, true),
                execution::RuntimeFilterNullSemantics::from_canonical(null_semantics),
            ),
        )
        .unwrap();
        let session = Arc::new(FakeSession {
            producers: BTreeMap::from([(11, Arc::clone(&recording))]),
            installed_producers: BTreeMap::from([(11, installed)]),
            ..FakeSession::default()
        });
        let rows = run_join(&program, Arc::clone(&session))
            .unwrap_or_else(|error| panic!("null-safe {null_safe}: the join runs: {error}"));
        assert_eq!(
            rows,
            oracle(hash_spec(null_safe), &LEFT_ROWS, &RIGHT_ROWS),
            "null-safe {null_safe}: a producer does not change the join"
        );
        let events = std::mem::take(&mut *recording.events.lock().unwrap());
        let (values, contains_null, close) = published_membership(&events, canonical.digest());
        assert_eq!(values, build_keys, "null-safe {null_safe}");
        assert!(
            contains_null,
            "null-safe {null_safe}: the build has NULL keys"
        );
        let submits = u64::try_from(events.len() - 1).unwrap();
        assert_eq!(close, Some((0, submits)), "null-safe {null_safe}");
        let opened = session.opened.lock().unwrap();
        assert_eq!(opened.len(), 1, "null-safe {null_safe}");
        assert_eq!(
            opened[0].local_partition_count(),
            1,
            "the one build driver is the producers' only partition"
        );
        assert_eq!(opened[0].contract().binding_id().get(), 11);
        assert_eq!(
            opened[0].contract().kind(),
            execution::RuntimeFilterProducerKind::Membership
        );
    }
}

#[test]
fn compiled_semijoin_installs_the_required_scope_build_presence_site() {
    use execution::contribution::{
        ContributionCodecExpectation, MembershipValues, RuntimeFilterContribution,
        ValueDomainDelta, decode_contribution,
    };

    let spec = Spec::hash(JoinKind::LeftSemi, false);
    let contract = StaticFilterContract::membership(
        &FunctionValueType::new(DataType::Boolean, false),
        FilterNullSemantics::NullSafeEqual,
    )
    .unwrap();
    let producer = StaticFilterProducer::try_new(
        11,
        17,
        FilterProducerKind::Membership,
        contract,
        FilterReduction::SetUnion,
    )
    .and_then(StaticFilterProducer::with_exact_true_build_input)
    .unwrap();
    for right in [&RIGHT_ROWS[..0], &RIGHT_ROWS[..]] {
        let mut packages = packages(&single_plan(spec, &LEFT_ROWS, right));
        let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
        let join = join_node(&base);
        let mut kind = base.graph().nodes()[join.index()].kind().clone();
        let ProgramNodeKind::Join {
            runtime_filter_build_presence,
            ..
        } = &mut kind
        else {
            unreachable!()
        };
        *runtime_filter_build_presence = Some(producer.clone());
        let program = rebuild(
            &base,
            with_kind(&base, join, kind),
            Additions {
                requirements: vec![requirement(11)],
                ..Additions::default()
            },
        )
        .unwrap();
        let recording = Arc::new(RecordingProducer::default());
        let session = FakeSession::producers(&[(11, &recording)]);
        assert_eq!(
            run_join(&program, Arc::clone(&session)).unwrap(),
            oracle(spec, &LEFT_ROWS, right)
        );
        let opened = session.opened.lock().unwrap();
        let [request] = opened.as_slice() else {
            panic!("the one required producer must open exactly once");
        };
        assert_eq!(request.contract().binding_id().get(), 11);
        assert_eq!(request.contract().channel_id().get(), 17);
        let events = recording.events.lock().unwrap();
        match (right.is_empty(), events.as_slice()) {
            (
                true,
                [
                    ProducerEvent::Close {
                        partition: 0,
                        sequence: 0,
                    },
                ],
            ) => {}
            (
                false,
                [
                    ProducerEvent::Submit {
                        partition: 0,
                        sequence: 0,
                        contribution,
                    },
                    ProducerEvent::Close {
                        partition: 0,
                        sequence: 1,
                    },
                ],
            ) => {
                let digest = contribution.contract_digest();
                assert_eq!(
                    decode_contribution(
                        contribution.canonical_bytes(),
                        &digest,
                        ContributionCodecExpectation::membership(&DataType::Boolean, digest),
                        1024,
                    )
                    .unwrap(),
                    RuntimeFilterContribution::membership(ValueDomainDelta::new(
                        MembershipValues::boolean([true]),
                        false
                    )),
                );
            }
            _ => panic!("unexpected required scope events: {events:?}"),
        }
    }
}

// A build key row error fails the producer instead of closing it: no
// contribution and no close is ever published for the failed build.
#[test]
fn a_failed_compiled_build_fails_its_runtime_filter_producer() {
    let mut packages = packages(&overflow_plan(Overflow::BuildKey));
    let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let program = join_with_producers(
        &base,
        vec![(
            0,
            membership_producer(11, FilterNullSemantics::NeverMatches),
        )],
    )
    .expect("the overflowing join producer program builds");
    let recording = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(11, &recording)]);
    let error = run_join(&program, session).expect_err("the overflowing build fails");
    assert!(error.to_string().contains("Arithmetic overflow"), "{error}");
    assert_eq!(
        *recording.events.lock().unwrap(),
        vec![ProducerEvent::Fail(
            execution::RuntimeFilterProducerFailure::ExecutionFailed
        )]
    );
}

#[test]
fn compiled_hash_join_producer_shapes_outside_m1_are_refused_by_name() {
    let base = single_join(false);
    let recording = Arc::new(RecordingProducer::default());

    // The producer's NULL semantics must be the ones its key equality fixes.
    let program = join_with_producers(
        &base,
        vec![(
            0,
            membership_producer(11, FilterNullSemantics::NullSafeEqual),
        )],
    )
    .unwrap();
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("a mismatched producer is refused")
        .to_string();
    assert!(
        message.contains("membership schema does not match build key ordinal 0"),
        "{message}"
    );

    let program = join_with_producers(
        &base,
        vec![(
            0,
            StaticFilterProducer::try_new(
                11,
                11,
                FilterProducerKind::FinalDomain,
                membership(&DataType::Int64, FilterNullSemantics::NeverMatches),
                FilterReduction::SetUnion,
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("a final-domain producer is refused")
        .to_string();
    assert!(
        message.contains(
            "runtime-filter binding_id=11 with a FinalDomain producer is not executable yet"
        ),
        "{message}"
    );

    let program = join_with_producers(
        &base,
        vec![(
            0,
            StaticFilterProducer::try_new(
                11,
                11,
                FilterProducerKind::TopKSummary,
                ordered_int64_contract(),
                FilterReduction::MergeTopKSummary {
                    k: NonZeroU32::new(3).unwrap(),
                },
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("a top-k producer is refused")
        .to_string();
    assert!(
        message.contains(
            "runtime-filter binding_id=11 with a TopKSummary producer is not executable yet"
        ),
        "{message}"
    );
    assert!(recording.events.lock().unwrap().is_empty());
}

// Producers and consumers each count as one binding site; a binding bound
// twice in one program is refused before any driver is built.
#[test]
fn one_runtime_filter_binding_has_exactly_one_program_site() {
    let base = single_join(false);
    let recording = Arc::new(RecordingProducer::default());
    let join = join_node(&base);
    let mut kind = base.graph().nodes()[join.index()].kind().clone();
    let ProgramNodeKind::Join {
        condition,
        runtime_filters,
        ..
    } = &mut kind
    else {
        unreachable!()
    };
    for _ in 0..2 {
        runtime_filters.push(FilterProducerAtExpr {
            expr_id: condition.keys()[0].build,
            key_ordinal: 0,
            producer: membership_producer(11, FilterNullSemantics::NeverMatches),
        });
    }
    let program = rebuild(
        &base,
        with_kind(&base, join, kind),
        Additions {
            requirements: vec![requirement(11)],
            ..Additions::default()
        },
    )
    .expect("the graph accepts a covered binding");
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("a binding with two sites is refused")
        .to_string();
    assert!(
        message.contains(&format!(
            "compiled runtime-filter binding_id=11 has a site at local node {} and at local node {}",
            join.index(),
            join.index()
        )),
        "{message}"
    );
}

/// `program` whose result is a runtime-filter consumer node over its hash
/// join, keyed by the join's probe key as the join outputs it. The local
/// program places a join probe-key consumer in this node kind.
fn join_under_consumer_node(program: &LocalProgram) -> Result<Arc<LocalProgram>, String> {
    let graph = program.graph();
    let join = join_node(program);
    assert_eq!(join, graph.root(), "the single join is the fragment result");
    let consumer = ProgramNodeId::new(graph.nodes().len());
    let like = probe_root(program, join, 0);
    let output = graph.nodes()[join.index()].output_layout();
    let ordinal = 0;
    let key_type = program
        .channels()
        .channel_type(ProgramChannelSite::Layout {
            node: join,
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal,
        })
        .expect("the join output is typed")
        .clone();
    let unit = read_join_output_unit(program, like, output, ordinal as usize);
    let definition = appended_root(program, 0, unit.root);
    let sources = graph.nodes()[join.index()].physical_sources().to_vec();
    let mut nodes = with_kind(program, join, graph.nodes()[join.index()].kind().clone());
    nodes.push(ProgramNode::new_local(
        consumer,
        sources.clone(),
        ProgramNodeKind::RuntimeFilterConsumer {
            input: join,
            bindings: vec![FilterConsumerAtExpr {
                expr_id: definition,
                consumer: blocking_consumer(7),
            }],
        },
        output.clone(),
    ));
    let channels = program
        .channels()
        .channels()
        .iter()
        .filter_map(|(channel, value)| match channel {
            ProgramChannelSite::Layout {
                node,
                role: ProgramChannelLayoutRole::NodeOutput,
                ordinal,
            } if *node == join => Some((
                ProgramChannelSite::Layout {
                    node: consumer,
                    role: ProgramChannelLayoutRole::NodeOutput,
                    ordinal: *ordinal,
                },
                value.clone(),
            )),
            _ => None,
        })
        .collect();
    let owner = program
        .provenance()
        .operators()
        .values()
        .find(|operator| operator.lowered_nodes.contains(&join))
        .expect("the join has an operator");
    let id = LocalOperatorId::new(
        program
            .provenance()
            .operators()
            .keys()
            .map(|id| id.get())
            .max()
            .unwrap()
            + 1,
    );
    // The published root retains exactly the original typed key domain.
    let novarocks_type_contract::FunctionArgumentType::Value(actual_type) =
        &unit.unit.types()[unit.unit.root(unit.root).unwrap().definition.index()]
    else {
        panic!("real consumer value root")
    };
    assert_eq!(actual_type, &key_type);
    rebuild(
        program,
        nodes,
        Additions {
            root: Some(consumer),
            units: vec![unit.unit],
            requirements: vec![requirement(7)],
            channels,
            operators: vec![LocalOperatorProvenance {
                id,
                lowered_nodes: Box::from([consumer]),
                sources: sources.into_boxed_slice(),
                origin: LocalOperatorOrigin::Split { piece: 1_000 },
                cost_owner: id,
                metrics: owner.metrics,
            }],
        },
    )
}

// A runtime-filter consumer node, which carries a join's probe-key consumer,
// is refused by name before any driver subscribes.
#[test]
fn a_compiled_join_probe_key_consumer_node_is_refused_by_name() {
    let base = single_join(false);
    let program = join_under_consumer_node(&base).expect("the consumer-node program builds");
    let consumer = program.graph().root();
    assert!(matches!(
        program.graph().nodes()[consumer.index()].kind(),
        ProgramNodeKind::RuntimeFilterConsumer { .. }
    ));
    let subscription = ControlledSubscription::new();
    let session = FakeSession::consumers(&[(7, &subscription)]);
    let message = run_join(&program, Arc::clone(&session))
        .expect_err("a probe-key consumer node is refused")
        .to_string();
    assert!(
        message.contains(&format!(
            "compiled join probe-key runtime-filter consumer at local node {} is not executable yet",
            consumer.index()
        )),
        "{message}"
    );
    assert!(session.subscribed.lock().unwrap().is_empty());
    assert!(subscription.records().is_empty());
}

// A join-owned consumer follows the equality witness to the actual probe key.
fn join_with_probe_consumers(
    program: &LocalProgram,
    consumers: Vec<StaticFilterConsumer>,
) -> Result<Arc<LocalProgram>, String> {
    let join = join_node(program);
    let mut kind = program.graph().nodes()[join.index()].kind().clone();
    let ProgramNodeKind::Join {
        condition,
        runtime_filter_consumers,
        ..
    } = &mut kind
    else {
        unreachable!()
    };
    let probe = condition.keys()[0].probe;
    let mut additions = Additions::default();
    for consumer in consumers {
        additions
            .requirements
            .push(requirement(consumer.binding_id()));
        runtime_filter_consumers.push(novarocks_local_program::FilterConsumerAtJoinKey {
            expr_id: probe,
            key_ordinal: 0,
            consumer,
        });
    }
    rebuild(program, with_kind(program, join, kind), additions)
}

#[test]
fn join_probe_owned_consumer_actual_root_and_runtime_membership_empty_unavailable() {
    let base = single_join(false);
    let program = join_with_probe_consumers(&base, vec![blocking_consumer(7)]).unwrap();
    let join = join_node(&program);
    let ProgramNodeKind::Join {
        condition,
        runtime_filter_consumers,
        left_layout,
        ..
    } = program.graph().nodes()[join.index()].kind()
    else {
        unreachable!()
    };
    let rf = runtime_filter_consumers[0].expr_id;
    let probe = condition.keys()[0].probe;
    assert_eq!(
        rf, probe,
        "the equality witness names the actual probe key root"
    );
    let unit = program.unit(rf.unit).unwrap();
    let rf_root = unit.root(rf.root).unwrap();
    let input = unit.input(rf_root.use_id).unwrap();
    let actual_scope = unit.scope(input.scope).unwrap();
    assert!(Arc::ptr_eq(actual_scope.schema(), left_layout.schema()));
    assert_eq!(
        input.ordinal, 0,
        "membership reads the original left key column"
    );
    assert_eq!(
        actual_scope
            .ordinal_type(input.ordinal as usize)
            .unwrap()
            .typed_binding(),
        left_layout
            .value_binding_at(input.ordinal as usize)
            .unwrap()
    );
    for values in [vec![1, 2, 3, 4, 6], vec![1], vec![]] {
        let subscription = ControlledSubscription::new();
        subscription.publish(accepting(7, &values));
        let filtered = LEFT_ROWS
            .iter()
            .copied()
            .filter(|row| row.0.is_some_and(|v| values.contains(&v)))
            .collect::<Vec<_>>();
        assert_eq!(
            run_join(&program, FakeSession::consumers(&[(7, &subscription)])).unwrap(),
            sorted(oracle(hash_spec(false), &filtered, &RIGHT_ROWS))
        );
        assert_eq!(subscription.records(), vec!["published"]);
    }
    let subscription = ControlledSubscription::new();
    subscription.publish(execution::SnapshotAcquireOutcome::Cancelled);
    assert_eq!(
        run_join(&program, FakeSession::consumers(&[(7, &subscription)])).unwrap(),
        sorted(oracle(hash_spec(false), &LEFT_ROWS, &RIGHT_ROWS))
    );
    assert_eq!(subscription.records(), vec!["cancelled"]);
}

#[test]
fn join_probe_owned_shared_processor_gate_starts_at_input_and_has_exact_observable() {
    use crate::exec::operators::runtime_filter::{
        CompiledRuntimeFilterConsumers, WorkerRuntimeFilterProcessorFactory,
    };
    use crate::runtime::runtime_state::RuntimeErrorState;
    let base = single_join(false);
    let program = join_with_probe_consumers(&base, vec![blocking_consumer(7)]).unwrap();
    let join = join_node(&program);
    let contract =
        super::super::runtime_filter::runtime_filter_consumer_contract(&blocking_consumer(7))
            .unwrap();
    let consumers = Arc::new(
        CompiledRuntimeFilterConsumers::try_new(
            "Join",
            program.clone(),
            join,
            vec![(probe_root(&program, join, 0), contract)],
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap(),
    );
    let subscription = ControlledSubscription::new();
    let runtime = state(
        Some(FakeSession::consumers(&[(7, &subscription)])),
        Duration::from_secs(60),
        None,
    );
    let factory = WorkerRuntimeFilterProcessorFactory::new_compiled(7, consumers.clone());
    let mut operator = factory.create(1, 0);
    operator.bind_runtime_state(&runtime).unwrap();
    operator.activate(&runtime).unwrap();
    let ProgramNodeKind::Join { left_layout, .. } = program.graph().nodes()[join.index()].kind()
    else {
        unreachable!()
    };
    let arrays = vec![
        Arc::new(arrow::array::Int64Array::from(vec![Some(1), None, Some(2)]))
            as arrow::array::ArrayRef,
        Arc::new(arrow::array::Int64Array::from(vec![
            Some(10),
            Some(40),
            Some(20),
        ])) as arrow::array::ArrayRef,
    ];
    let batch =
        arrow::record_batch::RecordBatch::try_new(left_layout.schema().clone(), arrays).unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(
        batch,
        crate::exec::chunk::ChunkSchema::from_compiled_layout(left_layout).unwrap(),
    )
    .unwrap();
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        step::{AdmissionNext, InputResult, NextStep},
    };
    let source_array = chunk.columns()[0].clone();
    let step = operator.as_mut();
    assert!(matches!(step.initial_step(), NextStep::NeedInput));
    assert!(consumers.state().gate_deadline().is_none());
    let control = runtime.error_state();
    let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut turn, &mut value_conversions);
    let InputResult::Deferred {
        input,
        next: AdmissionNext::Wait(wait),
    } = step.try_push(&mut ctx, RawInput::for_test(chunk))
    else {
        panic!("the original input must remain unaccepted at a closed gate");
    };
    assert!(wait.deadline.is_some());
    assert!(Arc::ptr_eq(
        &wait.observable,
        &consumers.state().gate_observable()
    ));
    assert!(Arc::ptr_eq(
        &source_array,
        &input.original_for_test().columns()[0]
    ));
    let InputResult::Deferred {
        input,
        next: AdmissionNext::Wait(same),
    } = step.try_push(&mut ctx, input)
    else {
        panic!("an unchanged gate must return the same unaccepted input");
    };
    assert!(Arc::ptr_eq(&wait.observable, &same.observable));
    assert_eq!(wait.observed_generation, same.observed_generation);
    assert_eq!(wait.deadline.unwrap().at(), same.deadline.unwrap().at());
    assert!(Arc::ptr_eq(
        &source_array,
        &input.original_for_test().columns()[0]
    ));
    subscription.publish(accepting(7, &[2]));
    assert!(matches!(
        step.try_push(&mut ctx, input),
        InputResult::Accepted(Ok(_))
    ));
    let output = step.drive(&mut ctx).unwrap();
    assert_eq!(output.committed_rows, 3);
    assert!(matches!(output.next, NextStep::NeedInput));
    assert_eq!(
        int64_rows(&[output.output.unwrap()]),
        vec![vec![Some(2), Some(20)]]
    );
    step.finish(&mut ctx).unwrap();
    assert!(matches!(
        step.drive(&mut ctx).unwrap().next,
        NextStep::Finished
    ));
    assert!(matches!(
        step.drive(&mut ctx).unwrap().next,
        NextStep::Finished
    ));
    assert_eq!(subscription.records(), vec!["published"]);
}

#[test]
fn join_probe_owned_null_safe_key_retains_null_matches_with_original_evaluator() {
    struct NullMembership(Int64Membership);
    impl execution::RuntimeFilterArtifactQuery for NullMembership {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }
        fn matches_null(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
            Ok(true)
        }
        fn has_non_null_matches(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
            self.0.has_non_null_matches()
        }
        fn non_null_value_may_match(
            &self,
            value: execution::RuntimeFilterScalarRef<'_>,
        ) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
            self.0.non_null_value_may_match(value)
        }
        fn non_null_range_may_match(
            &self,
            lo: &ConnectorScalarValue,
            hi: &ConnectorScalarValue,
        ) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
            self.0.non_null_range_may_match(lo, hi)
        }
    }
    let consumer = StaticFilterConsumer::try_new(
        7,
        7,
        FilterConsumerActivation::BlockingSnapshot,
        membership(&DataType::Int64, FilterNullSemantics::NullSafeEqual),
        FilterReduction::SetUnion,
    )
    .unwrap();
    let program = join_with_probe_consumers(&single_join(true), vec![consumer]).unwrap();
    let subscription = ControlledSubscription::new();
    subscription.publish(execution::SnapshotAcquireOutcome::Published(Arc::new(
        execution::RuntimeFilterSnapshot::new(
            execution::RuntimeFilterBindingId::new(7),
            execution::LogicalVersion::FIRST,
            [0; 32],
            Arc::new(NullMembership(Int64Membership {
                accepted: BTreeSet::from([1, 2, 3, 4, 6]),
            })),
        ),
    )));
    assert_eq!(
        run_join(&program, FakeSession::consumers(&[(7, &subscription)])).unwrap(),
        sorted(oracle(hash_spec(true), &LEFT_ROWS, &RIGHT_ROWS))
    );
    assert_eq!(subscription.records(), vec!["published"]);
}

#[test]
fn join_probe_owned_contract_rejects_bad_ordinal_and_unsafe_local_join_direction() {
    let base = single_join(false);
    let program = join_with_probe_consumers(&base, vec![blocking_consumer(7)]).unwrap();
    let join = join_node(&program);
    for unsafe_kind in [
        novarocks_local_program::JoinType::LeftOuter,
        novarocks_local_program::JoinType::LeftAnti,
        novarocks_local_program::JoinType::NullAwareLeftAnti,
    ] {
        let mut kind = program.graph().nodes()[join.index()].kind().clone();
        let ProgramNodeKind::Join { join_type, .. } = &mut kind else {
            unreachable!()
        };
        *join_type = unsafe_kind;
        assert!(
            rebuild(
                &program,
                with_kind(&program, join, kind),
                Additions::default()
            )
            .is_err()
        );
    }
    let mut kind = program.graph().nodes()[join.index()].kind().clone();
    let ProgramNodeKind::Join {
        runtime_filter_consumers,
        ..
    } = &mut kind
    else {
        unreachable!()
    };
    runtime_filter_consumers[0].key_ordinal = usize::MAX;
    assert!(
        rebuild(
            &program,
            with_kind(&program, join, kind),
            Additions::default()
        )
        .is_err()
    );
}

#[test]
fn runtime_scalar_memory_actual_scan_driver_bind_funds_original_shift_key() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{AccountKind, ExternalRef};
    use novarocks_types::{
        QueryId,
        identity::{AttemptId, QueryExecutionId},
    };
    let (authored, functions) =
        crate::exec::expr::runtime_scalar_memory_actual_sql_tests::scan_shift_source();
    let (fragment_id, base) =
        crate::exec::expr::runtime_scalar_memory_actual_sql_tests::scan_shift_base(
            &authored, &functions,
        );
    let scan = *base.scan_inputs().keys().next().unwrap();
    let like = project_root(&base, base.graph().root(), 0);
    let original = base.unit(like.unit).unwrap();
    let original_root = original.root(like.root).unwrap();
    let original_call = &original.calls()[&original_root.use_id];
    assert!(matches!(
        original
            .definitions()
            .node(original_root.definition)
            .unwrap()
            .kind(),
        novarocks_expression::StaticExprKind::BoundCall { .. }
    ));
    let invocation = &original.control_flow().uses()[&original_root.use_id];
    assert_eq!(invocation.arguments.len(), 2);
    for child in &invocation.arguments {
        let child_source = &original.control_flow().uses()[child];
        assert!(
            child_source.arguments.is_empty(),
            "this fixture requires the two original Input children"
        );
        assert!(matches!(
            original
                .definitions()
                .node(child_source.definition)
                .unwrap()
                .kind(),
            novarocks_expression::StaticExprKind::Input
        ));
        let input = original.input(*child).unwrap();
        assert!(Arc::ptr_eq(
            original.scope(input.scope).unwrap().schema(),
            base.graph().nodes()[scan.index()].output_layout().schema()
        ));
    }
    let fragment = &authored.plan().fragments()[&fragment_id];
    let local_project = &base.graph().nodes()[base.graph().root().index()];
    let [source] = local_project.physical_sources() else {
        panic!("the original Project has one physical source");
    };
    let source_project = &fragment.nodes()[&novarocks_physical_plan::NodeId::new(source.get())];
    let novarocks_physical_plan::NodeKind::Project { expressions } = &source_project.kind else {
        panic!("the original Project publishes the shift");
    };
    let [(actual_root, _)] = expressions.as_ref() else {
        panic!("the original Project publishes one expression");
    };
    let actual_root = *actual_root;
    let retained = source_project.expressions.as_ref().unwrap();
    let source_definition = retained.root(actual_root).unwrap().definition;
    assert_eq!(
        original.compiled_definition(source_definition),
        Some(original_root.definition)
    );
    let source_call = retained.definition(source_definition).unwrap();
    assert!(
        matches!(&source_call.kind, novarocks_expression_types::ExprKind::FunctionCall { function, .. }
        if &function.function_id == original_call.call_contract().function_id())
    );
    let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
        &NoControl,
        CompilePhase::LowerProgram,
    )
    .unwrap();
    let unit = novarocks_expression::compile_expr_set_pure(
        retained,
        novarocks_expression::EvaluationEnvironment {
            constants: authored.plan().constants(),
            parameters: authored.plan().parameters(),
        },
        novarocks_expression::ScopeLayouts {
            ports: original.scopes(),
            all_ports: original.scope(novarocks_expression_types::RootScope::AllPorts),
        },
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let actual_call = &unit.calls()[&unit.root(actual_root).unwrap().use_id];
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = actual_call.prepared() else {
        panic!("actual ScalarV1 source")
    };
    assert!(kernel.invocation_resource_profile().is_some());

    let definition = appended_root(&base, 0, actual_root);
    let consumer = blocking_consumer(7);
    let ProgramNodeKind::Scan {
        source,
        residuals,
        limit,
        ..
    } = base.graph().nodes()[scan.index()].kind()
    else {
        panic!("actual Scan")
    };
    let program = rebuild(
        &base,
        with_kind(
            &base,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                residuals: residuals.clone(),
                limit: *limit,
                runtime_filters: vec![FilterConsumerAtExpr {
                    expr_id: definition,
                    consumer: consumer.clone(),
                }]
                .into(),
            },
        ),
        Additions {
            requirements: vec![requirement(consumer.binding_id())],
            units: vec![unit],
            ..Default::default()
        },
    )
    .unwrap();
    for funded in [false, true] {
        let subscription = ControlledSubscription::new();
        subscription.publish(accepting(7, &[14]));
        let state = state(
            Some(FakeSession::consumers(&[(7, &subscription)])),
            Duration::from_secs(5),
            None,
        );
        let authority = Arc::clone(state.execution_runtime().unwrap().memory_authority());
        let account = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let binding = QueryMemoryBinding::try_new(
            QueryExecutionId::new(QueryId::new(37, 304), AttemptId::new(1).unwrap()).unwrap(),
            authority,
            account,
        )
        .unwrap();
        let task = novarocks_execution_contract::TaskIdentity::new(
            binding.execution(),
            novarocks_types::identity::StageId::new(1).unwrap(),
            novarocks_types::identity::TaskId::new(1).unwrap(),
            novarocks_types::identity::WorkerProcessId::new_v7(),
        );
        binding
            .validate_task(task, state.execution_runtime().unwrap().memory_authority())
            .unwrap();
        let state = state
            .as_ref()
            .clone()
            .with_query_memory(funded.then_some(binding));
        let layout = program.graph().nodes()[scan.index()].output_layout();
        let batch = arrow::record_batch::RecordBatch::try_new(
            layout.schema().clone(),
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![7, 3])) as arrow::array::ArrayRef,
                Arc::new(arrow::array::Int32Array::from(vec![1, 1])),
            ],
        )
        .unwrap();
        let chunk = Chunk::try_new_with_chunk_schema(
            batch,
            crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
        )
        .unwrap();
        let op = FixtureScanOp::new(vec![chunk], true);
        let consumers =
            crate::exec::operators::runtime_filter::CompiledRuntimeFilterConsumers::try_new(
                "Scan",
                program.clone(),
                scan,
                vec![(
                    scan_consumer_root(&program, scan),
                    super::runtime_filter_consumer_contract(&consumer).unwrap(),
                )],
                state.error_state(),
            )
            .unwrap();
        let factory = StreamScanSourceFactory::new_compiled(
            SCAN_NODE,
            op.clone() as Arc<dyn ScanOp>,
            Some(Arc::new(consumers)),
        );
        let mut operator = factory.create(1, 0);
        // Direct fixtures install the same creator and tracker as the real
        // pipeline, before running the selected expression.
        let tracker = state.mem_tracker().expect("actual Task tracker");
        operator.set_mem_tracker(Arc::clone(&tracker));
        operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
            tracker,
            state.error_state(),
        ));
        let (mut host, connector) =
            novarocks_spi::connector::read_stack::ConnectorTurnControl::new();
        host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
        operator.bind_connector_turn(connector, host.observation());
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();
        let result = operator.drive_for_test(&state).map(|step| step.output);
        let chunk = result
            .unwrap()
            .expect("real published membership delivers one row");
        assert_eq!(chunk.len(), 1);
        assert_eq!(
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            7
        );
        assert_eq!(
            op.claims(),
            1,
            "the real driver claimed its source exactly once"
        );
        operator.close().unwrap();
    }
}

/// A checked component declaration over an original LocalCompiler program.
/// This reuses this module's checked M1 rebuild author; it does not qualify a
/// physical compiler mixed-filter route, a Worker artifact or feedback.
/// The original ordered key/root remains full ordinal zero; the independent
/// nullable Int64 membership key is the Scan's numeric second output at one.
pub(crate) fn ordered_scan_with_numeric_membership_fixture(
    program: &LocalProgram,
) -> Result<
    (
        Arc<LocalProgram>,
        ProgramNodeId,
        execution::RuntimeFilterConsumerContract,
    ),
    String,
> {
    let scans = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter_map(|(index, node)| {
            matches!(node.kind(), ProgramNodeKind::Scan { .. }).then_some(ProgramNodeId::new(index))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        scans.len(),
        1,
        "the original ordered component has one Scan"
    );
    let scan = scans[0];
    let ProgramNodeKind::Scan {
        source,
        runtime_filters,
        residuals,
        limit,
    } = program.graph().nodes()[scan.index()].kind()
    else {
        unreachable!()
    };
    assert_eq!(runtime_filters.len(), 1);
    assert!(matches!(
        runtime_filters[0].consumer.contract(),
        StaticFilterContract::Ordered { .. }
    ));
    let partials = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter_map(|(index, node)| match node.kind() {
            ProgramNodeKind::Aggregate {
                input,
                functions,
                need_finalize: false,
                input_is_intermediate: false,
                ..
            } if *input == scan => {
                assert_eq!(
                    functions.len(),
                    4,
                    "the original COUNT/SUM/MIN/MAX declaration"
                );
                Some(ProgramNodeId::new(index))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(partials.len(), 1);
    let ProgramNodeKind::Aggregate { functions, .. } =
        program.graph().nodes()[partials[0].index()].kind()
    else {
        unreachable!()
    };
    let like = functions[1].inputs[0];
    let original_unit = program.unit(like.unit).unwrap();
    let original_root = original_unit.root(like.root).unwrap();
    let source_binding = original_unit.input(original_root.use_id).unwrap();
    assert!(
        matches!(
            original_unit
                .definitions()
                .node(original_root.definition)
                .unwrap()
                .kind(),
            novarocks_expression::StaticExprKind::Input
        ) && source_binding.ordinal == 1
            && Arc::ptr_eq(
                original_unit.scope(source_binding.scope).unwrap().schema(),
                program.graph().nodes()[scan.index()]
                    .output_layout()
                    .schema()
            )
    );
    let unit = read_unit_like(program, like);
    let definition = appended_root(program, 0, unit.root);
    let consumer = StaticFilterConsumer::try_new(
        73,
        74,
        FilterConsumerActivation::BlockingSnapshot,
        StaticFilterContract::membership(
            &FunctionValueType::new(DataType::Int64, true),
            FilterNullSemantics::NeverMatches,
        )
        .map_err(|error| error.to_string())?,
        FilterReduction::SetUnion,
    )
    .map_err(|error| error.to_string())?;
    assert_ne!(
        consumer.binding_id(),
        runtime_filters[0].consumer.binding_id()
    );
    assert_ne!(
        consumer.channel_id(),
        runtime_filters[0].consumer.channel_id()
    );
    let installed =
        super::runtime_filter_consumer_contract(&consumer).map_err(|source| source.to_string())?;
    let mut filters = runtime_filters.as_slice().to_vec();
    filters.push(FilterConsumerAtExpr {
        expr_id: definition,
        consumer: consumer.clone(),
    });
    let rebuilt = rebuild(
        program,
        with_kind(
            program,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                runtime_filters: filters.into(),
                residuals: residuals.clone(),
                limit: *limit,
            },
        ),
        Additions {
            requirements: vec![requirement(consumer.binding_id())],
            units: vec![unit.unit],
            ..Default::default()
        },
    )?;
    Ok((rebuilt, scan, installed))
}

#[test]
fn b3_each_actual_input_contributes_and_the_empty_input_closes_its_own_rf_partition() {
    use crate::exec::operators::hashjoin::{
        JoinParticipants,
        compiled_hash_join::{
            CompiledHashJoinPlan, CompiledJoinFrame, CompiledJoinInputSinkFactory,
            frame_fixture_chunks,
        },
        rpc_runtime_filter::WorkerRuntimeFilterProducerFactory,
    };
    use crate::exec::pipeline::{step::NextStep, test_driver::TestDriver};
    use crate::runtime::mem_tracker::MemTracker;
    use std::num::NonZeroUsize;
    for (null_safe, null_semantics, complete_empty) in [
        (false, FilterNullSemantics::NeverMatches, true),
        (true, FilterNullSemantics::NullSafeEqual, true),
        (false, FilterNullSemantics::NeverMatches, false),
    ] {
        let mut packages = packages(&super::join_tests::single_plan_with_dop(
            hash_spec(null_safe),
            &LEFT_ROWS,
            &RIGHT_ROWS,
            3,
        ));
        let base = compile(packages.remove(&SINGLE).unwrap(), 3, true);
        let producer = membership_producer(11, null_semantics);
        let StaticFilterContract::Membership { canonical, .. } = producer.contract().clone() else {
            unreachable!()
        };
        let program = join_with_producers(&base, vec![(0, producer.clone())]).unwrap();
        let recording = Arc::new(RecordingProducer::default());
        let installed = execution::RuntimeFilterProducerContract::membership(
            execution::RuntimeFilterBindingId::new(11),
            execution::RuntimeFilterChannelId::new(11),
            declared_membership_contract(
                FunctionValueType::new(DataType::Int64, true),
                execution::RuntimeFilterNullSemantics::from_canonical(null_semantics),
            ),
        )
        .unwrap();
        let session = Arc::new(FakeSession {
            producers: BTreeMap::from([(11, Arc::clone(&recording))]),
            installed_producers: BTreeMap::from([(11, installed)]),
            ..FakeSession::default()
        });
        let capable: execution::RuntimeFilterSessionRef = session.clone();
        let plan = Arc::new(CompiledHashJoinPlan::try_new(&program, join_node(&program)).unwrap());
        let rf = Arc::new(
            WorkerRuntimeFilterProducerFactory::from_compiled(
                &[(0, super::runtime_filter_producer(&producer).unwrap())],
                plan.eq_null_safe(),
                |_| Ok(DataType::Int64),
                capable,
                2,
            )
            .unwrap(),
        );
        let declaration = Arc::new(CompiledJoinFrame::new(
            Arc::clone(&program),
            plan,
            JoinParticipants {
                inputs: 2,
                finalizers: NonZeroUsize::new(3).unwrap(),
                probes: 2,
                tails: 0,
            },
            None,
        ));
        let runtime = RuntimeState::default();
        let error = runtime.error_state();
        let tracker = MemTracker::new_root("B3 exact E runtime-filter partitions");
        let construction = super::aggregate_fixture::runtime_construction_factory(
            Arc::clone(&tracker),
            Arc::clone(&error),
        );
        let factory = CompiledJoinInputSinkFactory::new(
            Arc::clone(&declaration),
            Arc::clone(&error),
            Some(rf),
        );
        let mut inputs: Vec<_> = (0..2).map(|id| factory.create(2, id)).collect();
        for input in &mut inputs {
            input.set_mem_tracker(Arc::clone(&tracker));
            input.set_construction_factory(Arc::clone(&construction));
            input.prepare().unwrap();
            input.bind_runtime_state(&runtime).unwrap();
            assert!(
                session.opened.lock().unwrap().is_empty(),
                "prepare leaves RF producer capabilities dormant"
            );
        }
        for input in &mut inputs {
            input.activate(&runtime).unwrap();
        }
        assert_eq!(session.opened.lock().unwrap().len(), 2);
        assert!(
            session
                .opened
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.local_partition_count() == 2)
        );
        let chunks = frame_fixture_chunks(&program, &construction).unwrap();
        let mut data = TestDriver::new(inputs[0].as_mut(), &runtime);
        data.accept_without_output(chunks.into_iter().next().unwrap())
            .unwrap();
        data.signal_eos().unwrap();
        assert!(matches!(
            data.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        drop(data);
        assert!(
            !recording
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, ProducerEvent::Close { partition: 1, .. })),
            "unstarted E cannot become empty completion"
        );
        if !complete_empty {
            let frame = declaration.prepared().unwrap();
            frame.completion.withdraw(0).unwrap();
            frame.completion.withdraw(1).unwrap();
            for input in &mut inputs {
                input.begin_exit().unwrap();
                input.close().unwrap();
            }
            let events = recording.events.lock().unwrap();
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, ProducerEvent::Close { partition: 1, .. }))
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        event,
                        ProducerEvent::Fail(
                            execution::RuntimeFilterProducerFailure::UpstreamUnavailable
                        )
                    ))
                    .count(),
                1
            );
            assert!(frame.completion.published().unwrap().is_none());
            assert!(runtime.error().is_none());
            continue;
        }
        let mut empty = TestDriver::new(inputs[1].as_mut(), &runtime);
        empty.signal_eos().unwrap();
        assert!(matches!(
            empty.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        drop(empty);
        let events = recording.events.lock().unwrap();
        let mut values = BTreeSet::new();
        let mut contains_null = false;
        for event in events.iter() {
            if let ProducerEvent::Submit {
                partition,
                sequence,
                contribution,
            } = event
            {
                assert_eq!((*partition, *sequence), (0, 0));
                let decoded = execution::contribution::decode_contribution(
                    contribution.canonical_bytes(),
                    &contribution.contract_digest(),
                    execution::contribution::ContributionCodecExpectation::membership(
                        &DataType::Int64,
                        canonical.digest(),
                    ),
                    usize::MAX,
                )
                .unwrap();
                let execution::contribution::RuntimeFilterContribution::Membership(domain) =
                    decoded
                else {
                    panic!("original membership contribution");
                };
                let execution::contribution::MembershipValues::Int64(submitted) = domain.values()
                else {
                    panic!("original signed Int64 keys");
                };
                values.extend(submitted.iter().copied());
                contains_null |= domain.contains_null();
            }
        }
        assert_eq!(values, (0..17).collect());
        assert!(contains_null);
        let mut closes = events
            .iter()
            .filter_map(|event| match event {
                ProducerEvent::Close {
                    partition,
                    sequence,
                } => Some((*partition, *sequence)),
                _ => None,
            })
            .collect::<Vec<_>>();
        closes.sort();
        assert_eq!(closes, vec![(0, 1), (1, 0)]);
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ProducerEvent::Fail(_)))
        );
        drop(events);
        assert!(
            declaration
                .prepared()
                .unwrap()
                .completion
                .published()
                .unwrap()
                .is_none(),
            "E/RF completion does not manufacture K Ready"
        );
        for input in &mut inputs {
            input.begin_exit().unwrap();
            input.close().unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn b3_input_keeps_required_key_row_failure_and_fails_rf_without_empty_completion() {
    use crate::exec::operators::hashjoin::{
        JoinParticipants,
        compiled_hash_join::{
            CompiledHashJoinPlan, CompiledJoinFrame, CompiledJoinInputSinkFactory,
            frame_fixture_chunks,
        },
        rpc_runtime_filter::WorkerRuntimeFilterProducerFactory,
    };
    use crate::exec::pipeline::{operator::ExitProgress, test_driver::TestDriver};
    use crate::runtime::mem_tracker::MemTracker;
    use std::num::NonZeroUsize;
    let mut packages = packages(&overflow_plan(Overflow::BuildKey));
    let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let producer = membership_producer(11, FilterNullSemantics::NeverMatches);
    let program = join_with_producers(&base, vec![(0, producer.clone())]).unwrap();
    let recording = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(11, &recording)]);
    let capable: execution::RuntimeFilterSessionRef = session.clone();
    let plan = Arc::new(CompiledHashJoinPlan::try_new(&program, join_node(&program)).unwrap());
    let rf = Arc::new(
        WorkerRuntimeFilterProducerFactory::from_compiled(
            &[(0, super::runtime_filter_producer(&producer).unwrap())],
            plan.eq_null_safe(),
            |_| Ok(DataType::Int64),
            capable,
            1,
        )
        .unwrap(),
    );
    let declaration = Arc::new(CompiledJoinFrame::new(
        Arc::clone(&program),
        plan,
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
        None,
    ));
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = MemTracker::new_root("B3 original required key error and RF failure");
    let construction = super::aggregate_fixture::runtime_construction_factory(
        Arc::clone(&tracker),
        Arc::clone(&error),
    );
    let factory =
        CompiledJoinInputSinkFactory::new(Arc::clone(&declaration), Arc::clone(&error), Some(rf));
    let mut input = factory.create(1, 0);
    input.set_mem_tracker(Arc::clone(&tracker));
    input.set_construction_factory(Arc::clone(&construction));
    input.prepare().unwrap();
    input.bind_runtime_state(&runtime).unwrap();
    input.activate(&runtime).unwrap();
    let frame = declaration.prepared().unwrap();
    let source = frame_fixture_chunks(&program, &construction)
        .unwrap()
        .remove(0);
    let mut driver = TestDriver::new(input.as_mut(), &runtime);
    let original = driver.input_without_output(source).unwrap_err();
    assert!(
        matches!(
            original.cause(),
            crate::runtime::task::ExecutionFailureCause::RequiredRow(_)
        ),
        "{original:?}"
    );
    assert!(
        original.to_string().contains("Arithmetic overflow"),
        "{original}"
    );
    drop(driver);
    input.begin_exit().unwrap();
    assert!(matches!(
        input.observe_exit().progress,
        ExitProgress::Exited
    ));
    input.close().unwrap();
    assert_eq!(frame.completion.check().unwrap_err(), original);
    assert_eq!(runtime.error().unwrap(), original);
    assert_eq!(
        *recording.events.lock().unwrap(),
        vec![ProducerEvent::Fail(
            execution::RuntimeFilterProducerFailure::ExecutionFailed
        )]
    );
    assert!(frame.completion.published().is_err());
}

/// The CompleteOnce live subscription publishes exactly one final version;
/// the test chooses the batch boundary without clocks or background writers.
#[derive(Default)]
struct ControlledLiveSubscription {
    publication: Mutex<Option<Arc<execution::RuntimeFilterSnapshot>>>,
    terminal: Mutex<Option<execution::LiveTerminal>>,
    polls: Mutex<Vec<Option<execution::LogicalVersion>>>,
}
impl ControlledLiveSubscription {
    fn publish(&self, values: &[i64]) {
        let execution::SnapshotAcquireOutcome::Published(snapshot) = accepting(7, values) else {
            unreachable!()
        };
        *self.publication.lock().unwrap() = Some(snapshot);
        *self.terminal.lock().unwrap() = Some(execution::LiveTerminal::Completed);
    }
    fn terminate(&self, terminal: execution::LiveTerminal) {
        *self.terminal.lock().unwrap() = Some(terminal);
    }
}
impl execution::NonBlockingLiveSubscription for ControlledLiveSubscription {
    fn snapshot(&self) -> Option<Arc<execution::RuntimeFilterSnapshot>> {
        self.publication.lock().unwrap().clone()
    }
    fn poll_after(
        &self,
        observed: Option<execution::LogicalVersion>,
    ) -> execution::LivePollOutcome {
        self.polls.lock().unwrap().push(observed);
        let snapshot = self.publication.lock().unwrap().clone();
        let terminal = *self.terminal.lock().unwrap();
        match snapshot {
            Some(snapshot) if observed.is_none() => {
                execution::LivePollOutcome::Updated { snapshot, terminal }
            }
            snapshot => execution::LivePollOutcome::Idle {
                latest_version: snapshot.map(|snapshot| snapshot.logical_version()),
                terminal,
            },
        }
    }
}
fn live_consumer(binding_id: u32) -> StaticFilterConsumer {
    StaticFilterConsumer::try_new(
        binding_id,
        binding_id,
        FilterConsumerActivation::NonBlockingLive {
            late_apply: FilterLateApplyGranularity::Batch,
        },
        membership(&DataType::Int64, FilterNullSemantics::NeverMatches),
        FilterReduction::SetUnion,
    )
    .unwrap()
}

#[test]
fn compiled_scan_installs_final_membership_as_batch_live() {
    for dop in [1, 2] {
        let program = scan_with_consumers(dop, vec![(live_consumer(7), V0_OUTPUT)]).unwrap();
        let op = FixtureScanOp::new(input(&program), false);
        let subscription = Arc::new(ControlledLiveSubscription::default());
        subscription.publish(&[8, 20]);
        let session = FakeSession::live(subscription);
        let output = ResultSinkBuffer::new();
        prepare_scan(
            &program,
            &op,
            &output,
            state(Some(session.clone()), Duration::ZERO, None),
            Arc::new(NoopTaskEventSink),
        )
        .unwrap()
        .start()
        .join()
        .unwrap();
        assert_eq!(
            sorted_rows(&output.take_chunks()),
            expected(|value, _| [8, 20].contains(&value))
        );
        assert_eq!(op.claims(), 1);
        assert_eq!(op.closes(), 1);
        let requests = session.subscribed.lock().unwrap();
        assert_eq!(
            requests.as_slice(),
            &[
                super::super::runtime_filter::runtime_filter_consumer_contract(&live_consumer(7))
                    .unwrap()
            ]
        );
    }
}

/// The real compiled membership processor consumes the scan/probe root over
/// each caller-owned batch. The original graph and root identities are reused.
fn live_batch_outputs(
    program: &Arc<LocalProgram>,
    node: ProgramNodeId,
    root: ProgramRootRef,
    owner: &'static str,
    chunks: Vec<Chunk>,
    between: impl FnOnce(&ControlledLiveSubscription),
) -> Vec<Chunk> {
    use crate::exec::operators::runtime_filter::{
        CompiledRuntimeFilterConsumers, WorkerRuntimeFilterProcessorFactory,
    };
    use crate::exec::pipeline::test_driver::TestDriver;
    let subscription = Arc::new(ControlledLiveSubscription::default());
    let session = FakeSession::live(subscription.clone());
    let runtime = state(Some(session.clone()), Duration::ZERO, None);
    let contract =
        super::super::runtime_filter::runtime_filter_consumer_contract(&live_consumer(7)).unwrap();
    let consumers = Arc::new(
        CompiledRuntimeFilterConsumers::try_new(
            owner,
            program.clone(),
            node,
            vec![(root, contract.clone())],
            runtime.error_state(),
        )
        .unwrap(),
    );
    let factory = WorkerRuntimeFilterProcessorFactory::new_compiled(7, consumers.clone());
    let mut operator = factory.create(1, 0);
    let tracker = crate::runtime::mem_tracker::MemTracker::new_root("live membership construction");
    operator.set_mem_tracker(tracker.clone());
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker,
        runtime.error_state(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&runtime).unwrap();
    operator.activate(&runtime).unwrap();
    assert!(consumers.state().gate_deadline().is_none());
    let mut driver = TestDriver::new(operator.as_mut(), &runtime);
    let mut input = chunks.into_iter();
    let first = input.next().unwrap();
    let expected_first = int64_rows(std::slice::from_ref(&first));
    let mut output = driver.input_and_collect(first).unwrap();
    assert_eq!(
        int64_rows(&output),
        expected_first,
        "the first batch precedes the final snapshot"
    );
    between(&subscription);
    for chunk in input {
        output.extend(driver.input_and_collect(chunk).unwrap());
    }
    driver.signal_eos().unwrap();
    output.extend(driver.collect_until_finished().unwrap());
    drop(driver);
    operator.close().unwrap();
    assert_eq!(session.subscribed.lock().unwrap().as_slice(), &[contract]);
    assert!(!subscription.polls.lock().unwrap().is_empty());
    output
}

#[test]
fn compiled_scan_live_membership_changes_only_the_next_batch_and_terminal_passes_through() {
    let program = scan_with_consumers(1, vec![(live_consumer(7), V0_OUTPUT)]).unwrap();
    let scan = *program.scan_inputs().keys().next().unwrap();
    let root = scan_consumer_root(&program, scan);
    let output = live_batch_outputs(
        &program,
        scan,
        root,
        "Scan",
        input(&program),
        |subscription| subscription.publish(&[20]),
    );
    // Direct scan output is (v0,v1), before the fixture's projection.
    assert_eq!(
        int64_rows(&output),
        vec![
            vec![Some(1), Some(10)],
            vec![Some(8), Some(80)],
            vec![Some(9), Some(90)],
            vec![Some(20), Some(200)]
        ]
    );
    for terminal in [
        execution::LiveTerminal::Unavailable(execution::UnavailableReason::ProducerFailed),
        execution::LiveTerminal::Cancelled,
        execution::LiveTerminal::CompletedWithoutArtifact,
    ] {
        let original = input(&program);
        let expected = int64_rows(&original);
        assert_eq!(
            int64_rows(&live_batch_outputs(
                &program,
                scan,
                root,
                "Scan",
                original,
                |subscription| subscription.terminate(terminal)
            )),
            expected
        );
    }
}

fn probe_batches(program: &Arc<LocalProgram>) -> Vec<Chunk> {
    let join = join_node(program);
    let ProgramNodeKind::Join { left_layout, .. } = program.graph().nodes()[join.index()].kind()
    else {
        unreachable!()
    };
    let schema = crate::exec::chunk::ChunkSchema::from_compiled_layout(left_layout).unwrap();
    LEFT_ROWS
        .chunks(4)
        .map(|rows| {
            Chunk::try_new_with_chunk_schema(
                arrow::record_batch::RecordBatch::try_new(
                    left_layout.schema().clone(),
                    vec![
                        Arc::new(arrow::array::Int64Array::from(
                            rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                        )),
                        Arc::new(arrow::array::Int64Array::from(
                            rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                        )),
                    ],
                )
                .unwrap(),
                schema.clone(),
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn compiled_probe_live_membership_keeps_the_unfiltered_join_result() {
    let program = join_with_probe_consumers(&single_join(false), vec![live_consumer(7)]).unwrap();
    let join = join_node(&program);
    let root = probe_root(&program, join, 0);
    let build_keys = RIGHT_ROWS
        .iter()
        .filter_map(|row| row.0)
        .collect::<Vec<_>>();
    let output = live_batch_outputs(
        &program,
        join,
        root,
        "Join",
        probe_batches(&program),
        |subscription| subscription.publish(&build_keys),
    );
    let filtered = int64_rows(&output)
        .into_iter()
        .map(|row| (row[0], row[1]))
        .collect::<Vec<_>>();
    let expected_probe = LEFT_ROWS[..4]
        .iter()
        .copied()
        .chain(
            LEFT_ROWS[4..]
                .iter()
                .copied()
                .filter(|row| row.0.is_some_and(|key| build_keys.contains(&key))),
        )
        .collect::<Vec<_>>();
    assert_eq!(
        filtered, expected_probe,
        "the probe's next batch consumes the final membership"
    );
    assert!(
        filtered.len() < LEFT_ROWS.len(),
        "the probe fixture actually filters rows"
    );
    let expected = sorted(oracle(hash_spec(false), &LEFT_ROWS, &RIGHT_ROWS));
    assert_eq!(
        sorted(oracle(hash_spec(false), &filtered, &RIGHT_ROWS)),
        expected
    );
    // The published final snapshot is also installed through the real join builder.
    let subscription = Arc::new(ControlledLiveSubscription::default());
    subscription.publish(&build_keys);
    assert_eq!(
        run_join(&program, FakeSession::live(subscription)).unwrap(),
        expected
    );
    for terminal in [
        execution::LiveTerminal::Unavailable(execution::UnavailableReason::ProducerFailed),
        execution::LiveTerminal::Cancelled,
        execution::LiveTerminal::CompletedWithoutArtifact,
    ] {
        let original = probe_batches(&program);
        let original_rows = int64_rows(&original);
        let output = live_batch_outputs(&program, join, root, "Join", original, |subscription| {
            subscription.terminate(terminal)
        });
        assert_eq!(int64_rows(&output), original_rows);
        let subscription = Arc::new(ControlledLiveSubscription::default());
        subscription.terminate(terminal);
        assert_eq!(
            run_join(&program, FakeSession::live(subscription)).unwrap(),
            expected
        );
    }
}

#[test]
fn compiled_probe_live_membership_disregards_a_retained_artifact_after_failure() {
    let program = join_with_probe_consumers(&single_join(false), vec![live_consumer(7)]).unwrap();
    let join = join_node(&program);
    let root = probe_root(&program, join, 0);
    let build_keys = RIGHT_ROWS
        .iter()
        .filter_map(|row| row.0)
        .collect::<Vec<_>>();

    for terminal in [
        execution::LiveTerminal::Unavailable(execution::UnavailableReason::ProducerFailed),
        execution::LiveTerminal::Cancelled,
    ] {
        let original = probe_batches(&program);
        let original_rows = int64_rows(&original);
        let output = live_batch_outputs(&program, join, root, "Join", original, |subscription| {
            subscription.publish(&build_keys);
            subscription.terminate(terminal);
        });
        assert_eq!(int64_rows(&output), original_rows);
    }
}
