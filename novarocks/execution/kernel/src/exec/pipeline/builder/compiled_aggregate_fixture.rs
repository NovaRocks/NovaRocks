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

//! Physical-plan authoring of real aggregate calls for compiled-path tests.
//!
//! Every binding comes from the real builtin resolver, never a forged one.
//! Each aggregate call site carries what the FE would freeze for it:
//! - its original request: the logical argument types in every phase, never
//!   a state type;
//! - its own actual relation-call context, independent of expression uses;
//! - its frozen effects, obtained from a fresh preparation by the installed
//!   owner with the same inputs the BE compiler later uses.
//!
//! Scalar roots are sealed by the original SDK through each actual node draft.
//! Fresh relation claims are installed before the complete plan is published.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{BoundFunction, ExprKind, PhysicalCallRequest, RootScope};
use novarocks_functions::{
    AggregateKernelPhase, AggregatePreparationOptions, CallEffectInput,
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionBindingRequest,
    FunctionBindingSelection, FunctionId, FunctionKind, FunctionResultType, InstalledPureKernel,
    PureCallPreparation, PureEngineFunctionCatalog, PureKernelAbi, ScopedRelationalEffects,
};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{KernelAbiVersion, LocalProgram};
use novarocks_physical_plan::{
    AggregateBinding, AggregateCall, AggregateCallId, AggregateGrouping, AggregatePhase,
    Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource, Fragment,
    FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentSink, FrozenCallError,
    FrozenFragmentCalls, FrozenPhysicalCall, FunctionArgumentType, HashDefinition,
    HashPartitionScheme, NodeId, NodeKind, OutputPort, PartitionCountDomain,
    PartitionCountParameter, PartitionCountParameterId, PartitionSpaceId, PhysicalCallBinding,
    PhysicalCallSite, PhysicalNode, PhysicalPlan, PhysicalProperties, PipelineDopDomain,
    PropertyProofProjectionLimits, RowMultiplicity, StaticFunctionArgument, ValueId, ValueOrigin,
    extract_fragment_packages,
};
use novarocks_scalar_types::{
    CallProofScope, CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    ExpressionEffects, FunctionValueType, RelationCallId, RelationEffectContext,
    SemanticParameters,
};

use super::family_fixture::{FixtureControl, constant_policy};
use crate::exec::chunk::Chunk;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution_with_profiler;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::endpoint::{RuntimeEndpoint, TaskDestination};
use crate::runtime::exchange::online_unit;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::instance::TaskSinkAssignment;
use crate::runtime::task::io::{ExchangeFrameTransmitter, NoopTaskEventSink};
use crate::runtime::task::sink::materialize_compiled_sink;

/// The frozen decimal policy every fixture call authors explicitly.
pub(crate) const POLICY: DecimalOverflowPolicy = DecimalOverflowPolicy::ReportError;

/// Direct operator fixtures install the same original tracker/control host as
/// pipeline preparation; the representation profile has one production owner.
pub(crate) fn runtime_construction_factory(
    tracker: Arc<crate::runtime::layout_probe::LayoutProbe>,
    error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
) -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker,
        error,
    )
    .expect("original operator construction host is installed")
}

/// A sealed subset of the real builtin catalogue holding exactly the named
/// aggregate owners with their installed ABIs.
pub(crate) fn aggregate_catalog(owners: &[(&str, PureKernelAbi)]) -> PureEngineFunctionCatalog {
    let actual = crate::test_catalogue::metadata(&[&crate::test_catalogue::AggregateFunctions]);
    let mut builder = EngineFunctionCatalogBuilder::new();
    for (name, _) in owners {
        builder
            .register(
                actual
                    .definition(name, FunctionKind::Aggregate)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
    }
    let mut installed = Vec::new();
    for (name, abi) in owners {
        let declaration = actual
            .definition(name, FunctionKind::Aggregate)
            .unwrap()
            .binding_declaration()
            .unwrap();
        let mut has_abi = false;
        for overload in declaration.overloads() {
            let implementation = actual
                .pure_overload_declaration_observed(
                    declaration.function_id(),
                    FunctionKind::Aggregate,
                    &overload.identity,
                    &FixtureControl,
                )
                .unwrap()
                .implementation()
                .clone();
            has_abi |= implementation.abi == *abi;
            installed.push(InstalledPureKernel {
                function: declaration.function_id().clone(),
                kind: FunctionKind::Aggregate,
                implementation,
                aggregate_state_format: Some(
                    overload.aggregate.as_ref().unwrap().state_format.clone(),
                ),
            });
        }
        assert!(has_abi, "{name} must install {abi:?}");
    }
    builder.seal_pure(installed).unwrap()
}

/// COUNT, MIN and MAX: the owners Stage 1 runs.
pub(crate) fn extrema_catalog() -> PureEngineFunctionCatalog {
    aggregate_catalog(&[
        ("count", PureKernelAbi::AggregateWindowV1),
        ("min", PureKernelAbi::AggregateWindowV1),
        ("max", PureKernelAbi::AggregateWindowV1),
    ])
}

/// One resolved aggregate selection, from the real resolver.
#[derive(Clone, Debug)]
pub(crate) struct Bound {
    pub function_id: FunctionId,
    pub selected: FunctionBindingSelection,
    pub semantics: novarocks_functions::FunctionSemantics,
    pub state_interpretation: Option<Arc<novarocks_scalar_types::AggregateStateInterpretation>>,
}

impl Bound {
    pub(crate) fn result_type(&self) -> FunctionValueType {
        match &self.selected.result_type {
            FunctionResultType::Scalar(value) => value.clone(),
            other => panic!("aggregate result is scalar, got {other:?}"),
        }
    }
    pub(crate) fn intermediate_type(&self) -> FunctionValueType {
        self.selected
            .aggregate
            .as_ref()
            .expect("aggregate selection")
            .intermediate_type
            .clone()
    }
    /// The value type a call in `phase` emits.
    pub(crate) fn output_type(&self, phase: AggregatePhase) -> FunctionValueType {
        if phase.produces_final_result() {
            self.result_type()
        } else {
            self.intermediate_type()
        }
    }
    pub(crate) fn binding(&self, phase: AggregatePhase) -> AggregateBinding {
        // The plan is published through its original producer facts, as the
        // FE does; the package's frozen calls stay the only effect authority.
        let mut function = BoundFunction::from_exact_signature(
            self.function_id.clone(),
            self.selected.overload.clone(),
            FunctionKind::Aggregate,
            self.selected.argument_types.clone(),
            self.result_type(),
        );
        function.legacy_metadata = Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: self.semantics.volatility,
            argument_evaluation: self.semantics.argument_evaluation,
            failure_behavior: self.semantics.failure_behavior,
            intrinsic_row_error: self.semantics.intrinsic_row_error,
            semantic_parameters: Box::default(),
        });
        AggregateBinding {
            function,
            phase,
            logical_argument_count: u32::try_from(self.selected.argument_types.len()).unwrap(),
            merge_state: self.selected.aggregate.as_ref().map(|aggregate| {
                novarocks_physical_plan::AggregateMergeBinding {
                    state_interpretation: self.state_interpretation.as_deref().cloned(),
                    state_argument_contract: aggregate.state_argument_contract,
                    intermediate_type: aggregate.intermediate_type.clone(),
                    state_format: aggregate.state_format.clone(),
                }
            }),
        }
    }
}

pub(crate) fn bind(
    catalog: &PureEngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionValueType],
) -> Bound {
    let mut request = arguments
        .iter()
        .map(|value_type| FunctionArgument::Value {
            value_type: value_type.clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    if name == "reduce_agg" {
        for _ in 0..2 {
            request.push(FunctionArgument::Lambda {
                parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    arguments.to_vec().into_boxed_slice(),
                ),
                result_type: arguments[0].clone(),
            });
        }
    }
    let request = FunctionBindingRequest {
        arguments: &request,
        logical_argument_count: request.len(),
        expected_result_type: None,
    };
    let metadata = catalog.metadata();
    let bound = if name == "multi_distinct_count" {
        metadata.resolve_distinct_aggregate("count", request, &FixtureControl)
    } else {
        metadata.resolve_bound_trusted(name, FunctionKind::Aggregate, request, &FixtureControl)
    }
    .unwrap_or_else(|error| panic!("{name} binds: {error}"));
    Bound {
        function_id: bound.function_id,
        selected: bound.selected,
        semantics: bound.semantics,
        state_interpretation: None,
    }
}

pub(crate) fn kernel_phase(phase: AggregatePhase) -> AggregateKernelPhase {
    match phase {
        AggregatePhase::Single => AggregateKernelPhase::Single,
        AggregatePhase::Partial => AggregateKernelPhase::Partial,
        AggregatePhase::Intermediate => AggregateKernelPhase::Intermediate,
        AggregatePhase::Final => AggregateKernelPhase::Final,
    }
}

/// One aggregate call of a fixture node. An update phase reads its logical
/// argument values; a merge phase reads exactly one state value.
pub(crate) struct CallSpec<'a> {
    pub bound: &'a Bound,
    pub phase: AggregatePhase,
    pub id: AggregateCallId,
    pub arguments: Vec<ValueId>,
    pub distinct: bool,
}

/// The output distribution the physical contract derives for an aggregate.
fn aggregate_distribution(input: &Distribution, output: &[ValueId]) -> Distribution {
    match input {
        Distribution::Singleton => Distribution::Singleton,
        // Unequal VARIANT rows are spread one by one, so no key owns a place.
        Distribution::Hash { scheme, .. }
            if scheme.definition.algorithm
                == novarocks_scalar_types::PartitionHashAlgorithm::VariantGroupingV1 =>
        {
            Distribution::Unconstrained
        }
        Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. }
            if keys.iter().all(|key| output.contains(key)) =>
        {
            input.clone()
        }
        _ => Distribution::Unconstrained,
    }
}

/// Add an Aggregate over `input`: the group values pass through as outputs,
/// followed by one output per call.
pub(crate) fn add_aggregate(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    input: NodeId,
    groups: &[ValueId],
    calls: &[CallSpec<'_>],
    grouping: AggregateGrouping,
) -> (NodeId, Vec<ValueId>) {
    add_aggregate_with_empty_groups(builder, input, groups, calls, grouping, &[])
}

/// `empty_groups` exist even if no row arrives.
pub(crate) fn add_aggregate_with_empty_groups(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    input: NodeId,
    groups: &[ValueId],
    calls: &[CallSpec<'_>],
    grouping: AggregateGrouping,
    empty_groups: &[Box<[Option<i64>]>],
) -> (NodeId, Vec<ValueId>) {
    let node = builder.reserve_node_id().unwrap();
    let input_properties = builder.node_output_properties(input).unwrap().clone();
    let group_by = groups
        .iter()
        .map(|value| {
            let ty = builder.value(*value).unwrap().ty.clone();
            let definition = builder
                .unit(node)
                .unwrap()
                .add(None, ty, ExprKind::input(*value))
                .unwrap();
            let root = builder
                .unit(node)
                .unwrap()
                .root(definition, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            (root, *value)
        })
        .collect::<Vec<_>>();
    let mut columns = groups.to_vec();
    let mut physical_calls = Vec::new();
    for call in calls {
        let mut arguments = call
            .arguments
            .iter()
            .map(|value| {
                let ty = builder.value(*value).unwrap().ty.clone();
                let definition = builder
                    .unit(node)
                    .unwrap()
                    .add(None, ty, ExprKind::input(*value))
                    .unwrap();
                builder
                    .unit(node)
                    .unwrap()
                    .root(definition, EvaluationDemand::Value, RootScope::Port(0))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        for (index, argument) in call.bound.selected.argument_types.iter().enumerate() {
            let FunctionArgumentType::Lambda {
                parameter_types,
                result_type,
            } = argument
            else {
                continue;
            };
            // The update returns v, the merge keeps a. Both bodies are
            // evaluated through their own lexical parameter addresses.
            let unit = builder.unit(node).unwrap();
            let lambda = unit.reserve().unwrap();
            let body = unit
                .add(
                    Some(lambda),
                    result_type.clone(),
                    ExprKind::LambdaParameter {
                        lambda,
                        ordinal: u32::from(index == 2),
                    },
                )
                .unwrap();
            unit.insert(
                lambda,
                None,
                result_type.clone(),
                ExprKind::Lambda {
                    parameter_types: parameter_types.to_vec().into_boxed_slice(),
                    body,
                },
            )
            .unwrap();
            arguments.push(
                unit.root(
                    lambda,
                    EvaluationDemand::Value,
                    RootScope::AggregateCallback(index as u32),
                )
                .unwrap(),
            );
        }
        let origin = if call.phase.produces_final_result() {
            ValueOrigin::AggregateResult { call: call.id }
        } else {
            ValueOrigin::AggregateState {
                call: call.id,
                phase: call.phase,
            }
        };
        let output = builder
            .add_value(call.bound.output_type(call.phase), origin)
            .unwrap();
        columns.push(output);
        physical_calls.push(AggregateCall {
            filter_root: None,
            id: call.id,
            binding: call.bound.binding(call.phase),
            arguments: arguments.into_boxed_slice(),
            distinct: call.distinct,
            order_by: Box::default(),
            output,
        });
    }
    let distribution = aggregate_distribution(&input_properties.distribution, &columns);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([input_properties]),
            output_properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: columns.clone().into_boxed_slice(),
            },
            kind: NodeKind::Aggregate {
                group_by: group_by.into_boxed_slice(),
                calls: physical_calls.into_boxed_slice(),
                grouping,
                empty_groups: empty_groups.into(),
            },
        })
        .unwrap();
    (node, columns)
}

/// A Values leaf whose columns have the given complete types and whose rows
/// are literal cells of exactly those types.
pub(crate) fn values(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    node: NodeId,
    types: &[FunctionValueType],
    rows: &[Vec<novarocks_functions::ConstantValue>],
) -> Vec<ValueId> {
    super::family_fixture::values(builder, node, types, rows)
}

pub(crate) fn dop(max: u32) -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max,
        requires_power_of_two: false,
    }
}

/// A exchange hash scheme over `keys`.
pub(crate) fn hash(keys: &[ValueId]) -> Distribution {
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

/// Imports `sources` of `edge` as an ExchangeSource at `node`.
pub(crate) fn receive(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    node: NodeId,
    edge: EdgeId,
    sources: &[(ValueId, FunctionValueType)],
    distribution: impl Fn(&[ValueId]) -> Distribution,
) -> Vec<ValueId> {
    let imports = sources
        .iter()
        .map(|(source, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: *source,
                    },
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
                .map(|(source, _)| *source)
                .zip(imports.iter().copied())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            imports.clone().into_boxed_slice(),
            distribution(&imports),
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    imports
}

pub(crate) fn edge(
    id: EdgeId,
    from: (FragmentId, &[ValueId]),
    to: (FragmentId, NodeId, &[ValueId]),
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
            receive_mapping: from
                .1
                .iter()
                .copied()
                .zip(to.2.iter().copied())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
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

/// Finish a fragment and attach one original request per relational call:
/// its logical argument types, in every phase.
pub(crate) fn finish(
    mut builder: crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    root: NodeId,
    sink: FragmentSink,
    max_dop: u32,
    catalog: &PureEngineFunctionCatalog,
    parameters: &SemanticParameters,
) -> crate::exec::operators::family_fixture::constant_sources::Fragment {
    super::family_fixture::seal_no_call_units(&mut builder);
    let fragment = builder
        .finish_structure(
            root,
            sink,
            dop(max_dop),
            &FixtureControl,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let (fragment, constants) = fragment.into_parts();
    let mut entries = fragment
        .call_requests()
        .entries()
        .iter()
        .map(|(definition, request)| (*definition, request.clone()))
        .collect::<Vec<_>>();
    let mut work = CompileCheckpoints::try_new(&FixtureControl, CompilePhase::Validate).unwrap();
    novarocks_physical_plan::visit_relational_calls_observed::<FrozenCallError>(
        &fragment,
        &mut work,
        |site, binding, _| {
            let PhysicalCallBinding::Aggregate(binding) = binding else {
                panic!("fixture relational calls are aggregates")
            };
            let arguments = binding
                .function
                .argument_types
                .iter()
                .map(|argument| match argument {
                    FunctionArgumentType::Value(value_type) => StaticFunctionArgument::Value {
                        value_type: value_type.clone(),
                        constant: None,
                    },
                    FunctionArgumentType::Lambda {
                        parameter_types,
                        result_type,
                    } => StaticFunctionArgument::Lambda {
                        parameter_types: parameter_types.clone(),
                        result_type: result_type.clone(),
                    },
                    FunctionArgumentType::CandidateGroup { .. } => {
                        panic!("aggregate value channel")
                    }
                })
                .collect();
            entries.push((
                site,
                PhysicalCallRequest {
                    json_path: None,
                    arguments,
                    logical_argument_count: binding.logical_argument_count as usize,
                    expected_result_type: None,
                },
            ));
            Ok(())
        },
    )
    .unwrap();
    work.finish().unwrap();
    let fragment = fragment
        .with_call_requests_observed(entries, &FixtureControl)
        .unwrap();
    let frozen = freeze(&fragment, catalog, parameters);
    let fragment = fragment
        .with_frozen_calls_observed(frozen, &FixtureControl)
        .unwrap();
    crate::exec::operators::family_fixture::constant_sources::Fragment::from_parts(
        fragment, constants,
    )
}

/// Prepare the actual relation table after the same fragment's scalar units are sealed.
fn freeze(
    fragment: &Fragment,
    catalog: &PureEngineFunctionCatalog,
    parameters: &SemanticParameters,
) -> FrozenFragmentCalls {
    let mut sites = Vec::new();
    for node in fragment.nodes().values() {
        let (calls, topn) = match &node.kind {
            NodeKind::Aggregate { calls, .. }
            | NodeKind::RowPattern(novarocks_physical_plan::RowPatternSpec { calls, .. }) => {
                (calls, false)
            }
            NodeKind::TopN {
                reduction: novarocks_physical_plan::TopNReduction::GroupedStates { calls, .. },
                ..
            } => (calls, true),
            _ => continue,
        };
        for ordinal in 0..calls.len() {
            let k = u32::try_from(sites.len()).unwrap();
            let context = RelationEffectContext::call(RelationCallId::new(k));
            let call = u32::try_from(ordinal).unwrap();
            let site = if topn {
                PhysicalCallSite::TopNState {
                    node: node.id,
                    call,
                }
            } else {
                PhysicalCallSite::Aggregate {
                    node: node.id,
                    call,
                }
            };
            sites.push((node.id, call, context, site));
        }
    }
    let mut frozen = Vec::new();
    for (node, ordinal, context, call_site) in sites {
        let calls = match &fragment.nodes()[&node].kind {
            NodeKind::Aggregate { calls, .. }
            | NodeKind::RowPattern(novarocks_physical_plan::RowPatternSpec { calls, .. })
            | NodeKind::TopN {
                reduction: novarocks_physical_plan::TopNReduction::GroupedStates { calls, .. },
                ..
            } => calls,
            _ => unreachable!(),
        };
        let call = &calls[ordinal as usize];
        let binding = &call.binding;
        let selection = Arc::new(FunctionBindingSelection {
            overload: binding.function.overload.clone(),
            argument_types: binding.function.argument_types.clone(),
            result_type: FunctionResultType::Scalar(binding.function.result_type.clone()),
            aggregate: binding.merge_state.as_ref().map(|state| {
                novarocks_functions::AggregateBindingSelection {
                    state_argument_contract: state.state_argument_contract,
                    intermediate_type: state.intermediate_type.clone(),
                    state_format: state.state_format.clone(),
                }
            }),
        });
        let request = binding
            .function
            .argument_types
            .iter()
            .map(|argument| match argument {
                FunctionArgumentType::Value(value_type) => FunctionArgument::Value {
                    value_type: value_type.clone(),
                    constant: None,
                },
                FunctionArgumentType::Lambda {
                    parameter_types,
                    result_type,
                } => FunctionArgument::Lambda {
                    parameter_types: parameter_types.clone(),
                    result_type: result_type.clone(),
                },
                FunctionArgumentType::CandidateGroup { .. } => panic!("aggregate value channel"),
            })
            .collect::<Vec<_>>();
        let unit = fragment.unit(node);
        let argument_uses = call
            .arguments
            .iter()
            .map(|root| {
                Some(
                    unit.expect("an actual aggregate input belongs to its node unit")
                        .root_use(*root)
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let phase = kernel_phase(binding.phase);
        let state_type;
        let (uses, options) = if phase.consumes_logical_arguments() {
            (
                novarocks_functions::CallArgumentUses::SelectedChannels(&argument_uses),
                // A call's frozen effects do not depend on DISTINCT; whether
                // the owner implements DISTINCT is the compiler's preparation.
                AggregatePreparationOptions {
                    state_interpretation: binding.state_interpretation().cloned().map(Arc::new),
                    phase,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: None,
                },
            )
        } else {
            let state_use = argument_uses[0].unwrap();
            state_type = fragment
                .root_expression(node, call.arguments[0])
                .unwrap()
                .ty
                .clone();
            (
                novarocks_functions::CallArgumentUses::AggregateMerge {
                    phase,
                    state_context: unit.unwrap().control_flow().uses()[&state_use]
                        .context
                        .into(),
                    state_input_type: &state_type,
                },
                AggregatePreparationOptions {
                    state_interpretation: binding.state_interpretation().cloned().map(Arc::new),
                    phase,
                    distinct: false,
                    order_keys: Arc::from([]),
                    state_input_type: Some(state_type.clone()),
                },
            )
        };
        let token = catalog
            .prepare_fresh(
                CallEffectInput {
                    context: context.into(),
                    argument_uses: uses,
                    function_id: &binding.function.function_id,
                    kind: FunctionKind::Aggregate,
                    selected: selection.as_ref(),
                    request: FunctionBindingRequest {
                        arguments: &request,
                        logical_argument_count: binding.logical_argument_count as usize,
                        expected_result_type: None,
                    },
                    environment: &[],
                    parameters,
                    decimal_overflow_policy: POLICY,
                    proof_scope: CallProofScope::Relation(context.identity),
                },
                Arc::clone(&selection),
                PureCallPreparation::Aggregate {
                    arguments: ScopedRelationalEffects::primitive(
                        context,
                        ExpressionEffects::PURE_VALUE,
                    ),
                    options,
                },
                &FixtureControl,
            )
            .unwrap_or_else(|error| panic!("fixture aggregate call prepares: {error}"));
        frozen.push(FrozenPhysicalCall {
            materialized_writer_input: None,
            site: call_site,
            context,
            effects: token.call_contract().effects().clone(),
            decimal_overflow_policy: POLICY,
        });
    }
    FrozenFragmentCalls::try_new(fragment, frozen, &FixtureControl)
        .unwrap_or_else(|error| panic!("frozen aggregate calls validate: {error}"))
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

/// Every fragment of `plan` as a checked package with its frozen calls.
pub(crate) fn packages(plan: &PhysicalPlan) -> BTreeMap<FragmentId, FragmentPackage> {
    packages_with_reads(plan, &BTreeMap::new())
}

/// The same aggregate root/call author with explicitly frozen connector reads.
pub(crate) fn packages_with_reads(
    plan: &PhysicalPlan,
    reads: &BTreeMap<
        novarocks_physical_plan::ConnectorReadOccurrenceId,
        novarocks_connector_types::FrozenConnectorRead,
    >,
) -> BTreeMap<FragmentId, FragmentPackage> {
    let admissions = plan
        .fragments()
        .keys()
        .map(|id| (*id, admission()))
        .collect::<BTreeMap<_, _>>();
    extract_fragment_packages(plan, reads, &BTreeMap::new(), &admissions, &FixtureControl)
        .unwrap_or_else(|error| panic!("aggregate packages extract: {error:?}"))
}

pub(crate) fn try_compile(
    package: FragmentPackage,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    result: bool,
) -> Result<Arc<LocalProgram>, String> {
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    try_compile_with_connectors(package, catalog, pipeline_dop, result, &connectors)
}

fn try_compile_with_connectors<E: std::error::Error + 'static>(
    package: FragmentPackage,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    result: bool,
    connectors: &PureConnectorProgramCatalog<E>,
) -> Result<Arc<LocalProgram>, String> {
    let validated = validate_fragment_connectors(Arc::new(package), connectors, &FixtureControl)
        .map_err(|error| error.to_string())?;
    let options = LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
        // Only a Result root has a frozen placement; a stream sink has none.
        root_sink_dop: result.then(|| NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: constant_policy(),
    };
    compile_fragment(validated, catalog, options, &FixtureControl)
        .map(Arc::new)
        .map_err(|error| error.to_string())
}

pub(crate) fn compile(
    package: FragmentPackage,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    result: bool,
) -> Arc<LocalProgram> {
    try_compile(package, catalog, pipeline_dop, result)
        .unwrap_or_else(|error| panic!("aggregate fragment compiles: {error}"))
}

/// Preserve the original compile/options author while admitting the fixture's
/// actual frozen Scan through its existing pure connector catalogue.
pub(crate) fn compile_with_connectors<E: std::error::Error + 'static>(
    package: FragmentPackage,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    result: bool,
    connectors: &PureConnectorProgramCatalog<E>,
) -> Arc<LocalProgram> {
    try_compile_with_connectors(package, catalog, pipeline_dop, result, connectors)
        .unwrap_or_else(|error| panic!("aggregate scan fragment compiles: {error}"))
}

/// Test-only observational decoder bound before delivery to the exact source
/// branch. Actual Unit custody still belongs exclusively to the loopback port.
pub(crate) struct PreparedUnitRecording {
    schema: crate::exec::chunk::ChunkSchemaRef,
    recipe: Arc<online_unit::ExchangeRecipe>,
    factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
}

impl PreparedUnitRecording {
    /// Freeze the same source declaration and ordered branch projection as the
    /// actual sender. Retain finite creator storage, never the source Program.
    pub(crate) fn new(
        program: &LocalProgram,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) -> (i32, Self) {
        let Some(novarocks_local_program::StaticSinkProgram::DataStream { branch, .. }) =
            program.graph().sink()
        else {
            panic!("recording fixture requires its actual DataStream branch");
        };
        let output = program.graph().nodes()[program.graph().root().index()].output_layout();
        let owner = factory.begin_compiled_layout_construction(output).unwrap();
        // Empty columns retain the sender's complete-layout convention,
        // including an actually empty layout carrying count-only rows.
        let projected = output
            .project_by_slots_typed_with_creator(
                branch.output_columns(),
                owner.storage_lifetime(),
                |layout| {
                    owner
                        .request(layout)
                        .map_err(novarocks_local_program::LayoutCreationFailure::Creator)
                },
                &FixtureControl,
            )
            .unwrap();
        let schema = factory.create_compiled_chunk_schema(&projected).unwrap();
        let recipe = online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
        (
            branch.dest_node_id(),
            Self {
                schema,
                recipe,
                factory,
            },
        )
    }

    pub(crate) fn chunks(&self, payload: &[u8]) -> Vec<Chunk> {
        online_unit::decode(&self.recipe, payload, &self.schema, self.factory.as_ref())
            .expect("recorded unit must match its frozen source recipe")
    }
}

/// Delivers every encoded frame to the receive endpoint and counts the rows sent.
pub(crate) struct LoopbackTransmitter {
    unit: Arc<crate::runtime::task::io::exchange::test_support::UnitLoopback>,
    rows: Mutex<
        BTreeMap<
            (
                novarocks_execution_types::TaskIdentity,
                novarocks_execution_types::TaskIdentity,
            ),
            usize,
        >,
    >,
    recordings:
        Mutex<BTreeMap<(novarocks_execution_types::TaskIdentity, i32), Arc<PreparedUnitRecording>>>,
}

impl LoopbackTransmitter {
    pub(crate) fn new(
        unit: Arc<crate::runtime::task::io::exchange::test_support::UnitLoopback>,
    ) -> Arc<Self> {
        Arc::new(Self {
            unit,
            rows: Mutex::default(),
            recordings: Mutex::default(),
        })
    }
    /// Rows `sender` sent to `destination`.
    pub(crate) fn rows(
        &self,
        sender: novarocks_execution_types::TaskIdentity,
        destination: novarocks_execution_types::TaskIdentity,
    ) -> usize {
        self.rows
            .lock()
            .unwrap()
            .get(&(sender, destination))
            .copied()
            .unwrap_or_default()
    }
}

impl ExchangeFrameTransmitter for LoopbackTransmitter {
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
            .map(|chunk| chunk.len())
            .sum::<usize>();
        *self
            .rows
            .lock()
            .unwrap()
            .entry((
                frame.receiver.stream.source().task(),
                frame.receiver.stream.destination(),
            ))
            .or_default() += carried;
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

fn runtime_state() -> Arc<RuntimeState> {
    Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        None,
        Some(crate::runtime::execution_runtime::test_execution_runtime()),
    ))
}

/// Prepare and run one instance of `program`; a failure is returned as text.
pub(crate) fn try_run(
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) -> Result<(), String> {
    try_run_in(
        program,
        sink,
        bindings,
        ScanBindings::default(),
        instance,
        runtime_state(),
        false,
        None,
    )
}

/// Run a stream-connected instance on the same runtime and original Task as
/// its frozen receiver roster and loopback transport.
pub(crate) fn try_run_in_fixture(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
) -> Result<(), String> {
    try_run_in(
        program,
        sink,
        bindings,
        ScanBindings::default(),
        instance,
        fixture.state(instance),
        false,
        None,
    )
}

/// Observe the actual construction and release of this instance’s output.
pub(crate) fn try_run_with_tracker(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    instance: UniqueId,
    tracker: Arc<crate::runtime::layout_probe::LayoutProbe>,
) -> Result<(), String> {
    let original = fixture.state(instance);
    let mut state = Arc::new(RuntimeState::new(
        None,
        None,
        Some(instance),
        Some(fixture.runtime.clone()),
        original.error_state().clone(),
    ));
    Arc::get_mut(&mut state).unwrap().construction_probe = Some(tracker);
    try_run_in(
        program,
        sink,
        bindings,
        ScanBindings::default(),
        instance,
        state,
        true,
        None,
    )
}
/// Run the original compiled pipeline with this instance's exact scan operations.
pub(crate) fn try_run_with_scans(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    scans: ScanBindings,
    instance: UniqueId,
) -> Result<(), String> {
    try_run_in(
        program,
        sink,
        bindings,
        scans,
        instance,
        fixture.state(instance),
        true,
        None,
    )
}

/// Rows one driver of one measured operator received and published.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LaneRows {
    pub operator: String,
    pub pipeline: i32,
    pub ordinal: i32,
    pub drivers: i32,
    pub input: Option<u64>,
    pub output: Option<u64>,
}

/// Run like [`try_run_with_scans`] under a profile private to this instance,
/// and copy the per-driver rows once every driver has exited.
pub(crate) fn try_run_observing_lanes(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    scans: ScanBindings,
    instance: UniqueId,
) -> Result<Vec<LaneRows>, String> {
    let profile = crate::runtime::profile::Profiler::new("Task");
    try_run_in(
        program,
        sink,
        bindings,
        scans,
        instance,
        fixture.state(instance),
        true,
        Some(profile.clone()),
    )?;
    let mut lanes = Vec::new();
    let _ = crate::runtime::operator_stats::project_operator_stats_with_lanes(
        &profile.to_tree(),
        |detail| {
            lanes.push(LaneRows {
                operator: detail.lane.operator.clone(),
                pipeline: detail.lane.pipeline,
                ordinal: detail.lane.ordinal,
                drivers: detail.lane.dop,
                input: detail.input_rows,
                output: detail.output_rows,
            });
        },
    );
    Ok(lanes)
}

fn try_run_in(
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    bindings: ExchangeBindings,
    scans: ScanBindings,
    instance: UniqueId,
    state: Arc<RuntimeState>,
    tracked: bool,
    profiler: Option<crate::runtime::profile::Profiler>,
) -> Result<(), String> {
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    let state = Arc::new(Arc::unwrap_or_clone(state).with_test_query_memory());
    let running = prepare_compiled_program_pipeline_execution_with_profiler(
        Arc::clone(program),
        sink,
        bindings,
        scans,
        crate::runtime::task::CompiledWriterBindings::default(),
        Some((instance.high(), instance.low())),
        profiler,
        dop,
        state,
        Arc::new(NoopTaskEventSink),
    )
    .map_err(|error| error.to_string())?
    .start();
    running.join().map_err(|error| error.to_string())?;
    if tracked {
        assert!(
            running.stopped_fact().is_some(),
            "successful join proves actual driver exit"
        );
    }
    Ok(())
}

/// The single receiver of `program` for `instance`, reachable by its senders.
pub(crate) fn register(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &LocalProgram,
    instance: UniqueId,
    sources: &[UniqueId],
) -> ExchangeBindings {
    assert_eq!(program.exchange_inputs().len(), 1);
    fixture.receivers(program, instance, |_| sources.to_vec())
}

pub(crate) fn destination(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    instance: UniqueId,
    ordinal: u32,
    count: u32,
) -> TaskDestination {
    fixture.destination(instance, ordinal, count)
}

pub(crate) fn stream_sink(
    fixture: &crate::runtime::task::io::exchange::test_support::Fixture,
    program: &Arc<LocalProgram>,
    instance: UniqueId,
    destinations: Vec<TaskDestination>,
    transmitter: &Arc<LoopbackTransmitter>,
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

pub(crate) fn result_sink(
    program: &Arc<LocalProgram>,
    instance: UniqueId,
    output: &ResultSinkBuffer,
) -> Box<dyn OperatorFactory> {
    materialize_compiled_sink(
        program,
        &TaskSinkAssignment::None,
        instance,
        crate::runtime::task::io::exchange::discard_exchange_transmitter(),
        Some(Box::new(ResultSinkFactory::new(output.clone()))),
        None,
        &crate::runtime::execution_runtime::test_execution_runtime(),
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .expect("compiled result sink")
}
