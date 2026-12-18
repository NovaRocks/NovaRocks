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

//! Provide explicit expression occurrences and relational claims for validation and publication.

use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::{BoundFunction, ExprKind, PhysicalCallRequest, RootOrdinal};
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompileControlError,
    CompilePhase, ControlShape, EvaluationDemand, EvaluationRegionId, ExpressionControlFlow,
    ExpressionEffectContext, ExpressionEvaluationRegion, ExpressionInvocation, ExpressionUseId,
    FunctionInstanceState, FunctionNullBehavior, GuardKind, ObservableEffects, PureCompileControl,
    RegionGuard,
};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
pub struct Control {
    pub stop: Option<CompileControlError>,
    pub positive_only: bool,
    pub observations: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.observations.lock().unwrap().push((phase, units));
        if let Some(error) = self.stop.clone()
            && (!self.positive_only || units > 0)
        {
            return Err(error);
        }
        Ok(())
    }
}
pub fn properties() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}
pub fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    }
}
pub fn boolean() -> ValueType {
    ValueType::new(DataType::Boolean, true)
}
pub fn integer() -> ValueType {
    ValueType::new(DataType::Int64, false)
}
pub fn function(kind: FunctionKind, result_type: ValueType) -> BoundFunction {
    BoundFunction {
        function_id: FunctionId::try_new("fixture/frozen-calls/exact-id").unwrap(),
        overload: FunctionOverloadId::try_new("fixture/frozen-calls/exact-overload").unwrap(),
        kind,
        argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        result_type,
        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: match kind {
                FunctionKind::Scalar | FunctionKind::Table => FunctionIntrinsicRowError::NoRowError,
                FunctionKind::Aggregate | FunctionKind::Window => {
                    FunctionIntrinsicRowError::NotRowEvaluated
                }
            },
            semantic_parameters: Box::default(),
        }),
    }
}
pub fn declared_effects(kind: FunctionKind, scope: CallProofScope) -> CallEffects {
    CallEffects {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: match kind {
            FunctionKind::Scalar | FunctionKind::Table => FunctionIntrinsicRowError::NoRowError,
            FunctionKind::Aggregate | FunctionKind::Window => {
                FunctionIntrinsicRowError::NotRowEvaluated
            }
        },
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: match kind {
            FunctionKind::Scalar => ArgumentControl::Eager,
            FunctionKind::Aggregate => ArgumentControl::Aggregate,
            FunctionKind::Window => ArgumentControl::Window,
            FunctionKind::Table => ArgumentControl::Table,
        },
        instance_state: match kind {
            FunctionKind::Scalar => FunctionInstanceState::None,
            FunctionKind::Aggregate => FunctionInstanceState::AggregateInstance,
            FunctionKind::Window => FunctionInstanceState::WindowPartition,
            FunctionKind::Table => FunctionInstanceState::TableInstance,
        },
        observable_effects: ObservableEffects::NONE,
        environment: Box::default(),
        proof_scope: scope,
    }
}
pub fn context(id: u32, domain: u32, demand: EvaluationDemand) -> ExpressionEffectContext {
    ExpressionEffectContext {
        use_id: ExpressionUseId::new(id),
        region: EvaluationRegionId::new(domain),
        demand,
    }
}
pub fn domain(id: u32) -> ExpressionEvaluationRegion {
    ExpressionEvaluationRegion {
        id: EvaluationRegionId::new(id),
        parent: None,
        guard: None,
    }
}
pub fn install_node(
    builder: &mut FragmentBuilder,
    node: NodeId,
    inputs: Vec<NodeId>,
    columns: Vec<ValueId>,
    kind: NodeKind,
) {
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            required_inputs: vec![properties(); inputs.len()].into_boxed_slice(),
            inputs: inputs.into_boxed_slice(),
            output_properties: properties(),
            output: OutputPort {
                node,
                columns: columns.into_boxed_slice(),
            },
            kind,
        })
        .unwrap();
}
// The zero-argument fixture is requested without a result constraint. This
// source record is authored before emission, independently of selected metadata.
pub fn zero_argument_request() -> PhysicalCallRequest {
    PhysicalCallRequest {
        json_path: None,
        arguments: Box::default(),
        logical_argument_count: 0,
        expected_result_type: None,
    }
}

// Keep only Fragment as the fact authority. NodeId below identifies the fixed
// fixture's scalar source, not another expression or invocation namespace.
pub struct Fixture {
    pub fragment: Fragment,
    pub primary: NodeId,
}
impl Fixture {
    pub fn unit(&self) -> &novarocks_expression_types::BoundExprSet {
        self.fragment.unit(self.primary).unwrap()
    }
    pub fn claims(
        &self,
    ) -> &BTreeMap<ExpressionUseId, novarocks_expression_types::ExpressionCallClaim> {
        self.unit().claims()
    }
    pub fn relations(&self) -> &BTreeMap<PhysicalCallSite, FrozenPhysicalCall> {
        self.fragment.calls().entries()
    }
    pub fn checked(&self) -> Result<&FrozenFragmentCalls, FrozenCallError> {
        self.fragment
            .calls()
            .validate_fragment(&self.fragment, &Control::default())?;
        Ok(self.fragment.calls())
    }
    // Only these private fixtures create their unit with a pure construction
    // lifetime. Recursive type/CV handles below retain their actual source.
    // This is not a clone API for host-created production units.
    pub fn candidate_unit(
        &self,
        edit: impl FnOnce(&mut novarocks_expression_types::UnitParts),
    ) -> Result<novarocks_expression_types::BoundExprSet, novarocks_expression_types::UnitError>
    {
        let source = self.unit();
        let mut parts = novarocks_expression_types::UnitParts::new(
            source.ports().into(),
            source.definitions().into(),
            source.roots().into(),
            source.root_use_ids().into(),
            source.control_flow().clone(),
            source.claims().clone(),
            source.requests().clone(),
        );
        edit(&mut parts);
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)?;
        let result = novarocks_expression_types::BoundExprSet::try_from_parts_in(
            parts,
            unit_limits(),
            &mut work,
        );
        if matches!(
            result,
            Err(novarocks_expression_types::UnitError::Control(_))
        ) {
            return result;
        }
        work.finish()?;
        result
    }

    pub fn candidate_relations(
        &self,
        edit: impl FnOnce(&mut Vec<FrozenPhysicalCall>),
    ) -> Result<Fragment, FrozenCallError> {
        let mut calls = self.relations().values().cloned().collect();
        edit(&mut calls);
        self.fragment
            .clone()
            .with_calls_observed(calls, &Control::default())
    }
}
pub fn unit_limits() -> novarocks_expression_types::UnitLimits {
    novarocks_expression_types::UnitLimits {
        expression_semantic_depth: PlanLimits::FROZEN.expression_semantic_depth,
    }
}
// A borrowed membership view for already-authored dense local definitions.
// It is not an arena, identity mint, source store or global adapter.
pub struct FixtureDefinitions<'a>(pub(crate) &'a [novarocks_expression_types::ExprNode]);
impl novarocks_scalar_types::ExpressionDefinitionMembership<ExprId> for FixtureDefinitions<'_> {
    fn definition_count(&self) -> usize {
        self.0.len()
    }
    fn contains_definition(&self, id: ExprId) -> bool {
        self.0
            .get(id.get() as usize)
            .is_some_and(|node| node.id == id)
    }
}
pub fn scalar_claim(
    current: ExpressionEffectContext,
) -> novarocks_expression_types::ExpressionCallClaim {
    novarocks_expression_types::ExpressionCallClaim {
        context: current,
        effects: declared_effects(FunctionKind::Scalar, CallProofScope::Region(current.region)),
        decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        temporal_source: None,
    }
}
pub fn make_unit(
    definitions: Vec<novarocks_expression_types::ExprNode>,
    roots: Vec<novarocks_expression_types::ExprRoot>,
    root_uses: Vec<ExpressionUseId>,
    regions: Vec<ExpressionEvaluationRegion>,
    invocations: Vec<ExpressionInvocation<ExprId>>,
    claims: BTreeMap<ExpressionUseId, novarocks_expression_types::ExpressionCallClaim>,
    requests: BTreeMap<ExprId, novarocks_expression_types::PhysicalCallRequest>,
) -> novarocks_expression_types::BoundExprSet {
    let control = Control::default();
    let flow = ExpressionControlFlow::try_new(
        regions,
        invocations,
        &FixtureDefinitions(&definitions),
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let parts = novarocks_expression_types::UnitParts::new(
        Box::default(),
        definitions.into_boxed_slice(),
        roots.into_boxed_slice(),
        root_uses.into_boxed_slice(),
        flow,
        claims,
        requests,
    );
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let unit = novarocks_expression_types::BoundExprSet::try_from_parts_in(
        parts,
        unit_limits(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    unit
}
pub fn leaf_unit(
    count: usize,
    scalar: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> novarocks_expression_types::BoundExprSet {
    assert_ne!(count, 0, "zero rows use the genuinely empty source fixture");
    let ty = if scalar { boolean() } else { integer() };
    let definition = ExprId::new(0);
    let definitions = vec![novarocks_expression_types::ExprNode {
        id: definition,
        lambda_scope: None,
        ty: ty.clone(),
        kind: if scalar {
            ExprKind::FunctionCall {
                function: function(FunctionKind::Scalar, ty),
                args: Box::default(),
            }
        } else {
            fixture_constants.i64(17, &ty)
        },
    }];
    let mut roots = Vec::new();
    let mut root_uses = Vec::new();
    let mut invocations = Vec::new();
    let mut claims = BTreeMap::new();
    for ordinal in 0..count {
        let id = match ordinal {
            0 => 0,
            1 => u32::MAX,
            other => u32::try_from(other - 1).unwrap(),
        };
        let current = context(
            id,
            if ordinal % 2 == 0 { 0 } else { u32::MAX },
            EvaluationDemand::Value,
        );
        roots.push(novarocks_expression_types::ExprRoot {
            definition,
            demand: EvaluationDemand::Value,
            scope: novarocks_expression_types::RootScope::AllPorts,
        });
        root_uses.push(current.use_id);
        invocations.push(ExpressionInvocation {
            context: current,
            definition,
            control: ControlShape::Eager,
            arguments: Box::default(),
        });
        if scalar {
            claims.insert(current.use_id, scalar_claim(current));
        }
    }
    let regions = if count == 1 {
        vec![domain(0)]
    } else {
        vec![domain(0), domain(u32::MAX)]
    };
    let requests = if scalar {
        BTreeMap::from([(definition, zero_argument_request())])
    } else {
        BTreeMap::new()
    };
    make_unit(
        definitions,
        roots,
        root_uses,
        regions,
        invocations,
        claims,
        requests,
    )
}
pub fn add_values(
    builder: &mut FragmentBuilder,
    count: usize,
    scalar: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let ty = if scalar { boolean() } else { integer() };
    let value = builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let unit = leaf_unit(count, scalar, fixture_constants);
    install_node(
        builder,
        node,
        vec![],
        vec![value],
        NodeKind::Values {
            rows: (0..count)
                .map(|ordinal| Box::from([RootOrdinal::new(u32::try_from(ordinal).unwrap())]))
                .collect(),
        },
    );
    builder
        .install_unit(node, std::sync::Arc::new(unit))
        .unwrap();
    node
}
pub fn empty_fixture() -> Fixture {
    let mut builder = FragmentBuilder::new(FragmentId::new(u32::MAX));
    let node = builder.reserve_node_id().unwrap();
    install_node(
        &mut builder,
        node,
        vec![],
        vec![],
        NodeKind::Values {
            rows: Box::default(),
        },
    );
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(vec![], &Control::default())
        .unwrap()
        .with_calls_observed(vec![], &Control::default())
        .unwrap();
    Fixture {
        fragment,
        primary: node,
    }
}
pub fn scalar_fixture(
    count: usize,
    fragment_id: u32,
    constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Fixture {
    let mut builder = FragmentBuilder::new(FragmentId::new(fragment_id));
    let node = add_values(&mut builder, count, true, constants);
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(vec![], &Control::default())
        .unwrap()
        .with_calls_observed(vec![], &Control::default())
        .unwrap();
    Fixture {
        fragment,
        primary: node,
    }
}

pub fn case_fixture(constants: &mut crate::testkit::constant_fixture::ConstantFixture) -> Fixture {
    let mut builder = FragmentBuilder::new(FragmentId::new(31));
    let node = builder.reserve_node_id().unwrap();
    let definition = ExprId::new(0);
    let otherwise = ExprId::new(1);
    let case = ExprId::new(2);
    let definitions = vec![
        novarocks_expression_types::ExprNode {
            id: definition,
            lambda_scope: None,
            ty: boolean(),
            kind: ExprKind::FunctionCall {
                function: function(FunctionKind::Scalar, boolean()),
                args: Box::default(),
            },
        },
        novarocks_expression_types::ExprNode {
            id: otherwise,
            lambda_scope: None,
            ty: boolean(),
            kind: constants.boolean(false, &boolean()),
        },
        novarocks_expression_types::ExprNode {
            id: case,
            lambda_scope: None,
            ty: boolean(),
            kind: ExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: Box::from([(definition, definition)]),
                else_expr: Some(otherwise),
            },
        },
    ];
    let regions = vec![
        domain(0),
        ExpressionEvaluationRegion {
            id: EvaluationRegionId::new(12),
            parent: Some(EvaluationRegionId::new(0)),
            guard: Some(RegionGuard {
                owner: ExpressionUseId::new(9),
                kind: GuardKind::CaseWhen { arm: 0 },
            }),
        },
        ExpressionEvaluationRegion {
            id: EvaluationRegionId::new(10),
            parent: Some(EvaluationRegionId::new(0)),
            guard: Some(RegionGuard {
                owner: ExpressionUseId::new(9),
                kind: GuardKind::CaseThen { arm: 0 },
            }),
        },
        ExpressionEvaluationRegion {
            id: EvaluationRegionId::new(11),
            parent: Some(EvaluationRegionId::new(0)),
            guard: Some(RegionGuard {
                owner: ExpressionUseId::new(9),
                kind: GuardKind::CaseElse,
            }),
        },
    ];
    let first = context(0, 12, EvaluationDemand::Value);
    let then = context(u32::MAX, 10, EvaluationDemand::Value);
    let unit = make_unit(
        definitions,
        vec![novarocks_expression_types::ExprRoot {
            definition: case,
            demand: EvaluationDemand::Value,
            scope: novarocks_expression_types::RootScope::AllPorts,
        }],
        vec![ExpressionUseId::new(9)],
        regions,
        vec![
            ExpressionInvocation {
                context: context(9, 0, EvaluationDemand::Value),
                definition: case,
                control: ControlShape::Case {
                    simple: false,
                    arms: 1,
                    has_else: true,
                },
                arguments: Box::from([first.use_id, then.use_id, ExpressionUseId::new(2)]),
            },
            ExpressionInvocation {
                context: first,
                definition,
                control: ControlShape::Eager,
                arguments: Box::default(),
            },
            ExpressionInvocation {
                context: then,
                definition,
                control: ControlShape::Eager,
                arguments: Box::default(),
            },
            ExpressionInvocation {
                context: context(2, 11, EvaluationDemand::Value),
                definition: otherwise,
                control: ControlShape::Eager,
                arguments: Box::default(),
            },
        ],
        BTreeMap::from([
            (first.use_id, scalar_claim(first)),
            (then.use_id, scalar_claim(then)),
        ]),
        BTreeMap::from([(definition, zero_argument_request())]),
    );
    let output = builder
        .add_value(
            boolean(),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    install_node(
        &mut builder,
        node,
        vec![],
        vec![output],
        NodeKind::Values {
            rows: Box::from([Box::from([RootOrdinal::new(0)])]),
        },
    );
    builder
        .install_unit(node, std::sync::Arc::new(unit))
        .unwrap();
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            dop(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(vec![], &Control::default())
        .unwrap()
        .with_calls_observed(vec![], &Control::default())
        .unwrap();
    Fixture {
        fragment,
        primary: node,
    }
}

pub fn special_fixture(
    constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Fixture {
    special_fixture_with_rows(1, constants).unwrap()
}
// The rejection belongs at real relation installation. Return it instead of
// storing a parallel invalid table in an otherwise published Fixture.
pub fn special_fixture_with_rows(
    input_rows: usize,
    constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Result<Fixture, FrozenCallError> {
    let mut builder = FragmentBuilder::new(FragmentId::new(41));
    let input = add_values(&mut builder, input_rows, false, constants);
    let aggregate = builder.reserve_node_id().unwrap();
    let mut outputs = Vec::new();
    let mut aggregate_calls = Vec::new();
    for id in [0, u32::MAX] {
        let id = AggregateCallId::new(id);
        let output = builder
            .add_value(integer(), ValueOrigin::AggregateResult { call: id })
            .unwrap();
        outputs.push(output);
        aggregate_calls.push(AggregateCall {
            filter_root: None,
            id,
            binding: AggregateBinding {
                function: function(FunctionKind::Aggregate, integer()),
                phase: AggregatePhase::Single,
                logical_argument_count: 0,
                merge_state: Some(crate::AggregateMergeBinding {
                    state_interpretation: None,
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                    intermediate_type: ValueType::new(DataType::Binary, false),
                    state_format: AggregateStateFormatId::try_new("fixture/count/state-v1")
                        .unwrap(),
                }),
            },
            arguments: Box::default(),
            distinct: false,
            order_by: Box::default(),
            output,
        });
    }
    install_node(
        &mut builder,
        aggregate,
        vec![input],
        outputs.clone(),
        NodeKind::Aggregate {
            group_by: Box::default(),
            calls: aggregate_calls.into_boxed_slice(),
            grouping: AggregateGrouping::Complete,
        },
    );
    let window = builder.reserve_node_id().unwrap();
    let output = builder
        .add_value(
            integer(),
            ValueOrigin::NodeOutput {
                node: window,
                output_ordinal: u32::try_from(outputs.len()).unwrap(),
            },
        )
        .unwrap();
    outputs.push(output);
    install_node(
        &mut builder,
        window,
        vec![aggregate],
        outputs,
        NodeKind::Window(WindowSpec {
            partition_by: Box::default(),
            order_by: Box::default(),
            calls: Box::from([WindowCallSpec {
                binding: function(FunctionKind::Window, integer()),
                distinct: false,
                arguments: Box::default(),
                order_by: Box::default(),
                frame: None,
                ignore_nulls: false,
                aggregate_binding: None,
                output,
            }]),
        }),
    );
    let table = builder.reserve_node_id().unwrap();
    let output = builder
        .add_value(
            integer(),
            ValueOrigin::NodeOutput {
                node: table,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let fields = function(FunctionKind::Table, integer());
    install_node(
        &mut builder,
        table,
        vec![window],
        vec![output],
        NodeKind::TableFunction {
            function: BoundTableFunction {
                function_id: fields.function_id,
                overload: fields.overload,
                argument_types: fields.argument_types,
                result_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                    integer(),
                ])),
                legacy_metadata: fields.legacy_metadata,
            },
            arguments: Box::default(),
            outputs: Box::from([TableFunctionOutput::FunctionResult {
                result_ordinal: 0,
                value: output,
            }]),
            left_outer: false,
        },
    );
    // This is the original public construction layer for pending relational
    // declarations; finish_definition retains its full local property gate.
    let fragment = builder
        .finish_structure(
            table,
            FragmentSink::Noop,
            dop(),
            PlanLimits::FROZEN,
            &Control::default(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let sites = [
        (
            PhysicalCallSite::Aggregate {
                node: aggregate,
                call: 0,
            },
            FunctionKind::Aggregate,
            0,
        ),
        (
            PhysicalCallSite::Aggregate {
                node: aggregate,
                call: 1,
            },
            FunctionKind::Aggregate,
            u32::MAX,
        ),
        (
            PhysicalCallSite::Window {
                node: window,
                call: 0,
            },
            FunctionKind::Window,
            71,
        ),
        (
            PhysicalCallSite::Table { node: table },
            FunctionKind::Table,
            89,
        ),
    ];
    let requests = sites
        .iter()
        .map(|(site, _, _)| (*site, zero_argument_request()))
        .collect();
    let fragment = fragment
        .with_call_requests_observed(requests, &Control::default())
        .unwrap();
    let calls = sites
        .into_iter()
        .map(|(site, kind, id)| {
            let current = novarocks_scalar_types::RelationEffectContext::call(
                novarocks_scalar_types::RelationCallId::new(id),
            );
            FrozenPhysicalCall {
                site,
                context: current,
                materialized_writer_input: None,
                effects: declared_effects(kind, CallProofScope::Relation(current.identity)),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            }
        })
        .collect();
    let fragment = fragment.with_calls_observed(calls, &Control::default())?;
    Ok(Fixture {
        fragment,
        primary: input,
    })
}

pub fn wide_relation_fixture(count: usize) -> Fixture {
    let mut builder = FragmentBuilder::new(FragmentId::new(71));
    let input = builder.reserve_node_id().unwrap();
    install_node(
        &mut builder,
        input,
        vec![],
        vec![],
        NodeKind::Values {
            rows: Box::from([Box::default()]),
        },
    );
    let aggregate = builder.reserve_node_id().unwrap();
    let mut outputs = Vec::new();
    let mut specifications = Vec::new();
    let mut requests = Vec::new();
    let mut calls = Vec::new();
    for ordinal in 0..count {
        let id = u32::try_from(ordinal).unwrap();
        let call = AggregateCallId::new(id);
        let output = builder
            .add_value(integer(), ValueOrigin::AggregateResult { call })
            .unwrap();
        outputs.push(output);
        specifications.push(AggregateCall {
            filter_root: None,
            id: call,
            binding: AggregateBinding {
                function: function(FunctionKind::Aggregate, integer()),
                phase: AggregatePhase::Single,
                logical_argument_count: 0,
                merge_state: Some(crate::AggregateMergeBinding {
                    state_interpretation: None,
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                    intermediate_type: ValueType::new(DataType::Binary, false),
                    state_format: AggregateStateFormatId::try_new("fixture/count/state-v1")
                        .unwrap(),
                }),
            },
            arguments: Box::default(),
            distinct: false,
            order_by: Box::default(),
            output,
        });
        let site = PhysicalCallSite::Aggregate {
            node: aggregate,
            call: id,
        };
        requests.push((site, zero_argument_request()));
        let context = novarocks_scalar_types::RelationEffectContext::call(
            novarocks_scalar_types::RelationCallId::new(id),
        );
        calls.push(FrozenPhysicalCall {
            site,
            context,
            materialized_writer_input: None,
            effects: declared_effects(
                FunctionKind::Aggregate,
                CallProofScope::Relation(context.identity),
            ),
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        });
    }
    install_node(
        &mut builder,
        aggregate,
        vec![input],
        outputs,
        NodeKind::Aggregate {
            group_by: Box::default(),
            calls: specifications.into_boxed_slice(),
            grouping: AggregateGrouping::Complete,
        },
    );
    let fragment = builder
        .finish_structure(
            aggregate,
            FragmentSink::Noop,
            dop(),
            PlanLimits::FROZEN,
            &Control::default(),
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(requests, &Control::default())
        .unwrap()
        .with_calls_observed(calls, &Control::default())
        .unwrap();
    Fixture {
        fragment,
        primary: input,
    }
}
