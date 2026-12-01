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

use super::*;
use crate::{
    BoundFunction, EdgeDestination, EdgeKind, EdgePartitioning, EdgeSource, FragmentBuilder,
    FragmentOutputPort, FunctionArgumentEvaluation, FunctionArgumentType, FunctionFailureBehavior,
    FunctionId, FunctionIntrinsicRowError, FunctionKind, FunctionOverloadId, FunctionVolatility,
    HashJoinCondition, JoinDistribution, JoinKey, JoinKind, JoinSide, LegacyBindingMetadata,
    PhysicalCallRequest, PhysicalProperties, PipelineDopDomain, PlanVersionId, RootScope,
    StagePlacementPolicy, StaticFunctionArgument, ValueType,
};
use arrow_schema::DataType;
use novarocks_expression_contract::{DefinitionControl, ExpressionCallClaim};
use novarocks_type_contract::{
    ArgumentControl, CallEffects, CallProofScope, CompilePhase, ControlShape,
    DecimalOverflowPolicy, EvaluationDemand, FunctionArgumentTypes, FunctionInstanceState,
    FunctionNullBehavior, JSON_CANONICAL_VIEW_FUNCTION_ID, JoinKeyMatch, ObservableEffects,
    PureCompileControl, ValueLogicalType, owned_resources::layout::LayoutResourceError,
};
use std::sync::{Arc, Mutex};

const WIDTH: usize = 300;

#[derive(Default)]
struct Control {
    stop: Option<(usize, CompileControlError)>,
    observed: Mutex<Vec<u32>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut observed = self.observed.lock().unwrap();
        let ordinal = observed.len();
        observed.push(units);
        if let Some((stop, cause)) = &self.stop {
            assert!(
                ordinal <= *stop,
                "late callback replaced the original refusal"
            );
            if ordinal == *stop {
                return Err(cause.clone());
            }
        }
        Ok(())
    }
}

fn key_type(nullable: bool) -> ValueType {
    ValueType::new(DataType::BinaryView, nullable)
}

fn singleton() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn finish(builder: FragmentBuilder, node: NodeId, sink: FragmentSink) -> Fragment {
    builder
        .finish_fixture_definition(
            node,
            sink,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap()
}

fn producer(id: FragmentId, edge: EdgeId) -> (Fragment, Box<[ValueId]>) {
    let mut builder = FragmentBuilder::new(id);
    let values = builder.reserve_node_id().unwrap();
    let json =
        ValueType::try_with_logical_type(DataType::LargeBinary, false, ValueLogicalType::Json)
            .unwrap();
    let mut columns = (0..WIDTH)
        .map(|ordinal| {
            let ty = if ordinal + 1 == WIDTH {
                json.clone()
            } else {
                key_type(false)
            };
            builder
                .add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node: values,
                        output_ordinal: ordinal.try_into().unwrap(),
                    },
                )
                .unwrap()
        })
        .collect::<Box<[_]>>();
    builder
        .add_values(values, Box::default(), columns.clone())
        .unwrap();

    let project = builder.reserve_node_id().unwrap();
    let mut projection = Vec::new();
    for &column in &columns[..WIDTH - 1] {
        let expr = builder
            .define(project, key_type(false), crate::ExprKind::input(column))
            .unwrap();
        let root =
            builder.root_definition(project, expr, EvaluationDemand::Value, RootScope::Port(0));
        projection.push((root, column));
    }
    let definition = builder
        .define(
            project,
            json.clone(),
            crate::ExprKind::input(columns[WIDTH - 1]),
        )
        .unwrap();
    let key = builder
        .define(
            project,
            key_type(false),
            crate::ExprKind::FunctionCall {
                function: BoundFunction {
                    function_id: FunctionId::try_new(JSON_CANONICAL_VIEW_FUNCTION_ID).unwrap(),
                    overload: FunctionOverloadId::try_new(
                        "builtin.scalar/__json_canonical_key_view/(json)->binary;strict;legacy",
                    )
                    .unwrap(),
                    kind: FunctionKind::Scalar,
                    argument_types: FunctionArgumentTypes::from_pure_boxed(Box::from([
                        FunctionArgumentType::Value(json.clone()),
                    ])),
                    result_type: key_type(false),
                    legacy_metadata: Some(LegacyBindingMetadata {
                        volatility: FunctionVolatility::Immutable,
                        argument_evaluation: FunctionArgumentEvaluation::Eager,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        intrinsic_row_error: FunctionIntrinsicRowError::MayRaise,
                        semantic_parameters: Box::default(),
                    }),
                },
                args: Box::from([definition]),
            },
        )
        .unwrap();
    let root = builder.root_definition(project, key, EvaluationDemand::Value, RootScope::Port(0));
    let output = builder
        .add_value(
            key_type(false),
            ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    columns[WIDTH - 1] = output;
    projection.push((root, output));
    builder
        .add_project(
            project,
            values,
            projection.into_boxed_slice(),
            columns.clone(),
        )
        .unwrap();

    let ports = builder.node_ports(project).unwrap();
    let mut draft = builder.take_unit_builder(project).unwrap();
    draft
        .definition_control(
            key,
            DefinitionControl {
                shape: ControlShape::Eager,
                temporal_sources: None,
            },
        )
        .unwrap();
    draft
        .request(
            key,
            PhysicalCallRequest {
                json_path: None,
                arguments: Box::from([StaticFunctionArgument::Value {
                    value_type: json,
                    constant: None,
                }]),
                logical_argument_count: 1,
                expected_result_type: None,
            },
        )
        .unwrap();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let sealed = draft.seal(ports, &mut work).unwrap();
    let use_id = *sealed.root_use_ids().last().unwrap();
    let context = sealed.uses()[&use_id].context;
    let unit = sealed
        .finish(
            BTreeMap::from([(
                use_id,
                ExpressionCallClaim {
                    context,
                    effects: CallEffects {
                        value_stability: FunctionVolatility::Immutable,
                        own_row_error: FunctionIntrinsicRowError::MayRaise,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        null_behavior: FunctionNullBehavior::CalledOnNull,
                        argument_control: ArgumentControl::Eager,
                        instance_state: FunctionInstanceState::None,
                        observable_effects: ObservableEffects::NONE,
                        environment: Box::default(),
                        proof_scope: CallProofScope::Region(context.region),
                    },
                    decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                    temporal_source: None,
                },
            )]),
            &mut work,
        )
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(project, Arc::new(unit)).unwrap();
    (
        finish(builder, project, FragmentSink::Stream { edge }),
        columns,
    )
}

fn plan(widen_last_key: bool) -> PhysicalPlan {
    let mut fragments = BTreeMap::new();
    let mut edges = BTreeMap::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(3));
    let join = builder.reserve_node_id().unwrap();
    let mut roots = Vec::new();
    let mut inputs = Vec::new();
    for ordinal in 0..2 {
        let edge = EdgeId::new(ordinal);
        let source = FragmentId::new(ordinal);
        let (fragment, projection) = producer(source, edge);
        assert!(fragments.insert(source, fragment).is_none());
        let node = builder.reserve_node_id().unwrap();
        let nullable = ordinal == 1 && widen_last_key;
        let mut imported = Vec::new();
        let mut mapping = Vec::new();
        for (position, &source_value) in projection.iter().enumerate() {
            let value = builder
                .add_value(
                    key_type(nullable && position + 1 == WIDTH),
                    ValueOrigin::ExchangeImport { edge, source_value },
                )
                .unwrap();
            imported.push(value);
            mapping.push((source_value, value));
        }
        builder
            .add_exchange_source(
                node,
                edge,
                mapping.clone().into_boxed_slice(),
                imported.clone().into_boxed_slice(),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        let contract = Edge {
            id: edge,
            kind: EdgeKind::Stream,
            role: crate::OutputRole::Relational,
            delivery: crate::DeliveryRequirement::DemandDriven,
            source: EdgeSource {
                fragment: source,
                projection,
                port: FragmentOutputPort::Root,
            },
            destination: EdgeDestination {
                fragment: builder.id(),
                node,
                receive_mapping: mapping.into_boxed_slice(),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        };
        assert!(edges.insert(edge, contract).is_none());
        let value = builder
            .define(
                join,
                key_type(nullable),
                crate::ExprKind::input(imported[WIDTH - 1]),
            )
            .unwrap();
        roots.push(builder.root_definition(
            join,
            value,
            EvaluationDemand::Value,
            RootScope::Port(ordinal),
        ));
        inputs.push(node);
    }
    builder
        .add_join(
            join,
            inputs.try_into().unwrap(),
            Box::from([singleton(), singleton()]),
            Box::default(),
            Distribution::Singleton,
            NodeKind::HashJoin {
                kind: JoinKind::Inner,
                condition: HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: roots[0],
                        right: roots[1],
                        null_safe: false,
                        match_relation: JoinKeyMatch::JsonCanonical,
                    }]),
                    residual: None,
                },
                build_side: JoinSide::Right,
                distribution: JoinDistribution::Singleton,
                null_extended: Box::default(),
            },
        )
        .unwrap();
    let id = builder.id();
    assert!(
        fragments
            .insert(id, finish(builder, join, FragmentSink::Noop))
            .is_none()
    );
    // Both variants keep the exact original edge wiring. The JSON proof
    // independently rejects the nullable widening on the second key.
    PhysicalPlan::from(crate::plan::PhysicalPlanParts {
        constants: crate::ConstantPools::empty(),
        parameters: novarocks_type_contract::SemanticParameters::default(),
        version: PlanVersionId::try_new([67; 16]).unwrap(),
        fragments,
        edges,
        write_layouts: BTreeMap::new(),
        runtime_filters: BTreeMap::new(),
        result_port: None,
        required: crate::RequiredContracts::default(),
        annotations: Box::default(),
    })
}

fn observed(
    plan: &PhysicalPlan,
    control: &Control,
) -> (Result<(), CompileControlError>, ValidationContext) {
    let mut errors = ValidationContext::new();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let result = validate_json_join_key_lineage_in(plan, &mut errors, &mut work);
    (result, errors)
}

#[test]
fn json_lineage_keeps_late_cut_control_and_exact_type_on_replay() {
    let exact = plan(false);
    let no_fuel = crate::PlanLimits {
        plan_semantic_trace_work: 0,
        ..crate::PlanLimits::FROZEN
    };
    crate::validate_plan_with_limits(&exact, no_fuel).unwrap();
    let recording = Control::default();
    let (result, errors) = observed(&exact, &recording);
    assert_eq!(result, Ok(()));
    assert!(errors.is_empty());
    let events = recording.observed.lock().unwrap();
    let stop = events.len() - 2;
    assert!(events[..stop].contains(&256) && events[stop] != 0);
    drop(events);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::from_domain(LayoutResourceError::SourceModel),
    ] {
        let control = Control {
            stop: Some((stop, cause.clone())),
            ..Control::default()
        };
        let (result, errors) = observed(&exact, &control);
        assert_eq!(result, Err(cause));
        assert!(errors.is_empty());
    }
    let (result, errors) = observed(&exact, &Control::default());
    assert_eq!(result, Ok(()));
    assert!(errors.is_empty());

    let widened = plan(true);
    let outer = crate::validate_plan_with_limits(&widened, no_fuel).unwrap_err();
    assert_eq!(outer.errors().len(), 1, "{outer}");
    assert_eq!(
        outer.errors()[0].message(),
        "JSON hash join key does not arrive from the exact canonical projection"
    );
    let (result, errors) = observed(&widened, &Control::default());
    assert_eq!(result, Ok(()));
    assert!(
        ValidationErrors::from_collector(errors)
            .to_string()
            .contains("JSON hash join key does not arrive from the exact canonical projection")
    );
}

#[test]
fn edge_projection_and_receive_mapping_keep_the_original_late_control() {
    let plan = plan(false);
    assert!(plan.edges().values().all(|edge| {
        edge.source.projection.len() == WIDTH && edge.destination.receive_mapping.len() == WIDTH
    }));
    let run = |control: &Control| {
        let mut errors = ValidationContext::new();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
        let result = validate_edges_in(&plan, &mut errors, &mut work);
        assert!(errors.is_empty());
        result
    };
    let original = Control::default();
    run(&original).unwrap();
    let expected = original.observed.into_inner().unwrap();
    let last_mapping = expected.len() - 1;
    assert!(expected[..last_mapping].contains(&256));
    assert!(expected[last_mapping] > 0);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::from_domain(LayoutResourceError::SourceModel),
    ] {
        let control = Control {
            stop: Some((last_mapping, cause.clone())),
            ..Control::default()
        };
        assert_eq!(run(&control), Err(cause));
        assert_eq!(control.observed.into_inner().unwrap(), expected);
    }
    let replay = Control::default();
    run(&replay).unwrap();
    assert_eq!(replay.observed.into_inner().unwrap(), expected);
}
