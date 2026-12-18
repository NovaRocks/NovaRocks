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

//! Inspect the additional extraction charge after the unit has accounted for its own environment.

use super::*;
use crate::*;
use novarocks_expression_types::{
    BoundFunction, DefinitionControl, ExprKind, ExpressionCallClaim, RootScope,
};
use novarocks_scalar_types::*;
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
#[test]
fn extraction_additional_items_do_not_count_unit_owned_environment_again() {
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(0),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let mut builder = FragmentBuilder::new(FragmentId::new(991));
    let node = builder.reserve_node_id().unwrap();
    let ty = ValueType::new(arrow_schema::DataType::Int64, false);
    let draft = builder.unit(node).unwrap();
    let definition = draft
        .add(
            None,
            ty.clone(),
            ExprKind::FunctionCall {
                function: BoundFunction::from_exact_signature(
                    FunctionId::try_new("fixture/preallocation/timezone-length").unwrap(),
                    FunctionOverloadId::try_new("fixture/preallocation/zero-to-i64").unwrap(),
                    FunctionKind::Scalar,
                    TypedFactSlice::from_pure_boxed(Box::default()),
                    ty.clone(),
                ),
                args: Box::default(),
            },
        )
        .unwrap();
    draft
        .definition_control(
            definition,
            DefinitionControl {
                shape: ControlShape::Eager,
                temporal_sources: None,
            },
        )
        .unwrap();
    draft
        .request(
            definition,
            PhysicalCallRequest {
                json_path: None,
                arguments: Box::default(),
                logical_argument_count: 0,
                expected_result_type: None,
            },
        )
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
        .unwrap();
    let value = builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([root])]),
            },
        })
        .unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let sealed = draft.seal(vec![], &mut work).unwrap();
    let invocation = sealed.uses()[&sealed.root_use_ids()[0]].context;
    let claims = BTreeMap::from([(
        invocation.use_id,
        ExpressionCallClaim {
            context: invocation,
            effects: CallEffects {
                value_stability: FunctionVolatility::Stable,
                own_row_error: FunctionIntrinsicRowError::NoRowError,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::CalledOnNull,
                argument_control: ArgumentControl::Eager,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment: Box::from([reference]),
                proof_scope: CallProofScope::Region(invocation.region),
            },
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            temporal_source: None,
        },
    )]);
    let unit = sealed.finish(claims, &mut work).unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
    let fragment = builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    let pruning = FrozenFragmentPruning::try_new(fragment.id(), vec![], &Control).unwrap();
    let admission = FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    };
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            constants: ConstantPools::empty(),

            version: PlanVersionId::try_new([29; 16]).unwrap(),
            fragment: fragment.clone(),
            pruning: pruning.clone(),
            cuts: FragmentCuts::default(),
            result: None,
            parameters: parameters.clone(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            layouts: BTreeMap::new(),
            annotations: Box::default(),
        },
        admission,
        &Control,
    )
    .unwrap();
    let mut plan = PlanBuilder::new(package.version()).with_semantic_parameters(parameters);
    plan.add_fragment(fragment.clone()).unwrap();
    let plan = plan.finish_observed(&Control).unwrap();
    let extracted = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &BTreeMap::from([(fragment.id(), pruning)]),
        &BTreeMap::from([(fragment.id(), admission)]),
        &Control,
    )
    .unwrap();
    assert_eq!(extracted[&fragment.id()].fragment(), package.fragment());
    let counts = visit_fragment_parameter_references(&fragment, &Control, |_| {}).unwrap();
    assert_eq!(counts.total, 1);
    assert!(fragment.calls().entries().is_empty());
    assert_eq!(
        fragment
            .unit(node)
            .unwrap()
            .claims()
            .values()
            .map(|claim| claim.effects.environment.len())
            .sum::<usize>(),
        1
    );
    // The full source already owns this one scalar environment reference.
    // No external relation/intrinsic item remains to add to that source.
    // Red on the extracted current production expression: left=1/right=0.
    assert_eq!(parameter_preallocation_items(&fragment, counts), 0);
}
