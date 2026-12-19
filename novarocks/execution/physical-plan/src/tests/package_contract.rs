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

//! Inspect unpublished request tables and replace private fragment or plan parts before extraction.

use crate::testkit::package::{
    Control, ParameterClaimSpec, candidate_fixture_unit, extract, fixture_pruning_tables,
    package_admission, package_admissions, package_input, parameter_fragment,
    parameter_fragment_with_claims, parameter_unit, public_read,
};
use crate::testkit::plan::{
    connector_binding, dop, literal_fragment, single_fragment_runtime_filter_bindings, singleton,
    ty, version,
};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    ConnectorReadRelationRecipeDraft, ConnectorValueType, FrozenConnectorScan,
    StaticScanAssignment, TupleDomain,
};
use novarocks_expression_types::{BoundFunction, ExprKind};
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileControlError, CompilePhase,
    FunctionInstanceState, FunctionNullBehavior, ObservableEffects, PureCompileControl,
    SemanticParameterId, SemanticParameterKey, SemanticParameterRef, SemanticParameterValue,
    SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Arc;

mod borrowed_constructor;
fn fixture_parameter_input(plan: &PhysicalPlan, parameters: SemanticParameters) -> PhysicalPlan {
    crate::plan::PhysicalPlanParts {
        constants: plan.constants().clone(),
        parameters,

        version: plan.version(),
        fragments: plan.fragments().clone(),
        edges: plan.edges().clone(),
        runtime_filters: plan.runtime_filters().clone(),
        result_port: plan.result_port().cloned(),
        annotations: plan.annotations().to_vec().into_boxed_slice(),
        write_layouts: Default::default(),
    }
    .into()
}
fn fixture_plan_parameters(plan: &PhysicalPlan, parameters: SemanticParameters) -> PhysicalPlan {
    let plan = fixture_parameter_input(plan, parameters);
    validate_plan(&plan).unwrap();
    plan
}

#[test]
fn extraction_requires_exact_expression_control_fragment_coverage() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut constants,
    );
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    let plan = crate::testkit::constant_fixture::publish_plan(builder, &constants).unwrap();
    let packages = extract(&plan, &BTreeMap::new()).unwrap();
    let package = &packages[&fragment.id()];
    assert_eq!(package.fragment(), &fragment);
    assert!(Arc::ptr_eq(
        package.fragment().nodes()[&fragment.root()]
            .expressions
            .as_ref()
            .unwrap(),
        fragment.nodes()[&fragment.root()]
            .expressions
            .as_ref()
            .unwrap(),
    ));
    // Coverage now belongs to each actual node; no parallel fragment-keyed table exists.
    let mut parts = fragment.clone().into_parts();
    parts.nodes.get_mut(&fragment.root()).unwrap().expressions = None;
    let mut input = package_input(fragment, &mut constants);
    input.fragment = Fragment::from(parts);
    let error = FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err();
    assert!(
        matches!(&error, FragmentPackageError::Structure(_)),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("requires an installed unit"),
        "{error}"
    );
}

fn let_control_fixture(
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, ExprId, ExprId, ExprId) {
    let mut builder = FragmentBuilder::new(FragmentId::new(83));
    let node = builder.reserve_node_id().unwrap();
    let left = builder
        .define(
            node,
            (ty(DataType::Int64, false)).clone(),
            fixture_constants.i64(11, &(ty(DataType::Int64, false))),
        )
        .unwrap();
    let right = builder
        .define(
            node,
            (ty(DataType::Int64, false)).clone(),
            fixture_constants.i64(22, &(ty(DataType::Int64, false))),
        )
        .unwrap();
    let root = builder
        .define(
            node,
            ty(DataType::Int64, false),
            ExprKind::Let {
                value: left,
                body: right,
            },
        )
        .unwrap();
    let outputs = (0..2)
        .map(|ordinal| {
            builder
                .add_value(
                    ty(DataType::Int64, false),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let value_field_root_0 = builder.root_definition(
        node,
        root,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let value_field_root_1 = builder.root_definition(
        node,
        left,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: outputs.into_boxed_slice(),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([value_field_root_0, value_field_root_1])]),
            },
        })
        .unwrap();
    let fragment = builder
        .finish_fixture_definition(
            node,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    (fragment, root, left, right)
}

#[test]
fn package_rechecks_ordered_children_intrinsic_control_and_roots_with_reused_ids() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (original, root, left, right) = let_control_fixture(&mut constants);
    let checked = FragmentPackage::try_new(
        package_input(original.clone(), &mut constants),
        package_admission(),
        &Control,
    )
    .unwrap();
    assert_eq!(checked.fragment(), &original);
    // Both malformed definition/control snapshots are refused by the sole unit author.
    // The independent flow is retained unchanged; dense IDs alone prove no correspondence.
    for mutation in 0..2 {
        let error = candidate_fixture_unit(&original, original.root(), |parts| {
            if mutation == 0 {
                let ExprKind::Let { value: a, body: b } =
                    &mut parts.definitions[root.get() as usize].kind
                else {
                    unreachable!()
                };
                std::mem::swap(a, b);
            } else {
                parts.definitions[left.get() as usize].ty = ty(DataType::Boolean, false);
                parts.definitions[left.get() as usize].kind =
                    constants.boolean(true, &ty(DataType::Boolean, false));
                parts.definitions[root.get() as usize].ty = ty(DataType::Int64, true);
                parts.definitions[root.get() as usize].kind = ExprKind::Case {
                    ieee_float_equality: false,
                    operand: None,
                    when_then: Box::from([(left, right)]),
                    else_expr: None,
                };
            }
        })
        .unwrap_err();
        let expected = if mutation == 0 {
            "different definition occurrence"
        } else {
            "intrinsic control differs"
        };
        assert!(matches!(
            error,
            novarocks_expression_types::UnitError::Invalid { .. }
        ));
        assert!(error.to_string().contains(expected), "{error}");
    }
    // An out-of-range node field remains a package-level error even with a valid unit.
    let mut parts = original.clone().into_parts();
    let NodeKind::Values { rows } = &mut parts.nodes.get_mut(&original.root()).unwrap().kind else {
        unreachable!()
    };
    rows[0][0] = novarocks_expression_types::RootOrdinal::new(2);
    let mut input = package_input(original, &mut constants);
    input.fragment = Fragment::from(parts);
    let error = FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err();
    assert!(
        matches!(&error, FragmentPackageError::Structure(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("root"), "{error}");
}

#[test]
fn package_control_checks_correspondence_without_claiming_literal_content_identity() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (original, _) = literal_fragment(
        FragmentId::new(84),
        FragmentSink::Noop,
        false,
        &mut constants,
    );
    let unit = parameter_unit(&original);
    let definition = unit.roots()[0].definition;
    let literal = &unit.definitions()[definition.get() as usize];
    let ExprKind::Constant(reference) = literal.kind else {
        unreachable!()
    };
    let mut work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::Validate)
            .unwrap();
    assert_eq!(
        constants
            .pools()
            .resolve_observed(reference, &literal.ty, &mut work)
            .unwrap()
            .try_i64()
            .unwrap(),
        Some(11)
    );
    work.finish().unwrap();
    let changed = replace_fixture_unit(original.clone(), original.root(), |parts| {
        let literal = &mut parts.definitions[definition.get() as usize];
        literal.kind = constants.i64(22, &literal.ty);
    })
    .unwrap();
    validate_fragment_definition(&changed).unwrap();
    assert_eq!(
        parameter_unit(&original).control_flow(),
        parameter_unit(&changed).control_flow()
    );
    let package = FragmentPackage::try_new(
        package_input(changed.clone(), &mut constants),
        package_admission(),
        &Control,
    )
    .unwrap();
    assert_eq!(package.fragment(), &changed);
    let ExprKind::Constant(reference) =
        parameter_unit(package.fragment()).definitions()[definition.get() as usize].kind
    else {
        unreachable!()
    };
    let mut work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::Validate)
            .unwrap();
    assert_eq!(
        package
            .constants()
            .resolve_observed(reference, &literal.ty, &mut work)
            .unwrap()
            .try_i64()
            .unwrap(),
        Some(22)
    );
    work.finish().unwrap();
    // Source correspondence is checked against the actual node, not a detached use table.
    let mut foreign = changed.into_parts();
    foreign.id = FragmentId::new(85);
    let mut input = package_input(original, &mut constants);
    input.fragment = Fragment::from(foreign);
    let error = FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err();
    assert!(
        matches!(
            error,
            FragmentPackageError::Calls(FrozenCallError::WrongFragment)
                | FragmentPackageError::Pruning(FrozenPruningError::WrongFragment)
        ),
        "{error:?}"
    );
}

#[test]
fn duplicate_scan_payloads_keep_runtime_filter_assignment_occurrences() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, filter, second) = crate::testkit::runtime_filter::scan_lineage_filter(
        false,
        false,
        false,
        true,
        &mut fixture_constants,
    );
    let scan_id = filter.consumers[0].endpoint.node;
    let second = second.unwrap();
    let mut nodes = fragment.nodes().clone();
    let NodeKind::Scan {
        relation,
        connector_outputs,
        ..
    } = &mut nodes.get_mut(&scan_id).unwrap().kind
    else {
        unreachable!()
    };
    let first_field = connector_outputs[0].0.clone();
    connector_outputs[1].0 = first_field.clone();
    let schema = Box::from([relation.schema()[0].clone(), relation.schema()[0].clone()]);
    match relation.as_mut() {
        Relation::Data(relation) => relation.schema = schema,
        Relation::Metadata(relation) => relation.schema = schema,
    }
    let mut values = fragment.values().clone();
    values.get_mut(&second).unwrap().origin = ValueOrigin::ConnectorField {
        scan_node: scan_id,
        field: first_field,
    };
    let fragment = Fragment::from(crate::plan::FragmentParts {
        summaries: Box::default(),
        stage_placement: fragment.stage_placement().clone(),
        input_completion: crate::FragmentInputCompletion::MayShortCircuit,
        id: fragment.id(),
        root: fragment.root(),
        nodes,
        values,

        sink: fragment.sink().clone(),
        dop_domain: fragment.dop_domain(),
        runtime_filters: fragment.runtime_filters().into(),
        call_requests: fragment.call_requests().clone(),
        calls: fragment.calls().clone(),
    });
    let NodeKind::Scan { relation, .. } = &fragment.nodes()[&scan_id].kind else {
        unreachable!()
    };
    let read = relation.read();
    let recipe = ConnectorReadRelationRecipeDraft::try_new(
        read.binding.clone(),
        read.relation.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.cuts = FragmentCuts {
        runtime_filter_bindings: single_fragment_runtime_filter_bindings(
            fragment.id(),
            std::slice::from_ref(&filter),
        ),
        runtime_filters: Box::from([filter]),
        ..FragmentCuts::default()
    };
    // The consumer targets the first ValueId. The second assignment has an
    // identical private payload but is a different output occurrence.
    for (variable, accepted) in [("v0", true), ("v1", false)] {
        let scan = FrozenConnectorScan::try_new(
            recipe.clone(),
            vec![
                StaticScanAssignment::new(Arc::from("v0"), ConnectorValueType::BigInt),
                StaticScanAssignment::new(Arc::from("v1"), ConnectorValueType::BigInt),
            ],
            TupleDomain::all(),
            TupleDomain::all(),
            None,
            vec![novarocks_connector_types::StaticScanDynamicFilter::new(
                101,
                Arc::from(variable),
            )],
        )
        .unwrap();
        input
            .scans
            .insert(scan_id, public_read(&fragment, scan_id, scan).unwrap());
        let result = FragmentPackage::try_new(input.clone(), package_admission(), &Control);
        assert_eq!(result.is_ok(), accepted, "{variable}: {result:?}");
    }
}

fn replace_fixture_unit(
    fragment: Fragment,
    node: NodeId,
    change: impl FnOnce(&mut novarocks_expression_types::UnitParts),
) -> Result<Fragment, novarocks_expression_types::UnitError> {
    let unit = candidate_fixture_unit(&fragment, node, change)?;
    let mut fragment = fragment.into_parts();
    fragment.nodes.get_mut(&node).unwrap().expressions = Some(Arc::new(unit));
    Ok(Fragment::from(fragment))
}

#[test]
fn package_and_observed_plan_require_original_static_requests_and_keep_first_control_cause() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let source = package_window_fragment();
    let definition = *source.call_requests().entries().keys().next().unwrap();
    let mut parts = source.into_parts();
    parts.call_requests = crate::FragmentCallRequests::unpublished_empty(parts.id);
    let fragment = Fragment::from(parts);
    let input = package_input(fragment.clone(), &mut fixture_constants);
    let expected = crate::CallRequestError::MissingDefinition(definition);
    assert_eq!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap_err(),
        FragmentPackageError::Requests(expected.clone())
    );
    let observed_plan = |control: &dyn PureCompileControl| {
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment.clone()).unwrap();
        builder.finish_observed(control)
    };
    assert_eq!(
        observed_plan(&Control).unwrap_err(),
        crate::PlanConstructionError::Requests(expected)
    );
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    assert!(builder.finish().is_err());

    #[derive(Default)]
    struct Trace {
        calls: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut calls = self.calls.lock().unwrap();
            if let Some((at, _)) = self.refusal {
                assert!(calls.len() < at, "callback after the originating refusal");
            }
            calls.push((phase, units));
            match self.refusal.clone() {
                Some((at, cause)) if calls.len() == at => Err(cause),
                _ => Ok(()),
            }
        }
    }
    for package in [false, true] {
        let run = |control: &dyn PureCompileControl| {
            if package {
                match FragmentPackage::try_new(input.clone(), package_admission(), control) {
                    Err(FragmentPackageError::Control(cause)) => Some(cause),
                    Err(FragmentPackageError::Requests(_)) => None,
                    other => panic!("unexpected package verdict: {other:?}"),
                }
            } else {
                match observed_plan(control) {
                    Err(crate::PlanConstructionError::Constants(
                        crate::ConstantReferenceError::Control(cause),
                    )) => Some(cause),
                    Err(crate::PlanConstructionError::Requests(_)) => None,
                    other => panic!("unexpected plan verdict: {other:?}"),
                }
            }
        };
        let baseline = Trace::default();
        assert_eq!(run(&baseline), None);
        let calls = baseline.calls.into_inner().unwrap();
        for at in 1..=calls.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Trace {
                    calls: Default::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert_eq!(run(&control), Some(cause));
                assert_eq!(*control.calls.lock().unwrap(), calls[..at]);
            }
        }
    }
}

#[test]
fn extraction_requires_frozen_call_table_for_every_fragment_even_without_calls() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    for fragment in [
        literal_fragment(
            FragmentId::new(81),
            FragmentSink::Noop,
            false,
            &mut constants,
        )
        .0,
        package_window_fragment(),
    ] {
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment.clone()).unwrap();
        let plan = crate::testkit::constant_fixture::publish_plan(builder, &constants).unwrap();
        let packages = extract(&plan, &BTreeMap::new()).unwrap();
        assert_eq!(packages[&fragment.id()].calls(), fragment.calls());
        assert_eq!(
            packages[&fragment.id()].calls().entries().len(),
            usize::from(matches!(
                fragment.nodes()[&fragment.root()].kind,
                NodeKind::Window(_)
            ))
        );
    }
    // A detached foreign table cannot be installed even when both tables are empty.
    let (first, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut constants,
    );
    let (second, _) = literal_fragment(
        FragmentId::new(82),
        FragmentSink::Noop,
        false,
        &mut constants,
    );
    let mut parts = first.clone().into_parts();
    parts.calls = second.calls().clone();
    let mut input = package_input(first, &mut constants);
    input.fragment = Fragment::from(parts);
    assert_eq!(
        FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err(),
        FragmentPackageError::Calls(FrozenCallError::WrongFragment)
    );
}

#[test]
fn package_empty_noncall_table_cannot_substitute_for_an_actual_call_occurrence() {
    let mut constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let fragment = package_window_fragment();
    let site = PhysicalCallSite::Window {
        node: fragment.root(),
        call: 0,
    };
    let (literal, _) = literal_fragment(fragment.id(), FragmentSink::Noop, false, &mut constants);
    let empty = FragmentPackage::try_new(
        package_input(literal.clone(), &mut constants),
        package_admission(),
        &Control,
    )
    .unwrap();
    assert!(empty.calls().entries().is_empty());
    let mut parts = fragment.clone().into_parts();
    parts.calls = literal.calls().clone();
    let mut input = package_input(fragment, &mut constants);
    input.fragment = Fragment::from(parts);
    assert_eq!(
        FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err(),
        FragmentPackageError::Calls(FrozenCallError::MissingSite(site))
    );
}

#[test]
fn frozen_call_environment_is_the_only_package_dependency_authority() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let legacy = SemanticParameterRef {
        id: SemanticParameterId::new(7),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let active = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let fragment = parameter_fragment_with_claims(
        legacy,
        &[ParameterClaimSpec {
            reference: active,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        }],
        true,
    );
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.parameters = SemanticParameters::try_new([(
        active.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
        ),
    )])
    .unwrap();
    let checked = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    assert!(checked.parameters().entries().get(&legacy.id).is_none());
    let unit = parameter_unit(checked.fragment());
    let definition = &unit.definitions()[unit.control_flow().uses()[&unit.root_use_ids()[0]]
        .definition
        .get() as usize]
        .kind;
    let ExprKind::FunctionCall { function, .. } = definition else {
        unreachable!();
    };
    assert_eq!(
        function
            .legacy_metadata
            .as_ref()
            .unwrap()
            .semantic_parameters
            .as_ref(),
        &[legacy]
    );
    assert_eq!(
        unit.claims()[&unit.root_use_ids()[0]]
            .effects
            .environment
            .as_ref(),
        &[active]
    );

    let mut builder =
        PlanBuilder::new(version()).with_semantic_parameters(input.parameters.clone());
    builder.add_fragment(fragment).unwrap();
    let plan = builder.finish_observed(&Control).unwrap();
    let snapshot = SemanticParameters::try_new([(
        active.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
        ),
    )])
    .unwrap();
    let packages = extract_fragment_packages(
        &fixture_plan_parameters(&plan, snapshot.clone()),
        &BTreeMap::new(),
        &BTreeMap::new(),
        &fixture_pruning_tables(&plan),
        &package_admissions(&fixture_plan_parameters(&plan, snapshot.clone())),
        &Control,
    )
    .unwrap();
    assert_eq!(
        packages[&FragmentId::new(81)].parameters(),
        checked.parameters()
    );
    input.parameters = SemanticParameters::try_new([(
        legacy.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    assert!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("missing semantic parameter ID")
    );
    // Preserve the original negative extraction boundary: the raw source
    // table is deliberately wrong, so an earlier fixture unwrap cannot mask
    // the actual extraction owner's typed rejection.
    let malformed = fixture_parameter_input(&plan, input.parameters.clone());
    assert!(matches!(
        extract_fragment_packages(
            &malformed,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &fixture_pruning_tables(&malformed),
            &package_admissions(&malformed),
            &Control,
        ),
        Err(FragmentPackageExtractionError::Parameter(_))
    ));
}

#[test]
fn package_parameters_are_the_exact_call_dependency_closure() {
    use novarocks_scalar_types::{SemanticParameterKey, SemanticParameterRef};
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let fragment = parameter_fragment(reference);
    let parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
        ),
    )])
    .unwrap();
    let mut builder = PlanBuilder::new(version()).with_semantic_parameters(parameters.clone());
    builder.add_fragment(fragment).unwrap();
    let plan = builder.finish_observed(&Control).unwrap();
    let packages = extract(&plan, &BTreeMap::new()).unwrap();
    let mut input = packages[&FragmentId::new(81)].clone().into_input();
    assert_eq!(input.parameters.entries().len(), 1);
    assert_eq!(
        input.parameters.require(reference).unwrap(),
        &SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap()
        )
    );
    input.parameters = SemanticParameters::try_new([
        (
            reference.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(1),
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
    ])
    .unwrap();
    let malformed = fixture_parameter_input(&plan, input.parameters.clone());
    assert!(matches!(
        extract_fragment_packages(
            &malformed,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &fixture_pruning_tables(&malformed),
            &package_admissions(&malformed),
            &Control,
        ),
        Err(FragmentPackageExtractionError::UnusedParameters)
    ));
    assert_eq!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap_err(),
        FragmentPackageError::UnusedParameters
    );
    input.parameters = SemanticParameters::default();
    assert!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("missing semantic parameter ID")
    );
    input.parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::StatementStartUtc(
            novarocks_scalar_types::StatementStartUtc::try_new(1, 0).unwrap(),
        ),
    )])
    .unwrap();
    assert!(
        FragmentPackage::try_new(input, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("expected key")
    );
}

#[test]
fn writer_package_separates_declared_value_binding_from_connector_dictionary_facts() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_connector_types::{
        ConnectorWriteBinding, ConnectorWriteFieldBinding, ConnectorWriteInputShape,
        ConnectorWriteRecipeDraft,
    };
    #[allow(deprecated)]
    let nested_type = |dictionary_id| {
        DataType::Struct(
            vec![arrow_schema::Field::new_dict(
                "dictionary",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                false,
                dictionary_id,
                false,
            )]
            .into(),
        )
    };
    let plan = crate::testkit::router_writer::finish_router_writer_plan(
        crate::testkit::router_writer::RouterWriterShape::Valid,
        &mut fixture_constants,
    )
    .unwrap();
    let original = &plan.fragments()[&FragmentId::new(722)];
    let mut nodes = original.nodes().clone();
    let NodeKind::TableWriter { target } = &mut nodes.get_mut(&original.root()).unwrap().kind
    else {
        unreachable!()
    };
    let input_value = target.target_fields[0].input;
    let projected_value = target.target_fields[0].projected;
    target.target_fields[0].ty =
        ValueType::new(nested_type(1), target.target_fields[0].ty.nullable());
    let target = target.clone();
    let mut values = original.values().clone();
    let value = values.get_mut(&input_value).unwrap();
    value.ty = ValueType::new(nested_type(1), value.ty.nullable());
    let projected = values.get_mut(&projected_value).unwrap();
    projected.ty = target.target_fields[0].ty.clone();
    let fragment = Fragment::from(crate::plan::FragmentParts {
        summaries: Box::default(),
        stage_placement: crate::StagePlacementPolicy::Singleton,
        input_completion: crate::FragmentInputCompletion::MayShortCircuit,
        id: original.id(),
        root: original.root(),
        values,

        nodes,
        sink: original.sink().clone(),
        dop_domain: original.dop_domain(),
        runtime_filters: original.runtime_filters().into(),
        call_requests: original.call_requests().clone(),
        calls: original.calls().clone(),
    });
    let mut input = package_input(fragment, &mut fixture_constants);
    input.cuts = fragment_cuts(&plan, original.id()).unwrap();
    for cut in &mut input.cuts.inbound {
        for import in &mut cut.imports {
            if import.destination == input_value {
                import.source.ty = ValueType::new(nested_type(1), import.source.ty.nullable());
            }
        }
    }
    let read_binding = connector_binding();
    let binding = ConnectorWriteBinding::new(
        read_binding.catalog_handle().clone(),
        read_binding.connector_name().clone(),
    );
    for id in [1, 2] {
        let fields = target
            .target_fields
            .iter()
            .map(|field| {
                ConnectorWriteFieldBinding::try_new_typed(
                    field.token,
                    arrow_schema::Field::new(
                        field.provider_name.as_ref(),
                        nested_type(id),
                        field.ty.nullable(),
                    ),
                    field.ty.clone(),
                )
                .unwrap()
            })
            .collect();
        let recipe = ConnectorWriteRecipeDraft::try_new(
            binding.clone(),
            target.handle.clone(),
            ConnectorWriteInputShape::Data { fields },
        )
        .unwrap();
        input.writes.insert(original.root(), recipe);
        let result = FragmentPackage::try_new(input.clone(), package_admission(), &Control);
        result.unwrap();
    }
}

#[test]
fn extraction_reference_preallocation_uses_the_existing_fragment_profile_boundary() {
    let fragment = parameter_fragment(SemanticParameterRef {
        id: SemanticParameterId::new(0),
        expected_key: SemanticParameterKey::TimeZone,
    });
    let mut errors = crate::validation::ValidationContext::new();
    let mut usage = crate::resource::CutResourcePreflight::new();
    usage.add_fragment(&fragment, &mut errors);
    let actual = usage.validate("fixture.resources", &mut errors);
    assert!(errors.is_empty());
    let remaining = crate::MAX_FRAGMENT_DYNAMIC_ITEMS - actual.items;
    // Counts come from the allocation-free observed walk. Test the real
    // preallocation gate without allocating millions of repeated references.
    crate::validation::validate_fragment_parameter_resource_usage(
        &fragment,
        PlanLimits::FROZEN,
        remaining,
    )
    .unwrap();
    for count in [remaining + 1, usize::MAX] {
        let errors = crate::validation::validate_fragment_parameter_resource_usage(
            &fragment,
            PlanLimits::FROZEN,
            count,
        )
        .unwrap_err();
        assert!(errors.errors().iter().any(|error| {
            error.path() == "package.resources" && error.message().contains("dynamic items")
        }));
    }
}

fn package_window_fragment() -> Fragment {
    use novarocks_scalar_types::{RelationCallId, RelationEffectContext};
    let mut builder = FragmentBuilder::new(FragmentId::new(81));
    let input = builder.reserve_node_id().unwrap();
    builder
        .add_values(input, Box::default(), Box::default())
        .unwrap();
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let output = builder
        .add_value(
            value_type.clone(),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let binding = BoundFunction::from_exact_signature(
        FunctionId::try_new("test.package.window").unwrap(),
        FunctionOverloadId::try_new("test.package.window.zero").unwrap(),
        FunctionKind::Window,
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
        value_type,
    );
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([output]),
            },
            kind: NodeKind::Window(WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: Box::from([WindowCallSpec {
                    binding,
                    distinct: false,
                    arguments: Box::default(),
                    order_by: Box::default(),
                    frame: None,
                    ignore_nulls: false,
                    aggregate_binding: None,
                    output,
                }]),
            }),
        })
        .unwrap();
    let fragment = builder
        .finish_structure(
            node,
            FragmentSink::Noop,
            dop(),
            PlanLimits::FROZEN,
            &Control,
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let site = PhysicalCallSite::Window { node, call: 0 };
    let context = RelationEffectContext::call(RelationCallId::new(71));
    let fragment = fragment
        .with_call_requests_observed(
            vec![(
                site,
                novarocks_expression_types::PhysicalCallRequest {
                    json_path: None,
                    arguments: Box::default(),
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
            )],
            &Control,
        )
        .unwrap();
    fragment
        .with_calls_observed(
            vec![FrozenPhysicalCall {
                site,
                context,
                materialized_writer_input: None,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                effects: CallEffects {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::CalledOnNull,
                    argument_control: ArgumentControl::Window,
                    instance_state: FunctionInstanceState::WindowPartition,
                    observable_effects: ObservableEffects::NONE,
                    environment: Box::default(),
                    proof_scope: CallProofScope::Relation(context.identity),
                },
            }],
            &Control,
        )
        .unwrap()
}
