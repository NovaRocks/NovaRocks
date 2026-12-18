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

use arrow_schema::DataType;
use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorReadRelationRecipeDraft, ConnectorValueType,
    FrozenConnectorScan, StaticScanAssignment, TupleDomain,
};
use novarocks_expression_types::{ExprKind, MissingLegacyBindingMetadata};
use novarocks_physical_plan::testkit::package::{
    Control, ParameterClaimSpec, candidate_fixture_unit, frozen_scan, package_admission,
    package_input, parameter_fragment_with_claims, parameter_unit, public_read,
};
use novarocks_physical_plan::testkit::plan::{
    connector_binding, dop, encoded, finish_scan_relation, literal_fragment, metadata_relation, ty,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, ControlShape, EvaluationDemand, PureCompileControl,
    SemanticParameterId, SemanticParameterKey, SemanticParameterRef, SemanticParameterValue,
    SemanticParameters,
};
use std::sync::Arc;

mod borrowed_constructor;
mod extraction;

#[test]
fn package_preserves_actual_case_branch_guards_and_root_occurrences() {
    use novarocks_scalar_types::GuardKind;
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(83));
    let node = builder.reserve_node_id().unwrap();
    let condition = builder
        .define(
            node,
            ty(DataType::Boolean, false),
            constants.boolean(true, &ty(DataType::Boolean, false)),
        )
        .unwrap();
    let value = builder
        .define(
            node,
            ty(DataType::Int64, false),
            constants.i64(22, &ty(DataType::Int64, false)),
        )
        .unwrap();
    let case = builder
        .define(
            node,
            ty(DataType::Int64, true),
            ExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: Box::from([(condition, value)]),
                else_expr: None,
            },
        )
        .unwrap();
    let case_root = builder.root_definition(
        node,
        case,
        EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let condition_root = builder.root_definition(
        node,
        condition,
        EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let output = [ty(DataType::Int64, true), ty(DataType::Boolean, false)]
        .into_iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect();
    builder
        .add_values(
            node,
            Box::from([Box::from([case_root, condition_root])]),
            output,
        )
        .unwrap();
    let fragment = builder
        .finish_fixture_definition(
            node,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let source = fragment.nodes()[&node]
        .expressions
        .as_ref()
        .unwrap()
        .clone();
    let package = FragmentPackage::try_new(
        package_input(fragment, &mut constants),
        package_admission(),
        &Control,
    )
    .unwrap();
    let unit = package.fragment().unit(node).unwrap();
    assert!(std::ptr::eq(unit, source.as_ref()));
    let flow = unit.control_flow();
    assert_eq!(unit.root_use_ids().len(), 2);
    let owner = unit.root_use_ids()[0];
    let independent = unit.root_use_ids()[1];
    let invocation = &flow.uses()[&owner];
    assert_eq!(invocation.definition, case);
    assert_eq!(
        invocation.control,
        ControlShape::Case {
            simple: false,
            arms: 1,
            has_else: false
        }
    );
    assert_eq!(invocation.arguments.len(), 2);
    for (use_id, definition, demand, guard) in [
        (
            invocation.arguments[0],
            condition,
            EvaluationDemand::Value,
            GuardKind::CaseWhen { arm: 0 },
        ),
        (
            invocation.arguments[1],
            value,
            EvaluationDemand::Value,
            GuardKind::CaseThen { arm: 0 },
        ),
    ] {
        let child = &flow.uses()[&use_id];
        assert_eq!(child.definition, definition);
        assert_eq!(child.context.demand, demand);
        let region = &flow.regions()[&child.context.region];
        assert_eq!(region.parent, Some(invocation.context.region));
        assert_eq!(
            region.guard,
            Some(novarocks_scalar_types::RegionGuard { owner, kind: guard })
        );
    }
    assert_eq!(flow.uses()[&independent].definition, condition);
    assert_eq!(
        flow.uses()[&independent].context.demand,
        EvaluationDemand::Value
    );
    // Each builder-authored root keeps its own unguarded region. The
    // independent condition is not the CASE's guarded WHEN occurrence.
    assert_ne!(
        flow.uses()[&independent].context.region,
        invocation.context.region
    );
    for root in [owner, independent] {
        let region = &flow.regions()[&flow.uses()[&root].context.region];
        assert_eq!(region.parent, None);
        assert_eq!(region.guard, None);
    }
    assert_ne!(
        flow.uses()[&independent].context.region,
        flow.uses()[&invocation.arguments[0]].context.region
    );
    assert_ne!(independent, invocation.arguments[0]);
}

#[test]
fn package_refuses_missing_or_wrong_scan_node_facts() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 7),
    };
    let fragment = finish_scan_relation(metadata_relation(&binding, column)).unwrap();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    assert!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("no complete frozen public facts")
    );
    input.scans.insert(fragment.root(), frozen_scan(&fragment));
    FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    input
        .scans
        .insert(NodeId::new(u32::MAX), frozen_scan(&fragment));
    assert!(
        FragmentPackage::try_new(input, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("missing or non-scan node")
    );
}

#[test]
fn package_refuses_complete_public_source_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_connector_types::*;
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 7),
    };
    let fragment = finish_scan_relation(metadata_relation(&binding, column)).unwrap();
    let original = frozen_scan(&fragment);
    for mutation in 0..7 {
        let public = original.public_facts();
        let source = public.source();
        let properties = if mutation == 4 {
            ConnectorReadProperties::try_new(ConnectorReadDistribution::RoundRobin, vec![]).unwrap()
        } else if mutation == 5 {
            ConnectorReadProperties::try_new(
                source.properties().distribution().clone(),
                vec![ConnectorReadOrderingKey::new(
                    ScanColumnId::new(0),
                    ConnectorReadSortDirection::Ascending,
                    ConnectorReadNullOrdering::First,
                )],
            )
            .unwrap()
        } else {
            source.properties().clone()
        };
        let source = ConnectorReadStaticFacts::try_new(
            if mutation == 0 {
                {
                    let mut bytes = source.input_version().as_bytes().to_vec();
                    bytes[0] ^= 1;
                    ConnectorReadInputVersion::try_new(bytes).unwrap()
                }
            } else {
                source.input_version().clone()
            },
            if mutation == 1 {
                let mut digest = source.selection_digest();
                digest[0] ^= 1;
                digest
            } else {
                source.selection_digest()
            },
            properties,
            source.artifact_coverage().clone(),
            if mutation == 3 {
                let mut bytes = source.coverage_evidence().to_vec();
                bytes[0] ^= 1;
                bytes
            } else {
                source.coverage_evidence().to_vec()
            },
        )
        .unwrap();
        let schema = if mutation == 6 {
            arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "v0",
                DataType::Int64,
                !public.schema().field(0).is_nullable(),
            )])
        } else {
            public.schema().clone()
        };
        let public = ConnectorReadPublicFacts::try_new(
            source,
            if mutation == 2 {
                Some(ConnectorReadMetadataKind::try_new("other").unwrap())
            } else {
                public.metadata_kind().cloned()
            },
            schema,
            public.logical_types().to_vec(),
        )
        .unwrap();
        let scan = FrozenConnectorRead::try_new(original.scan().clone(), public).unwrap();
        let mut input = package_input(fragment.clone(), &mut fixture_constants);
        input.scans.insert(fragment.root(), scan);
        assert!(
            FragmentPackage::try_new(input, package_admission(), &Control).is_err(),
            "accepted public source drift {mutation}"
        );
    }
}

#[test]
fn package_refuses_exact_relation_and_batch_contract_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 7),
    };
    let fragment = finish_scan_relation(metadata_relation(&binding, column)).unwrap();
    let frozen = frozen_scan(&fragment);
    let scan = frozen.scan();
    let recipe = scan.recipe();
    for mutation in [0, 2] {
        let mut columns = recipe.columns().to_vec();
        if mutation == 0 {
            columns[0] = encoded(&binding, ConnectorCodecCategory::ReadColumn, 8);
        }
        let draft = ConnectorReadRelationRecipeDraft::try_new(
            recipe.binding().clone(),
            recipe.relation().clone(),
            columns,
        )
        .unwrap();
        let malformed = FrozenConnectorScan::try_new(
            draft,
            if mutation == 2 {
                vec![StaticScanAssignment::new(
                    Arc::from("v"),
                    ConnectorValueType::Varchar,
                )]
            } else {
                scan.assignments().to_vec()
            },
            TupleDomain::all(),
            TupleDomain::all(),
            None,
            vec![],
        )
        .unwrap();
        let malformed = public_read(&fragment, fragment.root(), malformed);
        if mutation == 2 {
            assert!(malformed.is_err());
            continue;
        }
        let mut input = package_input(fragment.clone(), &mut fixture_constants);
        input.scans.insert(fragment.root(), malformed.unwrap());
        assert!(
            FragmentPackage::try_new(input, package_admission(), &Control).is_err(),
            "mutation {mutation}"
        );
    }
}

#[test]
fn result_and_annotation_facts_are_checked_at_the_local_boundary() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let id = FragmentId::new(81);
    let (fragment, value) =
        literal_fragment(id, FragmentSink::Result, false, &mut fixture_constants);
    let field = ResultField {
        domain: novarocks_physical_plan::ResultValueDomain::Plain,
        name: "v".into(),
        alias: None,
        value,
        ty: fragment.values()[&value].ty.clone(),
    };
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    assert!(FragmentPackage::try_new(input.clone(), package_admission(), &Control).is_err());
    input.result = Some(ResultPort {
        fragment: id,
        output: fragment.nodes()[&fragment.root()].output.clone(),
        fields: Box::from([field]),
    });
    FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    let mut wrong_result = input.clone();
    wrong_result.result.as_mut().unwrap().fields[0].ty =
        wrong_result.result.as_ref().unwrap().fields[0]
            .ty
            .with_nullable(true)
            .unwrap();
    assert!(
        FragmentPackage::try_new(wrong_result, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("result type differs")
    );
    input.annotations = Box::from([PlanAnnotation {
        subject: AnnotationSubject::Node(FragmentId::new(82), fragment.root()),
        key: "statistics.row_count".into(),
        value: "17".into(),
    }]);
    assert!(
        FragmentPackage::try_new(input, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("subject this plan does not have")
    );
}

#[test]
fn package_refuses_a_runtime_filter_binding_table_other_than_its_plan_slice() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let plan = novarocks_physical_plan::testkit::runtime_filter_binding::numbered_plan();
    let fragment = plan.fragments()[&FragmentId::new(412)].clone();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.cuts = fragment_cuts(&plan, fragment.id()).unwrap();
    let mut constant_work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::Validate)
            .unwrap();
    input.constants = novarocks_physical_plan::project_fragment_constants_observed(
        plan.constants(),
        &fragment,
        &mut constant_work,
    )
    .unwrap();
    constant_work.finish().unwrap();
    let package = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    assert_eq!(
        package.cuts().runtime_filter_bindings,
        input.cuts.runtime_filter_bindings
    );
    let refusal = |input: FragmentPackageInput| match FragmentPackage::try_new(
        input,
        package_admission(),
        &Control,
    ) {
        Err(FragmentPackageError::Structure(errors)) => errors,
        other => panic!("tampered binding table was not refused: {other:?}"),
    };
    let mut swapped = input.clone();
    swapped.cuts.runtime_filter_bindings.swap(0, 1);
    let errors = refusal(swapped);
    assert!(
        errors.errors().iter().any(|error| error.path()
            == "fragments[412].cuts.runtime_filter_bindings[0]"
            && error
                .message()
                .starts_with("runtime-filter binding is out of numbering order")),
        "{errors}"
    );
    let mut missing = input;
    missing.cuts.runtime_filter_bindings = Box::default();
    let errors = refusal(missing);
    assert!(
        errors.errors().iter().any(|error| error.path()
            == "fragments[412].cuts.runtime_filter_bindings"
            && error.message() == "local producer 0 of runtime filter 410 has no binding"),
        "{errors}"
    );
}

#[test]
fn package_cannot_carry_whole_plan_display_annotations() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let mut input = package_input(fragment, &mut fixture_constants);
    input.annotations = Box::from([PlanAnnotation {
        subject: AnnotationSubject::Plan,
        key: "optimizer.table_statistics".into(),
        value: "peer facts".into(),
    }]);
    assert!(FragmentPackage::try_new(input, package_admission(), &Control).is_err());
}

#[test]
fn writer_package_requires_the_exact_public_input_recipe() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    use novarocks_connector_types::{
        ConnectorWriteBinding, ConnectorWriteFieldBinding, ConnectorWriteFieldToken,
        ConnectorWriteInputShape, ConnectorWriteRecipeDraft,
    };
    let plan = novarocks_physical_plan::testkit::router_writer::finish_router_writer_plan(
        novarocks_physical_plan::testkit::router_writer::RouterWriterShape::Valid,
        &mut fixture_constants,
    )
    .unwrap();
    let fragment = plan.fragments()[&FragmentId::new(722)].clone();
    let writer_id = fragment.root();
    let NodeKind::TableWriter { target } = &fragment.nodes()[&writer_id].kind else {
        unreachable!()
    };
    let read_binding = connector_binding();
    let binding = ConnectorWriteBinding::new(
        read_binding.catalog_handle().clone(),
        read_binding.connector_name().clone(),
    );
    let fields = target
        .target_fields
        .iter()
        .map(|field| {
            ConnectorWriteFieldBinding::new(
                field.token,
                arrow_schema::Field::new(
                    field.provider_name.as_ref(),
                    field.ty.data_type().clone(),
                    field.ty.nullable(),
                ),
            )
        })
        .collect::<Vec<_>>();
    let write = ConnectorWriteRecipeDraft::try_new(
        binding.clone(),
        target.handle.clone(),
        ConnectorWriteInputShape::Data {
            fields: fields.clone(),
        },
    )
    .unwrap();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.cuts = fragment_cuts(&plan, fragment.id()).unwrap();
    assert!(
        FragmentPackage::try_new(input.clone(), package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("no complete frozen public facts")
    );
    input.writes.insert(writer_id, write.clone());
    FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    let mut wrong_node = input.clone();
    wrong_node.writes.insert(NodeId::new(u32::MAX), write);
    assert!(
        FragmentPackage::try_new(wrong_node, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("missing or non-writer node")
    );
    for mutation in 0..3 {
        let field = &fields[0];
        let malformed = match mutation {
            0 => ConnectorWriteFieldBinding::new(
                ConnectorWriteFieldToken::from_bytes([8; 32]),
                field.field().clone(),
            ),
            1 => ConnectorWriteFieldBinding::new(
                field.token(),
                arrow_schema::Field::new("different", DataType::Int64, false),
            ),
            _ => ConnectorWriteFieldBinding::new(
                field.token(),
                arrow_schema::Field::new("v", DataType::Utf8, false),
            ),
        };
        let write = ConnectorWriteRecipeDraft::try_new(
            binding.clone(),
            target.handle.clone(),
            ConnectorWriteInputShape::Data {
                fields: vec![malformed],
            },
        )
        .unwrap();
        input.writes.insert(writer_id, write);
        assert!(
            FragmentPackage::try_new(input.clone(), package_admission(), &Control)
                .unwrap_err()
                .to_string()
                .contains("input field occurrence")
        );
    }
}

#[test]
fn parameter_free_actual_definitions_keep_original_control_at_every_package_boundary() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(92));
    let node = builder.reserve_node_id().unwrap();
    let mut row = Vec::new();
    let mut outputs = Vec::new();
    for ordinal in 0..320 {
        let definition = builder
            .define(
                node,
                ty(DataType::Int64, false),
                fixture_constants.i64(ordinal, &ty(DataType::Int64, false)),
            )
            .unwrap();
        row.push(builder.root_definition(
            node,
            definition,
            EvaluationDemand::Value,
            novarocks_expression_types::RootScope::AllPorts,
        ));
        outputs.push(
            builder
                .add_value(
                    ty(DataType::Int64, false),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    builder
        .add_values(
            node,
            Box::from([row.into_boxed_slice()]),
            outputs.into_boxed_slice(),
        )
        .unwrap();
    let fragment = builder
        .finish_fixture_definition(
            node,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let input = package_input(fragment, &mut fixture_constants);
    assert_eq!(parameter_unit(&input.fragment).definitions().len(), 320);
    assert!(input.parameters.entries().is_empty());
    struct Trace {
        calls: std::sync::Mutex<Vec<u32>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(units <= novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK);
            let mut calls = self.calls.lock().unwrap();
            calls.push(units);
            match self.refusal.clone() {
                Some((index, error)) if calls.len() == index + 1 => Err(error),
                _ => Ok(()),
            }
        }
    }
    let good = Trace {
        calls: Default::default(),
        refusal: None,
    };
    FragmentPackage::try_new(input.clone(), package_admission(), &good).unwrap();
    let trace = good.calls.into_inner().unwrap();
    // The original entry is observed before the constant/resource and call
    // passes. Those independently observed passes may add earlier callbacks;
    // their positions are not a contract for the parameter count pass.
    assert_eq!(trace.first(), Some(&0));
    // Both actual 320-definition walks remain observed. Node/unit bookkeeping
    // can move their tails; a complete 256-unit quantum is still bounded and visible.
    assert!(
        trace
            .iter()
            .filter(|&&units| units == novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK)
            .count()
            >= 2
    );
    for index in 0..trace.len() {
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Trace {
                calls: Default::default(),
                refusal: Some((index, error.clone())),
            };
            assert_eq!(
                FragmentPackage::try_new(input.clone(), package_admission(), &control).unwrap_err(),
                FragmentPackageError::Control(error)
            );
            assert_eq!(*control.calls.lock().unwrap(), trace[..=index]);
        }
    }
}

#[test]
fn exact_signature_without_legacy_metadata_uses_fresh_frozen_package_authority() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(7),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let fragment = parameter_fragment_with_claims(
        reference,
        &[ParameterClaimSpec {
            reference,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        }],
        false,
    );
    let unit = parameter_unit(&fragment);
    let definition = &unit.definitions()[0];
    let ExprKind::FunctionCall { function, .. } = &definition.kind else {
        unreachable!()
    };
    assert_eq!(
        function.require_legacy_metadata(),
        Err(MissingLegacyBindingMetadata)
    );
    assert_eq!(unit.requests().len(), 1);
    assert_eq!(unit.claims().len(), 1);
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();
    let mut input = package_input(fragment, &mut constants);
    input.parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    let checked = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    assert_eq!(parameter_unit(checked.fragment()).claims().len(), 1);
    assert!(checked.calls().entries().is_empty());
    assert_eq!(checked.parameters().entries().len(), 1);
    let ExprKind::FunctionCall { function, .. } =
        &parameter_unit(checked.fragment()).definitions()[0].kind
    else {
        unreachable!()
    };
    assert!(function.legacy_metadata.is_none());
    let error = candidate_fixture_unit(&input.fragment, input.fragment.root(), |parts| {
        parts
            .claims
            .values_mut()
            .next()
            .unwrap()
            .effects
            .own_row_error = FunctionIntrinsicRowError::NotRowEvaluated;
    })
    .unwrap_err();
    assert!(
        matches!(error, novarocks_expression_types::UnitError::Effects(_)),
        "{error:?}"
    );
}
