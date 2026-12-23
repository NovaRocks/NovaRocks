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

use novarocks_connector_types::{
    ConnectorCodecCategory, FrozenConnectorScan, ScanColumnId, TupleDomain,
};
use novarocks_physical_plan::{
    testkit::{
        constant_fixture::{ConstantFixture, publish_plan},
        package::{
            Control, ParameterClaimSpec, assert_no_constant_package_equal, extract,
            fixture_pruning_tables, frozen_scan, package_admission, package_admissions,
            package_input, parameter_fragment_with_claims, parameter_occurrences_fragment,
            parameter_unit, public_read,
        },
        plan::{
            connector_binding, encoded, finish_scan_relation, literal_fragment, metadata_relation,
            version,
        },
    },
    *,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, SemanticParameterId,
    SemanticParameterKey, SemanticParameterRef, SemanticParameterValue, SemanticParameters,
};
use std::collections::BTreeMap;

#[test]
fn extraction_requires_explicit_pruning_table_for_every_fragment() {
    let mut fixture_constants = ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    let plan = publish_plan(builder, &fixture_constants).unwrap();
    let pruning = fixture_pruning_tables(&plan);
    let extract_with = |pruning: &BTreeMap<FragmentId, FrozenFragmentPruning>| {
        extract_fragment_packages(
            &plan,
            &BTreeMap::new(),
            &BTreeMap::new(),
            pruning,
            &package_admissions(&plan),
            &Control,
        )
    };
    let packages = extract_with(&pruning).unwrap();
    let package = &packages[&fragment.id()];
    assert_eq!(package.pruning(), &pruning[&fragment.id()]);
    assert_eq!(package.pruning().fragment(), fragment.id());
    assert!(package.pruning().witnesses().is_empty());
    assert_eq!(
        extract_with(&BTreeMap::new()).unwrap_err(),
        FragmentPackageExtractionError::MissingPruning(fragment.id())
    );
    let mut extra = pruning;
    let extra_id = FragmentId::new(82);
    extra.insert(
        extra_id,
        FrozenFragmentPruning::try_new(extra_id, Vec::new(), &Control).unwrap(),
    );
    assert_eq!(
        extract_with(&extra).unwrap_err(),
        FragmentPackageExtractionError::UnusedPruning
    );
}

#[test]
fn package_and_extraction_reject_pruning_table_fragment_identity_mismatch() {
    let mut fixture_constants = ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let wrong = FrozenFragmentPruning::try_new(FragmentId::new(82), Vec::new(), &Control).unwrap();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.pruning = wrong.clone();
    assert_eq!(
        FragmentPackage::try_new(input, package_admission(), &Control).unwrap_err(),
        FragmentPackageError::Pruning(FrozenPruningError::WrongFragment)
    );
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    let plan = publish_plan(builder, &fixture_constants).unwrap();
    // The map key is correct; the table's own exact fragment identity is not.
    assert_eq!(
        extract_fragment_packages(
            &plan,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::from([(fragment.id(), wrong)]),
            &package_admissions(&plan),
            &Control,
        )
        .unwrap_err(),
        FragmentPackageExtractionError::Local(FragmentPackageError::Pruning(
            FrozenPruningError::WrongFragment
        ))
    );
}

struct FailureControl {
    failure: CompileControlError,
    positive_only: bool,
    work: std::sync::Mutex<Vec<u32>>,
}
impl PureCompileControl for FailureControl {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK);
        self.work.lock().unwrap().push(units);
        if !self.positive_only || units > 0 {
            Err(self.failure.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn package_and_extraction_keep_typed_control_failures_before_and_during_validation() {
    let mut fixture_constants = ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let input = package_input(fragment.clone(), &mut fixture_constants);
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    let plan = publish_plan(builder, &fixture_constants).unwrap();
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for positive_only in [false, true] {
            let control = FailureControl {
                failure: failure.clone(),
                positive_only,
                work: std::sync::Mutex::default(),
            };
            assert_eq!(
                FragmentPackage::try_new(input.clone(), package_admission(), &control).unwrap_err(),
                FragmentPackageError::Control(failure.clone())
            );
            if positive_only {
                assert!(control.work.lock().unwrap().iter().any(|units| *units > 0));
            }
            let control = FailureControl {
                failure: failure.clone(),
                positive_only,
                work: std::sync::Mutex::default(),
            };
            let expected = FragmentPackageExtractionError::Control(failure.clone());
            assert_eq!(
                extract_fragment_packages(
                    &plan,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &fixture_pruning_tables(&plan),
                    &package_admissions(&plan),
                    &control,
                )
                .unwrap_err(),
                expected
            );
            if positive_only {
                assert!(control.work.lock().unwrap().iter().any(|units| *units > 0));
            }
        }
    }
}

#[test]
fn package_extracts_metadata_without_losing_public_scan_facts() {
    let fixture_constants = ConstantFixture::new();
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 7),
    };
    let fragment = finish_scan_relation(metadata_relation(&binding, column)).unwrap();
    let scan = frozen_scan(&fragment);
    let fragment_id = fragment.id();
    let node_id = fragment.root();
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    builder.add_annotation(PlanAnnotation {
        subject: AnnotationSubject::Node(fragment_id, node_id),
        key: "statistics.row_count".into(),
        value: "17".into(),
    });
    let plan = publish_plan(builder, &fixture_constants).unwrap();
    let scans = BTreeMap::from([(ConnectorReadOccurrenceId::new(0), scan.clone())]);
    let packages = extract(&plan, &scans).unwrap();
    let package = &packages[&fragment_id];
    assert_eq!(package.fragment(), &fragment);
    assert!(package.parameters().entries().is_empty());
    assert_eq!(package.scans()[&node_id], scan);
    assert_eq!(package.annotations(), plan.annotations());
    assert!(
        matches!(&package.fragment().nodes()[&node_id].kind, NodeKind::Scan { relation, .. } if matches!(relation.as_ref(), Relation::Metadata(_)))
    );
    assert!(matches!(
        extract(&plan, &BTreeMap::new()),
        Err(FragmentPackageExtractionError::MissingScan(_))
    ));
    let mut extra = scans;
    extra.insert(ConnectorReadOccurrenceId::new(1), scan);
    assert!(matches!(
        extract(&plan, &extra),
        Err(FragmentPackageExtractionError::UnusedScan)
    ));
}

#[test]
fn explicit_empty_pruning_table_keeps_actual_scan_and_connector_domains() {
    let mut fixture_constants = ConstantFixture::new();
    use novarocks_connector_types::{ConnectorValue, Domain};
    let binding = connector_binding();
    let column = ConnectorColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 7),
    };
    let fragment = finish_scan_relation(metadata_relation(&binding, column)).unwrap();
    let original = frozen_scan(&fragment);
    let scan = original.scan();
    let enforced = TupleDomain::with_column_domains(BTreeMap::from([(
        ScanColumnId::new(0),
        Domain::single_value(ConnectorValue::BigInt(7)).unwrap(),
    )]))
    .unwrap();
    let unenforced = TupleDomain::with_column_domains(BTreeMap::from([(
        ScanColumnId::new(0),
        Domain::single_value(ConnectorValue::BigInt(11)).unwrap(),
    )]))
    .unwrap();
    let frozen = FrozenConnectorScan::try_new(
        scan.recipe().clone(),
        scan.assignments().to_vec(),
        enforced.clone(),
        unenforced.clone(),
        None,
        vec![],
    )
    .unwrap();
    let read = public_read(&fragment, fragment.root(), frozen).unwrap();
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    assert!(input.pruning.witnesses().is_empty());
    input.scans.insert(fragment.root(), read.clone());
    let package = FragmentPackage::try_new(input, package_admission(), &Control).unwrap();
    assert!(package.pruning().witnesses().is_empty());
    assert_eq!(package.fragment(), &fragment);
    assert_eq!(package.calls(), fragment.calls());
    assert_eq!(package.scans().len(), 1);
    let retained = &package.scans()[&fragment.root()];
    assert_eq!(retained, &read);
    assert_eq!(
        retained.scan().enforced_predicate().full_domain().unwrap(),
        &enforced
    );
    assert_eq!(
        retained
            .scan()
            .unenforced_predicate()
            .full_domain()
            .unwrap(),
        &unenforced
    );
    // Empty structural declarations retain these actual owner-frozen facts;
    // they establish neither implication nor runtime pruning permission.
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    let plan = publish_plan(builder, &fixture_constants).unwrap();
    let packages = extract(
        &plan,
        &BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]),
    )
    .unwrap();
    let extracted = &packages[&fragment.id()];
    assert!(extracted.pruning().witnesses().is_empty());
    assert_eq!(extracted.fragment(), &fragment);
    assert_eq!(extracted.calls(), fragment.calls());
    assert_eq!(
        extracted.scans()[&fragment.root()]
            .scan()
            .enforced_predicate()
            .full_domain()
            .unwrap(),
        &enforced
    );
    assert_eq!(
        extracted.scans()[&fragment.root()]
            .scan()
            .unenforced_predicate()
            .full_domain()
            .unwrap(),
        &unenforced
    );
}

#[test]
fn remote_plan_statistics_do_not_grow_a_fragment_package() {
    let mut fixture_constants = ConstantFixture::new();
    let (fragment, _) = literal_fragment(
        FragmentId::new(81),
        FragmentSink::Noop,
        false,
        &mut fixture_constants,
    );
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment.clone()).unwrap();
    let before = publish_plan(builder, &fixture_constants).unwrap();
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_annotation(PlanAnnotation {
        subject: AnnotationSubject::Plan,
        key: "optimizer.table_statistics".into(),
        value: "remote table statistics".repeat(100).into(),
    });
    let after = publish_plan(builder, &fixture_constants).unwrap();
    let before_packages = extract(&before, &BTreeMap::new()).unwrap();
    let after_packages = extract(&after, &BTreeMap::new()).unwrap();
    assert_eq!(
        before_packages.keys().collect::<Vec<_>>(),
        after_packages.keys().collect::<Vec<_>>()
    );
    for (id, before) in &before_packages {
        assert_no_constant_package_equal(before, &after_packages[id]);
    }
    assert_eq!(after.annotations().len(), 1);
}

#[test]
fn package_preserves_same_key_different_lexical_references_for_shared_definition_uses() {
    let mut fixture_constants = ConstantFixture::new();
    let first = SemanticParameterRef {
        id: SemanticParameterId::new(7),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let second = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let fragment = parameter_fragment_with_claims(
        first,
        &[
            ParameterClaimSpec {
                reference: first,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            ParameterClaimSpec {
                reference: second,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
        ],
        true,
    );
    let unit = parameter_unit(&fragment);
    let contexts = unit.control_flow().uses().values().collect::<Vec<_>>();
    assert_eq!(contexts[0].definition, contexts[1].definition);
    assert_ne!(contexts[0].context.use_id, contexts[1].context.use_id);
    let mut input = package_input(fragment.clone(), &mut fixture_constants);
    input.parameters = SemanticParameters::try_new([
        (
            first.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
        (
            second.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
            ),
        ),
    ])
    .unwrap();
    let checked = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    assert_eq!(checked.parameters().entries().len(), 2);
    for (id, reference) in [first, second].into_iter().enumerate() {
        assert_eq!(
            parameter_unit(checked.fragment()).claims()
                [&parameter_unit(checked.fragment()).root_use_ids()[id]]
                .effects
                .environment
                .as_ref(),
            &[reference]
        );
    }
    let mut builder =
        PlanBuilder::new(version()).with_semantic_parameters(input.parameters.clone());
    builder.add_fragment(fragment).unwrap();
    let plan = builder.finish_observed(&Control).unwrap();
    let packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &fixture_pruning_tables(&plan),
        &package_admissions(&plan),
        &Control,
    )
    .unwrap();
    assert_eq!(
        packages[&FragmentId::new(81)].parameters(),
        checked.parameters()
    );

    let mut missing = input.clone();
    missing.parameters = SemanticParameters::try_new([(
        first.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    assert!(
        FragmentPackage::try_new(missing, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("missing semantic parameter ID")
    );
    let mut wrong_key = input.clone();
    wrong_key.parameters = SemanticParameters::try_new([
        (
            first.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
        (
            second.id,
            SemanticParameterValue::StatementStartUtc(
                novarocks_scalar_types::StatementStartUtc::try_new(1, 0).unwrap(),
            ),
        ),
    ])
    .unwrap();
    assert!(
        FragmentPackage::try_new(wrong_key, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("expected key")
    );
    input.parameters = SemanticParameters::try_new([
        (
            first.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
            ),
        ),
        (
            second.id,
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
            ),
        ),
        (
            SemanticParameterId::new(8),
            SemanticParameterValue::TimeZone(
                novarocks_scalar_types::TimeZoneKey::parse("Europe/London").unwrap(),
            ),
        ),
    ])
    .unwrap();
    assert!(
        FragmentPackage::try_new(input, package_admission(), &Control)
            .unwrap_err()
            .to_string()
            .contains("unused definitions")
    );
}

#[test]
fn extraction_preserves_per_occurrence_decimal_policy_and_package_receipt_identity() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut constants = ConstantFixture::new();
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(7),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let fragment = parameter_fragment_with_claims(
        reference,
        &[
            ParameterClaimSpec {
                reference,
                decimal_overflow_policy: ReportError,
            },
            ParameterClaimSpec {
                reference,
                decimal_overflow_policy: OutputNull,
            },
        ],
        true,
    );
    let parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("UTC").unwrap(),
        ),
    )])
    .unwrap();
    let mut input = package_input(fragment.clone(), &mut constants);
    input.parameters = parameters.clone();
    let checked = FragmentPackage::try_new(input.clone(), package_admission(), &Control).unwrap();
    let unit = parameter_unit(checked.fragment());
    let first = unit.root_use_ids()[0];
    let second = unit.root_use_ids()[1];
    assert_eq!(unit.claims()[&first].decimal_overflow_policy, ReportError);
    assert_eq!(unit.claims()[&second].decimal_overflow_policy, OutputNull);
    assert_eq!(
        unit.control_flow().uses()[&first].definition,
        unit.control_flow().uses()[&second].definition
    );
    let changed_fragment = parameter_occurrences_fragment(reference, 2);
    let mut changed = package_input(changed_fragment, &mut constants);
    changed.parameters = parameters.clone();
    let changed = FragmentPackage::try_new(changed, package_admission(), &Control).unwrap();
    assert_eq!(
        unit.control_flow(),
        parameter_unit(changed.fragment()).control_flow()
    );
    assert_eq!(
        unit.claims()[&first].effects,
        parameter_unit(changed.fragment()).claims()[&first].effects
    );
    assert_ne!(unit.claims(), parameter_unit(changed.fragment()).claims());
    assert_ne!(checked.fragment(), changed.fragment());
    let mut builder = PlanBuilder::new(version()).with_semantic_parameters(parameters.clone());
    builder.add_fragment(fragment.clone()).unwrap();
    let plan = builder.finish_observed(&Control).unwrap();
    let packages = extract(&plan, &BTreeMap::new()).unwrap();
    assert_eq!(
        parameter_unit(packages[&fragment.id()].fragment()).claims(),
        unit.claims()
    );
    assert_no_constant_package_equal(&packages[&fragment.id()], &checked);
}

#[test]
fn failed_projection_releases_earlier_outputs_and_restarts_from_the_original_plan() {
    let mut constants = ConstantFixture::new();
    let mut builder = PlanBuilder::new(version());
    for id in [83, 81, 82] {
        let (fragment, _) = literal_fragment(
            FragmentId::new(id),
            FragmentSink::Noop,
            false,
            &mut constants,
        );
        builder.add_fragment(fragment).unwrap();
    }
    let plan = publish_plan(builder, &constants).unwrap();
    let pruning = fixture_pruning_tables(&plan);
    let marker = std::rc::Rc::new(());
    let project = |stop, visited: &mut Vec<_>| {
        map_fragment_packages_input_derived(
            &plan,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &pruning,
            PlanLimits::FROZEN,
            &Control,
            |package| {
                let id = package.fragment().id();
                visited.push(id);
                if Some(id) == stop {
                    return Err(FragmentPackageExtractionError::Control(
                        CompileControlError::DeadlineExceeded,
                    ));
                }
                Ok(marker.clone())
            },
        )
    };
    let mut visited = Vec::new();
    let second = FragmentId::new(82);
    assert_eq!(
        project(Some(second), &mut visited).unwrap_err(),
        FragmentPackageExtractionError::Control(CompileControlError::DeadlineExceeded)
    );
    assert_eq!(visited, [FragmentId::new(81), second]);
    assert_eq!(std::rc::Rc::strong_count(&marker), 1);
    visited.clear();
    let projected = project(None, &mut visited).unwrap();
    assert_eq!(
        visited,
        plan.fragments().keys().copied().collect::<Vec<_>>()
    );
    assert_eq!(projected.keys().copied().collect::<Vec<_>>(), visited);
}
