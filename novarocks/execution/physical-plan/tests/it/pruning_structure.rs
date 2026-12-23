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
use novarocks_connector_types::{ConnectorValue, Domain, ScanColumnId};
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_physical_plan::testkit::package::package_admission;
use novarocks_physical_plan::testkit::pruning::{
    Control, append_filter, append_scan, fixture, package, predicate, properties, pruning_table,
    source_claim, ty,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileControlError, EvaluationDemand, EvaluationRegionId, ExpressionEffectContext,
    MAX_CONTROL_DEPTH, MAX_CONTROL_USE_REFERENCES,
};

mod owned;
#[test]
fn actual_enforced_and_unenforced_domain_fields_borrow_exact_read_and_keep_original_p() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, mut witness) = fixture(false, 1, &mut fixture_constants);
    for field in [PruningDomainField::Enforced, PruningDomainField::Unenforced] {
        witness.target.field = field;
        let checked =
            PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
        assert!(std::ptr::eq(checked.package(), &package));
        assert!(std::ptr::eq(checked.witness(), &witness));
        let read = &package.scans()[&witness.target.scan];
        assert!(std::ptr::eq(checked.read(), read));
        let expected = match field {
            PruningDomainField::Enforced => read.scan().enforced_predicate(),
            PruningDomainField::Unenforced => read.scan().unenforced_predicate(),
        };
        assert!(std::ptr::eq(
            checked.domain(),
            expected.full_domain().unwrap()
        ));
        let NodeKind::Filter { predicates } =
            &package.fragment().nodes()[&witness.sources[0].responsibility.site.node].kind
        else {
            unreachable!()
        };
        assert_eq!(
            checked.sources()[0].definition(),
            package
                .fragment()
                .unit(witness.sources[0].responsibility.site.node)
                .unwrap()
                .root(predicates[0])
                .unwrap()
                .definition
        );
        assert_eq!(
            checked.sources()[0].responsibility().anchor().site,
            witness.sources[0].responsibility.site
        );
    }
}

#[test]
fn stronger_arbitrary_q_can_be_structurally_sound_without_implication_or_pruning_authorization() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let checked = PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
    let expression = package
        .fragment()
        .unit(witness.sources[0].responsibility.site.node)
        .unwrap()
        .definition(checked.sources()[0].definition())
        .unwrap();
    assert!(matches!(
        expression.kind,
        ExprKind::IsNull { negated: true, .. }
    ));
    let domain = &checked.domain().domains().unwrap()[&ScanColumnId::new(0)];
    assert_eq!(
        domain,
        &Domain::single_value(ConnectorValue::BigInt(1)).unwrap()
    );
    assert!(
        !domain
            .values()
            .contains_value(&ConnectorValue::BigInt(2))
            .unwrap()
    );
    // v=2 satisfies this fixture's original IS NOT NULL while q(v)=v=1 is false.
    // Structural success therefore establishes no p=>q or execute privilege.
    assert_eq!(checked.sources().len(), 1);
}
#[test]
fn scan_owned_residual_has_a_zero_edge_path_and_remains_an_exact_p_responsibility() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(true, 1, &mut fixture_constants);
    assert!(witness.sources[0].input_path.is_empty());
    assert_eq!(witness.sources[0].columns[0].values.len(), 1);
    let checked = PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
    let NodeKind::Scan {
        residuals,
        relation,
        occurrence,
        ..
    } = &package.fragment().nodes()[&witness.target.scan].kind
    else {
        unreachable!()
    };
    assert_eq!(*occurrence, witness.target.occurrence);
    assert_eq!(
        checked.sources()[0].definition(),
        package
            .fragment()
            .unit(witness.target.scan)
            .unwrap()
            .root(residuals[0])
            .unwrap()
            .definition
    );
    assert_eq!(relation.predicate_guarantees()[0].predicate, residuals[0]);
    assert_eq!(
        relation.predicate_guarantees()[0].kind,
        PredicateGuaranteeKind::PruningOnly
    );
}
fn project_fixture(
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> (FragmentPackage, PruningDomainWitness) {
    let mut builder = FragmentBuilder::new(FragmentId::new(931));
    let (scan, value) = append_scan(&mut builder, false, fixture_constants);
    let project = builder.reserve_node_id().unwrap();
    let expression = builder
        .define(project, ty(DataType::Int64), ExprKind::input(value))
        .unwrap();
    let expression = builder.root_definition(
        project,
        expression,
        EvaluationDemand::Value,
        RootScope::Port(0),
    );
    let alias = builder
        .add_value(
            ty(DataType::Int64),
            ValueOrigin::Expr {
                node: project,
                root: expression,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: project,
            inputs: Box::from([scan]),
            required_inputs: Box::from([properties()]),
            output_properties: properties(),
            output: OutputPort {
                node: project,
                columns: Box::from([alias]),
            },
            kind: NodeKind::Project {
                expressions: Box::from([(expression, alias)]),
            },
        })
        .unwrap();
    let filter = append_filter(&mut builder, project, alias, 1, fixture_constants);
    let package = package(builder, filter, scan, fixture_constants);
    let (responsibility, context) = source_claim(
        &package,
        PredicateSourceSite {
            node: filter,
            root: RootOrdinal::new(0),
        },
        &[],
    );
    let witness = PruningDomainWitness {
        target: PruningDomainSite {
            fragment: package.fragment().id(),
            scan,
            occurrence: ConnectorReadOccurrenceId::new(17),
            field: PruningDomainField::Unenforced,
        },
        sources: Box::from([PruningSourceWitness {
            responsibility,
            context,
            conjunct_path: Box::default(),
            input_path: Box::from([
                PruningInputEdge {
                    consumer: filter,
                    input_ordinal: 0,
                    producer: project,
                },
                PruningInputEdge {
                    consumer: project,
                    input_ordinal: 0,
                    producer: scan,
                },
            ]),
            columns: Box::from([PruningColumnTrace {
                column: ScanColumnId::new(0),
                values: Box::from([alias, alias, value]),
            }]),
        }]),
    };
    (package, witness)
}
#[test]
fn actual_project_alias_fields_transport_each_column_identity_on_adjacent_edges() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = project_fixture(&mut fixture_constants);
    PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
    assert_ne!(
        witness.sources[0].columns[0].values[1],
        witness.sources[0].columns[0].values[2]
    );
    let mut forged = witness.clone();
    forged.sources[0].input_path = Box::from([PruningInputEdge {
        consumer: witness.sources[0].responsibility.site.node,
        input_ordinal: 0,
        producer: witness.target.scan,
    }]);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidPath
    );
    let mut forged = witness.clone();
    forged.sources[0].columns[0].values[1] = witness.sources[0].columns[0].values[2];
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidTransport
    );
}
#[test]
fn fragment_occurrence_scan_and_exact_source_sites_are_checked_against_the_package() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let mut forged = witness.clone();
    forged.target.fragment = FragmentId::new(u32::MAX);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidFragment
    );
    let mut forged = witness.clone();
    forged.target.occurrence = ConnectorReadOccurrenceId::new(18);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidOccurrence
    );
    for node in [
        NodeId::new(u32::MAX),
        witness.sources[0].responsibility.site.node,
    ] {
        let mut forged = witness.clone();
        forged.target.scan = node;
        assert_eq!(
            PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
            PruningStructureError::InvalidScan
        );
    }
    let mut forged = witness.clone();
    forged.sources[0].responsibility.site.root = RootOrdinal::new(99);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::Source(PredicateSourceError::NotSearchPredicate)
    );
    // Membership in an actual search field is checked before unit lookup.
    // A genuinely absent source node retains the independent InvalidSite law.
    let mut forged = witness.clone();
    forged.sources[0].responsibility.site.node = NodeId::new(u32::MAX);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::Source(PredicateSourceError::InvalidSite)
    );
    let mut forged = witness.clone();
    forged.sources[0].conjunct_path = Box::from([0]);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::Source(PredicateSourceError::NotPositiveConjunction)
    );
}

#[test]
fn exact_p_responsibility_rejects_wrong_fragment_and_another_actual_root_use() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 2, &mut fixture_constants);
    let mut forged = witness.clone();
    forged.sources[0].responsibility.fragment = FragmentId::new(u32::MAX);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::WrongResponsibility
    );

    // Both IDs name actual roots, but only one belongs to the claimed p site.
    assert_ne!(
        witness.sources[0].responsibility.use_id,
        witness.sources[1].responsibility.use_id
    );
    let mut forged = witness.clone();
    forged.sources[0].responsibility.use_id = witness.sources[1].responsibility.use_id;
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::WrongResponsibility
    );
}

#[test]
fn selected_conjunct_context_rejects_wrong_use_domain_and_demand() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 2, &mut fixture_constants);
    let context = witness.sources[0].context;
    let wrong = [
        ExpressionEffectContext {
            use_id: witness.sources[1].context.use_id,
            ..context
        },
        ExpressionEffectContext {
            region: EvaluationRegionId::new(u32::MAX),
            ..context
        },
        ExpressionEffectContext {
            demand: EvaluationDemand::Value,
            ..context
        },
    ];
    for context in wrong {
        let mut forged = witness.clone();
        forged.sources[0].context = context;
        assert_eq!(
            PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
            PruningStructureError::WrongContext
        );
    }
}

#[test]
fn shared_conjunct_definition_preserves_distinct_uses_and_cannot_swap_claimed_context() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let mut builder = FragmentBuilder::new(FragmentId::new(933));
    let (scan, value) = append_scan(&mut builder, false, &mut fixture_constants);
    let filter = builder.reserve_node_id().unwrap();
    let shared = predicate(&mut builder, filter, value, &mut fixture_constants);
    let conjunction = builder
        .define(
            filter,
            ty(DataType::Boolean),
            ExprKind::Conjunction {
                args: Box::from([shared, shared]),
            },
        )
        .unwrap();
    let conjunction = builder.root_definition(
        filter,
        conjunction,
        EvaluationDemand::TruthOnly,
        RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: filter,
            inputs: Box::from([scan]),
            required_inputs: Box::from([properties()]),
            output_properties: properties(),
            output: OutputPort {
                node: filter,
                columns: Box::from([value]),
            },
            kind: NodeKind::Filter {
                predicates: Box::from([conjunction]),
            },
        })
        .unwrap();
    let package = package(builder, filter, scan, &mut fixture_constants);
    let site = PredicateSourceSite {
        node: filter,
        root: RootOrdinal::new(0),
    };
    let witness = PruningDomainWitness {
        target: PruningDomainSite {
            fragment: package.fragment().id(),
            scan,
            occurrence: ConnectorReadOccurrenceId::new(17),
            field: PruningDomainField::Enforced,
        },
        sources: (0..2)
            .map(|ordinal| {
                let (responsibility, context) = source_claim(&package, site, &[ordinal]);
                PruningSourceWitness {
                    responsibility,
                    context,
                    conjunct_path: Box::from([ordinal]),
                    input_path: Box::from([PruningInputEdge {
                        consumer: filter,
                        input_ordinal: 0,
                        producer: scan,
                    }]),
                    columns: Box::from([PruningColumnTrace {
                        column: ScanColumnId::new(0),
                        values: Box::from([value, value]),
                    }]),
                }
            })
            .collect(),
    };
    let checked = PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
    assert_eq!(checked.sources()[0].definition(), shared);
    assert_eq!(checked.sources()[1].definition(), shared);
    assert_eq!(
        witness.sources[0].responsibility,
        witness.sources[1].responsibility
    );
    assert_ne!(
        witness.sources[0].context.use_id,
        witness.sources[1].context.use_id
    );
    assert_ne!(
        witness.sources[0].responsibility.use_id,
        witness.sources[0].context.use_id
    );

    let mut forged = witness.clone();
    forged.sources[0].context = witness.sources[1].context;
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::WrongContext
    );
    let mut forged = witness.clone();
    // Even an actual p root ID cannot stand in for the selected child use.
    forged.sources[0].context.use_id = witness.sources[0].responsibility.use_id;
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::WrongContext
    );
    let mut forged = witness.clone();
    forged.sources[0].conjunct_path = witness.sources[1].conjunct_path.clone();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::WrongContext
    );
}

#[test]
fn input_occurrence_paths_and_column_traces_cannot_invent_local_transport() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    for edge in [
        PruningInputEdge {
            consumer: witness.sources[0].responsibility.site.node,
            input_ordinal: 1,
            producer: witness.target.scan,
        },
        PruningInputEdge {
            consumer: witness.target.scan,
            input_ordinal: 0,
            producer: witness.sources[0].responsibility.site.node,
        },
        PruningInputEdge {
            consumer: witness.sources[0].responsibility.site.node,
            input_ordinal: 0,
            producer: NodeId::new(u32::MAX),
        },
        PruningInputEdge {
            consumer: witness.sources[0].responsibility.site.node,
            input_ordinal: 0,
            producer: witness.sources[0].responsibility.site.node,
        },
    ] {
        let mut forged = witness.clone();
        forged.sources[0].input_path = Box::from([edge]);
        assert_eq!(
            PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
            PruningStructureError::InvalidPath
        );
    }
    let mut forged = witness.clone();
    forged.sources[0].input_path = Box::default();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidPath
    );
    let mut forged = witness.clone();
    forged.sources[0].columns[0].column = ScanColumnId::new(1);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidColumn
    );
    let mut forged = witness.clone();
    forged.sources[0].columns[0].values = Box::from([witness.sources[0].columns[0].values[0]]);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidColumn
    );
    let mut forged = witness.clone();
    forged.sources[0].columns[0].values[1] = ValueId::new(u32::MAX);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidColumn
    );
    let mut forged = witness.clone();
    forged.sources[0].columns[0].values[0] = ValueId::new(u32::MAX);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidTransport
    );
    let mut forged = witness.clone();
    forged.sources[0].columns = Box::from([
        witness.sources[0].columns[0].clone(),
        witness.sources[0].columns[0].clone(),
    ]);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidColumn
    );
}
#[test]
fn every_domain_column_requires_a_trace_and_source_occurrences_are_unique() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let mut forged = witness.clone();
    forged.sources[0].columns = Box::default();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::MissingDomainColumn
    );
    let mut forged = witness.clone();
    forged.sources = Box::from([witness.sources[0].clone(), witness.sources[0].clone()]);
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::DuplicateSource
    );
    let mut forged = witness.clone();
    forged.sources = Box::default();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &forged, &Control::default()).unwrap_err(),
        PruningStructureError::EmptySources
    );
}

fn shared_scan_fixture(
    two_parents: bool,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> (FragmentPackage, PruningDomainWitness) {
    let mut builder = FragmentBuilder::new(FragmentId::new(932));
    let (scan, value) = append_scan(&mut builder, false, fixture_constants);
    let (left, right) = if two_parents {
        (
            append_filter(&mut builder, scan, value, 1, fixture_constants),
            append_filter(&mut builder, scan, value, 1, fixture_constants),
        )
    } else {
        (scan, scan)
    };
    let union = builder.reserve_node_id().unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: union,
            inputs: Box::from([left, right]),
            required_inputs: Box::from([properties(), properties()]),
            output_properties: properties(),
            output: OutputPort {
                node: union,
                columns: Box::from([value]),
            },
            // Pruning ownership is independent of input order. UNION ALL
            // keeps both occurrences without a build-before-probe data gate.
            kind: NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings: Box::from([Box::from([value]), Box::from([value])]),
            },
        })
        .unwrap();
    let source = if two_parents {
        left
    } else {
        append_filter(&mut builder, union, value, 1, fixture_constants)
    };
    let root = if two_parents { union } else { source };
    let package = package(builder, root, scan, fixture_constants);
    let input_path: Box<[PruningInputEdge]> = if two_parents {
        Box::from([PruningInputEdge {
            consumer: left,
            input_ordinal: 0,
            producer: scan,
        }])
    } else {
        Box::from([
            PruningInputEdge {
                consumer: source,
                input_ordinal: 0,
                producer: union,
            },
            PruningInputEdge {
                consumer: union,
                input_ordinal: 0,
                producer: scan,
            },
        ])
    };
    let values = vec![value; input_path.len() + 1].into_boxed_slice();
    let (responsibility, context) = source_claim(
        &package,
        PredicateSourceSite {
            node: source,
            root: RootOrdinal::new(0),
        },
        &[],
    );
    let witness = PruningDomainWitness {
        target: PruningDomainSite {
            fragment: package.fragment().id(),
            scan,
            occurrence: ConnectorReadOccurrenceId::new(17),
            field: PruningDomainField::Enforced,
        },
        sources: Box::from([PruningSourceWitness {
            responsibility,
            context,
            conjunct_path: Box::default(),
            input_path,
            columns: Box::from([PruningColumnTrace {
                column: ScanColumnId::new(0),
                values,
            }]),
        }]),
    };
    (package, witness)
}
#[test]
fn shared_scan_is_rejected_for_distinct_parents_and_for_two_input_occurrences_of_one_parent() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for two_parents in [true, false] {
        let (package, witness) = shared_scan_fixture(two_parents, &mut fixture_constants);
        // Both fixtures have passed the same real plan/cut/package validators.
        assert_eq!(
            PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap_err(),
            PruningStructureError::SharedLocalProducer
        );
    }
}
#[test]
fn entry_and_midwork_control_errors_remain_outer_and_typed() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 300, &mut fixture_constants);
    PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Control {
            failure: Some(failure.clone()),
            ..Default::default()
        };
        assert_eq!(
            PruningDomainStructure::try_new(&package, &witness, &control).unwrap_err(),
            PruningStructureError::Control(failure.clone())
        );
        assert_eq!(*control.work.lock().unwrap(), [0]);
        let control = Control {
            failure: Some(failure.clone()),
            positive_only: true,
            ..Default::default()
        };
        assert_eq!(
            PruningDomainStructure::try_new(&package, &witness, &control).unwrap_err(),
            PruningStructureError::Control(failure)
        );
        assert_eq!(*control.work.lock().unwrap(), [0, 256]);
    }
}
#[test]
fn large_witness_preflight_precedes_projection_and_exact_bound_reaches_shape_validation() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let mut oversized = witness.clone();
    oversized.sources =
        vec![witness.sources[0].clone(); MAX_CONTROL_USE_REFERENCES + 1].into_boxed_slice();
    let mut oversized_trace = witness.clone();
    oversized_trace.sources[0].columns[0].values =
        vec![ValueId::new(0); MAX_CONTROL_USE_REFERENCES].into_boxed_slice();
    let mut deep = witness.clone();
    deep.sources[0].conjunct_path = vec![0; MAX_CONTROL_DEPTH].into_boxed_slice();
    for forged in [oversized, oversized_trace, deep] {
        let control = Control::default();
        assert_eq!(
            PruningDomainStructure::try_new(&package, &forged, &control).unwrap_err(),
            PruningStructureError::TooLarge
        );
        assert_eq!(*control.work.lock().unwrap(), [0]);
    }
    let mut exact = witness.clone();
    // 1 source + 1 edge + 1 trace + trace values = the preflight limit.
    // This malformed trace deliberately claims no valid-program acceptance.
    exact.sources[0].columns[0].values =
        vec![ValueId::new(0); MAX_CONTROL_USE_REFERENCES - 3].into_boxed_slice();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &exact, &Control::default()).unwrap_err(),
        PruningStructureError::InvalidColumn
    );
}

#[test]
fn mandatory_package_pruning_preserves_actual_witnesses_and_full_source_claims() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    assert!(package.pruning().witnesses().is_empty());
    let expected = pruning_table(&package, vec![witness.clone()]);
    let mut input = package.into_input();
    input.pruning = expected.clone();
    let package =
        FragmentPackage::try_new(input, package_admission(), &Control::default()).unwrap();
    assert_eq!(package.pruning(), &expected);
    assert_eq!(package.pruning().fragment(), package.fragment().id());
    assert_eq!(
        package.pruning().witnesses(),
        std::slice::from_ref(&witness)
    );
    let actual = &package.pruning().witnesses()[0];
    let checked = PruningDomainStructure::try_new(&package, actual, &Control::default()).unwrap();
    assert_eq!(
        checked.sources()[0].responsibility().anchor(),
        witness.sources[0].responsibility
    );
    assert_eq!(checked.sources()[0].context(), witness.sources[0].context);
    assert_eq!(
        checked.sources()[0].argument_ordinals(),
        witness.sources[0].conjunct_path.as_ref()
    );
}

#[test]
fn mandatory_package_pruning_rejects_invalid_target_paths_and_occurrence_claims() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 2, &mut fixture_constants);
    let mut invalid_scan = witness.clone();
    invalid_scan.target.scan = NodeId::new(u32::MAX);
    let mut invalid_occurrence = witness.clone();
    invalid_occurrence.target.occurrence = ConnectorReadOccurrenceId::new(18);
    let mut invalid_path = witness.clone();
    invalid_path.sources[0].input_path = Box::default();
    let mut invalid_context = witness.clone();
    invalid_context.sources[0].context = witness.sources[1].context;
    let mut invalid_responsibility = witness.clone();
    invalid_responsibility.sources[0].responsibility.use_id =
        witness.sources[1].responsibility.use_id;
    for (witness, error) in [
        (invalid_scan, PruningStructureError::InvalidScan),
        (invalid_occurrence, PruningStructureError::InvalidOccurrence),
        (invalid_path, PruningStructureError::InvalidPath),
        (invalid_context, PruningStructureError::WrongContext),
        (
            invalid_responsibility,
            PruningStructureError::WrongResponsibility,
        ),
    ] {
        let mut input = package.clone().into_input();
        // The table constructor checks the bounded declaration shape only.
        input.pruning = pruning_table(&package, vec![witness]);
        assert_eq!(
            FragmentPackage::try_new(input, package_admission(), &Control::default()).unwrap_err(),
            FragmentPackageError::Pruning(FrozenPruningError::Structure(error))
        );
    }
    let mut foreign = witness.clone();
    foreign.target.fragment = FragmentId::new(999);
    let mut input = package.into_input();
    input.pruning =
        FrozenFragmentPruning::try_new(foreign.target.fragment, vec![foreign], &Control::default())
            .unwrap();
    assert_eq!(
        FragmentPackage::try_new(input, package_admission(), &Control::default()).unwrap_err(),
        FragmentPackageError::Pruning(FrozenPruningError::WrongFragment)
    );
}

#[test]
fn frozen_pruning_constructor_rejects_duplicate_target_foreign_fragment_and_empty_sources() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let mut foreign = witness.clone();
    foreign.target.fragment = FragmentId::new(999);
    let mut empty = witness.clone();
    empty.sources = Box::default();
    for (witnesses, error) in [
        (
            vec![witness.clone(), witness],
            FrozenPruningError::DuplicateTarget,
        ),
        (vec![foreign], FrozenPruningError::WrongFragment),
        (vec![empty], FrozenPruningError::EmptySources),
    ] {
        assert_eq!(
            FrozenFragmentPruning::try_new(package.fragment().id(), witnesses, &Control::default())
                .unwrap_err(),
            error
        );
    }
}

#[test]
fn frozen_pruning_reference_limit_is_combined_across_distinct_targets() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let mut enforced = witness.clone();
    let mut unenforced = witness;
    unenforced.target.field = PruningDomainField::Unenforced;
    // Two targets + two sources + two edges + two traces = eight references.
    // Trace lengths here exercise declaration counting, not semantic validity.
    let values_per_target = (MAX_CONTROL_USE_REFERENCES - 8) / 2;
    enforced.sources[0].columns[0].values = vec![ValueId::new(0); values_per_target].into();
    unenforced.sources[0].columns[0].values = vec![ValueId::new(0); values_per_target].into();
    for witness in [&enforced, &unenforced] {
        assert_eq!(
            pruning_table(&package, vec![witness.clone()])
                .dynamic_items_observed(&Control::default())
                .unwrap(),
            MAX_CONTROL_USE_REFERENCES / 2
        );
    }
    let exact = pruning_table(&package, vec![enforced.clone(), unenforced.clone()]);
    assert_eq!(
        exact.dynamic_items_observed(&Control::default()).unwrap(),
        MAX_CONTROL_USE_REFERENCES
    );
    let mut near = unenforced.clone();
    near.sources[0].columns[0].values = vec![ValueId::new(0); values_per_target - 1].into();
    assert_eq!(
        pruning_table(&package, vec![enforced.clone(), near])
            .dynamic_items_observed(&Control::default())
            .unwrap(),
        MAX_CONTROL_USE_REFERENCES - 1
    );
    unenforced.sources[0].columns[0].values = vec![ValueId::new(0); values_per_target + 1].into();
    assert_eq!(
        FrozenFragmentPruning::try_new(
            package.fragment().id(),
            vec![enforced, unenforced],
            &Control::default(),
        )
        .unwrap_err(),
        FrozenPruningError::TooLarge
    );
}

#[test]
fn frozen_pruning_and_mandatory_package_preserve_typed_entry_and_first_positive_work_failures() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 300, &mut fixture_constants);
    let table = pruning_table(&package, vec![witness.clone()]);
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for positive_only in [false, true] {
            let control = Control {
                failure: Some(failure.clone()),
                positive_only,
                ..Default::default()
            };
            assert_eq!(
                FrozenFragmentPruning::try_new(
                    package.fragment().id(),
                    vec![witness.clone()],
                    &control,
                )
                .unwrap_err(),
                FrozenPruningError::Control(failure.clone())
            );
            assert_eq!(
                *control.work.lock().unwrap(),
                if positive_only { vec![0, 256] } else { vec![0] }
            );
            let control = Control {
                failure: Some(failure.clone()),
                positive_only,
                ..Default::default()
            };
            assert_eq!(
                table.dynamic_items_observed(&control).unwrap_err(),
                FrozenPruningError::Control(failure.clone())
            );
            assert_eq!(
                *control.work.lock().unwrap(),
                if positive_only { vec![0, 256] } else { vec![0] }
            );
            let control = Control {
                failure: Some(failure.clone()),
                positive_only,
                ..Default::default()
            };
            let mut input = package.clone().into_input();
            input.pruning = table.clone();
            assert_eq!(
                FragmentPackage::try_new(input, package_admission(), &control).unwrap_err(),
                FragmentPackageError::Control(failure.clone())
            );
            let work = control.work.lock().unwrap();
            assert_eq!(work.first(), Some(&0));
            if positive_only {
                // Package admission now observes a short preflight before the
                // pruning walk. A first-positive refusal must stop there;
                // the two direct pruning ports above still exercise real256.
                let last = *work.last().unwrap();
                assert!((1..=256).contains(&last));
                assert!(work[..work.len() - 1].iter().all(|units| *units == 0));
            } else {
                assert_eq!(work.as_slice(), &[0]);
            }
        }
    }
}

#[test]
fn binding_only_side_cannot_supply_a_pruning_witness() {
    use novarocks_connector_types::{FrozenConnectorScan, ScanPredicate};
    use novarocks_physical_plan::testkit::pruning::public_read;
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (original, mut witness) = fixture(false, 1, &mut constants);
    let mut input = original.into_input();
    let id = witness.target.scan;
    let read = input.scans.remove(&id).unwrap();
    let scan = read.scan();
    let projected = FrozenConnectorScan::try_new(
        scan.recipe().clone(),
        scan.assignments().to_vec(),
        ScanPredicate::bindings(scan.enforced_predicate().full_domain().unwrap()),
        scan.unenforced_predicate().clone(),
        None,
        vec![],
    )
    .unwrap();
    input
        .scans
        .insert(id, public_read(&input.fragment, id, projected).unwrap());
    let package =
        FragmentPackage::try_new(input, package_admission(), &Control::default()).unwrap();
    assert_eq!(
        PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap_err(),
        PruningStructureError::MissingDomainColumn
    );
    witness.target.field = PruningDomainField::Unenforced;
    PruningDomainStructure::try_new(&package, &witness, &Control::default()).unwrap();
}
