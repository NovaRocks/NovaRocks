// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Provider-read scans built through the real physical builders, package
//! extraction and pure provider validation, then compiled into the final
//! LocalProgram owner. The provider compiler is a pure contract fixture that
//! canonicalizes private bytes; it is not an installed Iceberg or Paimon port.

use novarocks_expression::StaticExprKind;

use super::*;
use crate::testkit::units::compiled_root;
use novarocks_connector_types::*;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_program::{
    BindingRequirement, CompiledScanInput, LocalProgram, ProgramNodeId, ProgramNodeKind,
    ScanSourceKind, StaticSinkProgram,
};
use novarocks_physical_plan::*;
use novarocks_scalar_types::EvaluationDemand;
use std::collections::BTreeSet;
pub(super) fn functions() -> PureEngineFunctionCatalog {
    crate::test_catalogue::predicate(novarocks_scalar_types::OperatorFunction::GreaterThan)
}

use crate::testkit::scan::*;
fn fixture(spec: Spec) -> Fixture {
    build_scan(spec, &functions())
}
fn compile_with(
    fixture: &Fixture,
    sink: Sink,
    control: &dyn PureCompileControl,
) -> Result<LocalProgram, FragmentCompileError> {
    let validated =
        validate_fragment_providers(Arc::clone(&fixture.package), &providers(), &FixtureControl)
            .unwrap();
    let root_sink_dop = match sink {
        Sink::Gather => None,
        Sink::Result(_) => Some(1),
    };
    compile_fragment(validated, &functions(), options(root_sink_dop), control)
}

fn compile(spec: Spec) -> Result<LocalProgram, FragmentCompileError> {
    compile_with(&fixture(spec), spec.sink, &FixtureControl)
}

fn refused(spec: Spec, expected: &str) {
    match compile(spec) {
        Err(FragmentCompileError::Unsupported { node, feature }) => {
            assert_eq!(feature, expected);
            assert!(node.is_some(), "a scan refusal names its physical node");
        }
        Err(other) => panic!("expected refusal {expected:?}, got {other:?}"),
        Ok(_) => panic!("expected refusal {expected:?}, got a program"),
    }
}

fn scan_address() -> BTreeMap<ProgramNodeId, CompiledScanInput> {
    BTreeMap::from([(
        ProgramNodeId::new(0),
        CompiledScanInput {
            scan_node: SCAN.get(),
        },
    )])
}

#[test]
fn residual_scan_compiles_to_the_provider_layout_seal_address_and_residual_root() {
    let fixture = fixture(Spec::slice());
    let program = compile_with(&fixture, Sink::Gather, &FixtureControl).unwrap();
    let graph = program.graph();
    assert_eq!(graph.nodes().len(), 1);
    let node = &graph.nodes()[0];
    assert_eq!(node.local_id(), ProgramNodeId::new(0));
    let ProgramNodeKind::Scan {
        source,
        runtime_filters,
        residuals,
        limit,
    } = node.kind()
    else {
        panic!("Scan");
    };
    assert!(runtime_filters.is_empty());
    assert!(limit.is_none());
    // The complete-input provider seal, with canonical private bytes and the
    // borrowed public facts of the checked package.
    let original = &fixture.package.scans()[&SCAN];
    assert_eq!(source.frozen().public_facts(), original.public_facts());
    assert_eq!(
        source.frozen().scan().assignments(),
        original.scan().assignments()
    );
    assert_eq!(
        source
            .frozen()
            .scan()
            .recipe()
            .relation()
            .table()
            .payload()
            .as_ref(),
        b"validated"
    );
    // Execution projection stays metadata-free; source facts remain on its
    // original provider recipe owner, independently of layout semantics.
    let source_facts = source
        .frozen()
        .public_facts()
        .source_schema_facts()
        .unwrap();
    assert_eq!(
        source_facts
            .schema_attributes()
            .get("provider.schema")
            .map(String::as_str),
        Some("generation-1")
    );
    assert_eq!(source_facts.field_fact(&[0]).unwrap().field_id(), Some(1));
    let layout = node.output_layout();
    assert_eq!(layout.schema().as_ref(), &public_schema());
    assert_eq!(layout.slots().len(), 2);
    // The physical scan node is the explicit runtime split address.
    assert_eq!(program.scan_inputs(), &scan_address());
    assert!(program.exchange_inputs().is_empty());
    let requirements = graph.requirements().entries();
    assert_eq!(requirements.len(), 2);
    assert!(requirements.iter().any(|requirement| matches!(
        requirement,
        BindingRequirement::Scan {
            node,
            kind: ScanSourceKind::TypedConnector { relation },
            layout: required,
        } if *node == ProgramNodeId::new(0)
            && relation == source.relation_header()
            && required.slots() == layout.slots()
    )));
    assert!(
        requirements
            .iter()
            .any(|requirement| matches!(requirement, BindingRequirement::ExchangeOutput { .. }))
    );
    assert!(matches!(
        graph.sink(),
        Some(StaticSinkProgram::DataStream { .. })
    ));
    // The one residual is the scan's own TruthOnly root over its output.
    assert_eq!(residuals.len(), 1);
    let predicate = residuals[0];
    let (unit, root) = compiled_root(&program, predicate);
    let invocation = &unit.control_flow().uses()[&root.use_id];
    assert_eq!(invocation.definition, root.definition);
    assert_eq!(invocation.context.demand, EvaluationDemand::TruthOnly);
    let StaticExprKind::BoundCall { args } =
        unit.definitions().node(root.definition).unwrap().kind()
    else {
        panic!("selected comparison survives lowering")
    };
    let [column, _] = args[..] else {
        panic!("two comparison operands")
    };
    assert!(matches!(
        unit.definitions().node(column).unwrap().kind(),
        StaticExprKind::Input
    ));
    let input = unit.input(invocation.arguments[0]).unwrap();
    assert_eq!(input.ordinal, 0);
    assert!(Arc::ptr_eq(
        unit.scope(input.scope).unwrap().schema(),
        layout.schema()
    ));
    let Some(novarocks_expression::evaluator_view::UnitStateTemplate::Scalar { kernel, .. }) =
        novarocks_expression::evaluator_view::state_template(unit, root.use_id)
    else {
        panic!("installed ordered comparison")
    };
    assert_eq!(
        kernel.contract().call().function_id(),
        &novarocks_scalar_types::OperatorFunction::GreaterThan.function_id()
    );
}

#[test]
fn plain_scan_has_no_conjunct_and_no_root() {
    let program = compile(Spec {
        residuals: 0,
        guarantee: Guarantee::None,
        ..Spec::slice()
    })
    .unwrap();
    let ProgramNodeKind::Scan { residuals, .. } = program.graph().nodes()[0].kind() else {
        panic!("Scan");
    };
    assert!(residuals.is_empty());
    assert!(program.units().is_empty());
    assert_eq!(program.scan_inputs(), &scan_address());
}

#[test]
fn transparent_filter_over_the_unconstrained_scan_reads_the_scan_port() {
    let program = compile(Spec {
        filter: true,
        ..Spec::slice()
    })
    .unwrap();
    let graph = program.graph();
    assert_eq!(graph.nodes().len(), 2);
    assert!(matches!(
        graph.nodes()[1].kind(),
        ProgramNodeKind::Filter { input, .. } if *input == ProgramNodeId::new(0)
    ));
    assert_eq!(program.scan_inputs(), &scan_address());
    let ProgramNodeKind::Filter { predicates, .. } = graph.nodes()[1].kind() else {
        unreachable!()
    };
    let (unit, root) = compiled_root(&program, predicates[0]);
    let invocation = &unit.control_flow().uses()[&root.use_id];
    let input = unit.input(invocation.arguments[0]).unwrap();
    assert_eq!(input.ordinal, 1);
    assert!(Arc::ptr_eq(
        unit.scope(input.scope).unwrap().schema(),
        graph.nodes()[0].output_layout().schema()
    ));
}

#[test]
fn broadcast_join_probing_the_unconstrained_scan_inherits_its_placement() {
    let program = compile(Spec {
        join: true,
        ..Spec::slice()
    })
    .unwrap();
    let graph = program.graph();
    let (scan, _) = graph
        .nodes()
        .iter()
        .enumerate()
        .find(|(_, node)| matches!(node.kind(), ProgramNodeKind::Scan { .. }))
        .expect("the probe scan");
    assert!(
        graph
            .nodes()
            .iter()
            .any(|node| matches!(node.kind(), ProgramNodeKind::Join { .. })),
        "the join compiles over the unconstrained scan"
    );
    assert_eq!(
        program.scan_inputs(),
        &BTreeMap::from([(
            ProgramNodeId::new(scan),
            CompiledScanInput {
                scan_node: SCAN.get(),
            },
        )])
    );
}

#[test]
fn union_all_of_two_runtime_split_scans_inherits_their_placement() {
    let program = compile(Spec {
        union: true,
        ..Spec::slice()
    })
    .unwrap();
    let graph = program.graph();
    let scans = graph
        .nodes()
        .iter()
        .filter(|node| matches!(node.kind(), ProgramNodeKind::Scan { .. }))
        .count();
    assert_eq!(scans, 2, "both reads compile as scans");
    assert!(
        graph
            .nodes()
            .iter()
            .any(|node| matches!(node.kind(), ProgramNodeKind::UnionAll { .. })),
        "the union compiles over the unconstrained scans"
    );
    assert_eq!(
        program
            .scan_inputs()
            .values()
            .map(|input| input.scan_node)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([SCAN.get(), SCAN2.get()])
    );
}

#[test]
fn primitive_exact_provider_guarantee_preserves_its_validated_recipe() {
    let program = compile(Spec {
        guarantee: Guarantee::Exact,
        ..Spec::slice()
    })
    .unwrap();
    let ProgramNodeKind::Scan {
        source, residuals, ..
    } = program.graph().nodes()[0].kind()
    else {
        panic!("Scan");
    };
    assert_eq!(
        source
            .frozen()
            .scan()
            .recipe()
            .relation()
            .table()
            .payload()
            .as_ref(),
        b"validated"
    );
    assert_eq!(residuals.len(), 1);
    assert_eq!(program.scan_inputs().len(), 1);
}

#[test]
fn metadata_read_compiles_as_work_unit_scan() {
    let program = compile(Spec {
        metadata: true,
        kind: ConnectorReadRelationKind::SystemTable,
        ..Spec::slice()
    })
    .expect("system table work-unit scan compiles");
    assert_eq!(program.scan_inputs().len(), 1);
}

#[test]
fn metadata_relation_with_a_non_system_kind_is_invalid() {
    let fixture = fixture(Spec {
        metadata: true,
        kind: ConnectorReadRelationKind::SystemTable,
        ..Spec::slice()
    });
    let mut node = fixture.package.fragment().nodes()[&SCAN].clone();
    let NodeKind::Scan { relation, .. } = &mut node.kind else {
        panic!("scan");
    };
    let Relation::Metadata(metadata) = relation.as_mut() else {
        panic!("metadata");
    };
    metadata.read.relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(&binding(), ConnectorCodecCategory::ReadTable, b"table"),
        payload(&binding(), ConnectorCodecCategory::ReadView, b"view"),
    );
    let mut work = CompileCheckpoints::try_new(&FixtureControl, CompilePhase::Validate).unwrap();
    assert!(matches!(
        crate::scan::admit_scan(&node, None, &mut work),
        Err(FragmentCompileError::Invalid(
            "metadata relation is not a system table"
        ))
    ));
}

#[test]
fn unsupported_scan_shapes_are_refused_explicitly() {
    refused(
        Spec {
            reordered: true,
            ..Spec::slice()
        },
        "scan output differs from its ordered provider outputs",
    );
    refused(
        Spec {
            kind: ConnectorReadRelationKind::MergeTable,
            ..Spec::slice()
        },
        "provider relation other than a table",
    );
}

#[test]
fn change_reads_use_the_frozen_provider_work_unit_and_exact_output_types() {
    for kind in [
        ConnectorReadRelationKind::ChangeWindow,
        ConnectorReadRelationKind::TableFunction,
    ] {
        let source = Spec {
            kind,
            ..Spec::slice()
        };
        let program =
            compile(source).expect("a frozen change read compiles through the scan owner");
        assert_eq!(program.scan_inputs().len(), 1);
        let graph = program.graph();
        let scan = graph
            .nodes()
            .iter()
            .find(|node| matches!(node.kind(), ProgramNodeKind::Scan { .. }))
            .expect("a provider scan");
        assert_eq!(scan.output_layout().schema().as_ref(), &public_schema());
    }
}

#[test]
fn scan_rooted_result_publishes_provider_names_only_when_labels_match() {
    let labels = Sink::Result(["v0", "v1"]);
    let program = compile(Spec {
        sink: labels,
        ..Spec::slice()
    })
    .unwrap();
    assert!(matches!(
        program.graph().sink(),
        Some(StaticSinkProgram::Result)
    ));
    assert!(program.graph().requirements().entries().iter().any(
        |requirement| matches!(requirement, BindingRequirement::ResultSink { layout }
            if layout.schema().as_ref() == &public_schema())
    ));
    // The layout cannot be relabeled, so a different SQL label is refused,
    // also through a transparent Filter that reuses the scan's schema.
    for filter in [false, true] {
        refused(
            Spec {
                sink: Sink::Result(["v0", "renamed"]),
                filter,
                ..Spec::slice()
            },
            "result labels differ from the provider scan layout",
        );
    }
}

#[test]
fn every_scan_compile_callback_keeps_the_original_control_cause() {
    let fixture = fixture(Spec::slice());
    let baseline = Trace::new(None);
    compile_with(&fixture, Sink::Gather, &baseline).unwrap();
    let expected = baseline.events.lock().unwrap().clone();
    assert!(expected.iter().any(|(_, units)| *units > 0));
    for at in 0..expected.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Trace::new(Some((at, cause.clone())));
            assert!(matches!(
                compile_with(&fixture, Sink::Gather, &control),
                Err(FragmentCompileError::Control(actual)) if actual == cause
            ));
            assert_eq!(*control.events.lock().unwrap(), expected[..=at]);
        }
    }
}

#[test]
fn provider_read_recipes_must_cover_exactly_the_scan_nodes() {
    let fixture = fixture(Spec::slice());
    let validated = |edit: fn(&mut BTreeMap<NodeId, ConnectorReadProgramRecipe>)| {
        let mut validated = validate_fragment_providers(
            Arc::clone(&fixture.package),
            &providers(),
            &FixtureControl,
        )
        .unwrap();
        edit(&mut validated.reads);
        compile_fragment(validated, &functions(), options(None), &FixtureControl)
    };
    // A scan without its validated recipe is never lowered from the package.
    assert!(matches!(
        validated(|reads| reads.clear()),
        Err(FragmentCompileError::Invalid(
            "scan has no provider read recipe"
        ))
    ));
    // A recipe naming no scan node is not silently dropped.
    assert!(matches!(
        validated(|reads| {
            let recipe = reads[&SCAN].clone();
            reads.insert(NodeId::new(99), recipe);
        }),
        Err(FragmentCompileError::Invalid(
            "provider read recipe names no admitted scan node"
        ))
    ));
}
