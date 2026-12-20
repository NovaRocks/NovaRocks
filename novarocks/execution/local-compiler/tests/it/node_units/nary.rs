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

use super::RefusingControl;
use crate::units;
use crate::units::PureUnitFixture;
use arrow_schema::DataType;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression::StaticExprKind;
use novarocks_expression_types::*;
use novarocks_functions::{FunctionArgumentType, PureEngineFunctionCatalog};
use novarocks_local_compiler::{
    FragmentCompileError, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{ProgramNodeKind, ProgramRootRef};
use novarocks_physical_plan::{
    Fragment, FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage, FragmentPackageInput,
    FragmentSink, FrozenFragmentPruning, NodeId, PipelineDopDomain, PlanVersionId, ResultField,
    ResultPort, ValueDef, ValueId, ValueOrigin,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, ControlShape, EvaluationDemand, FunctionValueType,
    PureCompileControl, SemanticParameters, ValueLogicalType,
};
use std::collections::BTreeMap;

use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn functions() -> PureEngineFunctionCatalog {
    crate::fragment_fixture::rng_subset()
}

#[derive(Clone, Copy)]
enum Connective {
    And,
    Or,
}
impl Connective {
    fn shape(self) -> ControlShape {
        match self {
            Self::And => ControlShape::Conjunction,
            Self::Or => ControlShape::Disjunction,
        }
    }
    fn kind(self, args: Box<[ExprId]>) -> ExprKind {
        match self {
            Self::And => ExprKind::Conjunction { args },
            Self::Or => ExprKind::Disjunction { args },
        }
    }
}
#[derive(Clone, Copy)]
enum Use {
    Value,
    TruthOnly,
}
struct Fixture {
    constants: novarocks_physical_plan::ConstantPools,
    fragment: Fragment,
}
fn fixture(op: Connective, mode: Use, width: usize) -> Result<Fixture, Box<dyn std::error::Error>> {
    let fragment_id = FragmentId::new(91);
    let source = NodeId::new(u32::MAX);
    let input = NodeId::new(41);
    let root = NodeId::new(0);
    let boolean = FunctionValueType::new(DataType::Boolean, true);
    // Leave room for the builder's generated Project result identities.
    let values = [
        ValueId::new(3),
        ValueId::new(100),
        ValueId::new(u32::MAX - 32),
    ];
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(fragment_id);
    builder
        .add_values(source, Box::from([Box::default()]), Box::default())
        .unwrap();
    let mut items = vec![];
    let mut operands = vec![];
    for value in values {
        let ty = boolean.clone();
        let definition = builder
            .fixture_definition(
                input,
                ty.clone(),
                novarocks_local_compiler::testkit::constants::null(
                    &mut constants,
                    &ty,
                    novarocks_local_compiler::testkit::options().constants,
                ),
            )
            .unwrap();
        let definition = builder
            .fixture_occurrence(
                input,
                definition,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )
            .unwrap();
        builder
            .insert_value(ValueDef {
                id: value,
                ty: ty.clone(),
                origin: ValueOrigin::Expr {
                    node: input,
                    root: definition,
                },
            })
            .unwrap();
        items.push((definition, value));
        operands.push(
            builder
                .fixture_definition(root, ty, ExprKind::input(value))
                .unwrap(),
        );
    }
    builder
        .add_project(input, source, items.into_boxed_slice(), Box::from(values))
        .unwrap();
    // Neither ValueId nor definition order establishes the argument order.
    let order = [operands[2], operands[0], operands[1]];
    let args = (0..width)
        .map(|ordinal| order[ordinal % 3])
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let result_type = boolean;
    let connective = builder
        .fixture_definition(root, result_type.clone(), op.kind(args))
        .unwrap();
    let output_root = builder
        .fixture_occurrence(
            root,
            connective,
            match mode {
                Use::Value => EvaluationDemand::Value,
                Use::TruthOnly => EvaluationDemand::TruthOnly,
            },
            RootScope::Port(0),
        )
        .unwrap();
    match mode {
        Use::Value => {
            let result = builder
                .add_value(
                    result_type,
                    ValueOrigin::Expr {
                        node: root,
                        root: output_root,
                    },
                )
                .unwrap();
            builder
                .add_project(
                    root,
                    input,
                    Box::from([(output_root, result)]),
                    Box::from([result]),
                )
                .unwrap();
        }
        Use::TruthOnly => {
            builder
                .add_filter(root, input, Box::from([output_root]))
                .unwrap();
        }
    }
    seal_pure(&mut builder, input)?;
    seal_pure(&mut builder, root)?;
    let fragment = builder.finish_definition(
        root,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )?;
    Ok(Fixture {
        constants,
        fragment,
    })
}
fn seal_pure(builder: &mut FragmentBuilder, node: NodeId) -> Result<(), UnitError> {
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work =
        novarocks_scalar_types::CompileCheckpoints::try_new(&Control, CompilePhase::Validate)?;
    let unit = draft
        .seal(ports, &mut work)?
        .finish(BTreeMap::new(), &mut work)?;
    builder.install_unit(node, Arc::new(unit)).unwrap();
    Ok(())
}
fn root(program: &novarocks_local_program::LocalProgram) -> ProgramRootRef {
    match program.graph().nodes()[2].kind() {
        ProgramNodeKind::Project { exprs, .. } => exprs[0],
        ProgramNodeKind::Filter { predicates, .. } => predicates[0],
        _ => panic!("actual node root"),
    }
}
fn package(fixture: Fixture) -> Arc<FragmentPackage> {
    assert!(
        fixture
            .fragment
            .nodes()
            .values()
            .filter_map(|node| node.expressions.as_ref())
            .all(|unit| unit.claims().is_empty())
    );
    assert!(fixture.fragment.calls().entries().is_empty());
    let root = fixture
        .fragment
        .nodes()
        .get(&fixture.fragment.root())
        .unwrap();
    let result = ResultPort {
        fragment: fixture.fragment.id(),
        output: root.output.clone(),
        fields: root
            .output
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, &value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("result_{ordinal}").into_boxed_str(),
                alias: None,
                value,
                ty: fixture.fragment.values()[&value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    let fragment_id = fixture.fragment.id();
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([91; 16]).unwrap(),
                constants: fixture.constants,

                fragment: fixture.fragment,
                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters: SemanticParameters::try_new([]).unwrap(),
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                pruning: FrozenFragmentPruning::try_new(fragment_id, vec![], &Control).unwrap(),
                layouts: Default::default(),
            },
            novarocks_local_compiler::testkit::ADMISSION,
            &Control,
        )
        .unwrap(),
    )
}
fn compile(
    package: Arc<FragmentPackage>,
    functions: &PureEngineFunctionCatalog,
    control: &dyn PureCompileControl,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    compile_fragment(
        validate_fragment_connectors(package, &connectors, &Control).unwrap(),
        functions,
        novarocks_local_compiler::testkit::options(),
        control,
    )
}

#[test]
fn ordered_nullable_nary_three_and_wide_320_lower_into_one_intrinsic_definition_without_call_tokens()
 {
    let functions = functions();
    for op in [Connective::And, Connective::Or] {
        for mode in [Use::Value, Use::TruthOnly] {
            for width in [3, 320] {
                let source = package(fixture(op, mode, width).unwrap());
                let program = compile(source.clone(), &functions, &Control).unwrap();
                let reference = root(&program);
                let (unit, compiled_root) = units::compiled_root(&program, reference);
                let calls = program.resolved_calls();
                assert!(calls.calls().is_empty());
                assert!(source.calls().entries().is_empty());
                let arena = unit.definitions();
                assert_eq!(
                    program
                        .units()
                        .iter()
                        .map(|unit| unit.definitions().nodes().len())
                        .sum::<usize>(),
                    7
                );
                assert!(!program.units().iter().any(|unit| {
                    unit.definitions()
                        .nodes()
                        .iter()
                        .any(|node| matches!(node.kind(), StaticExprKind::BoundCall { .. }))
                }));
                let flow = unit.control_flow();
                let invocation = &flow.uses()[&compiled_root.use_id];
                let physical_unit = source.fragment().nodes()[&NodeId::new(0)]
                    .expressions
                    .as_deref()
                    .unwrap();
                let physical_root = physical_unit.root_use(RootOrdinal::new(0)).unwrap();
                assert_eq!(invocation.control, op.shape());
                assert_eq!(
                    invocation.context.region,
                    physical_unit.control_flow().uses()[&physical_root]
                        .context
                        .region
                );
                let expected_demand = match mode {
                    Use::Value => EvaluationDemand::Value,
                    Use::TruthOnly => EvaluationDemand::TruthOnly,
                };
                assert_eq!(invocation.context.demand, expected_demand);
                assert_eq!(invocation.arguments.len(), width);
                assert_eq!(compiled_root.demand, expected_demand);
                let args = match arena.node(invocation.definition).unwrap().kind() {
                    StaticExprKind::NaryAnd { args } if matches!(op, Connective::And) => args,
                    StaticExprKind::NaryOr { args } if matches!(op, Connective::Or) => args,
                    _ => panic!("direct n-ary definition"),
                };
                assert_eq!(args.len(), width);
                assert_ne!(args[0], args[1]);
                assert_ne!(args[1], args[2]);
                if width > 3 {
                    assert_eq!(args[0], args[3]);
                }
                let physical_args = match &physical_unit
                    .definition(fixture_definition(&source))
                    .unwrap()
                    .kind
                {
                    ExprKind::Conjunction { args } | ExprKind::Disjunction { args } => args,
                    _ => panic!("actual physical n-ary root"),
                };
                for (ordinal, (&definition, child_use)) in
                    args.iter().zip(&invocation.arguments).enumerate()
                {
                    let child = &flow.uses()[child_use];
                    assert_eq!(child.definition, definition);
                    assert_eq!(child.context.demand, expected_demand);
                    assert_eq!(child.context.region, invocation.context.region);
                    assert_eq!(
                        physical_unit.control_flow().uses()[child_use].definition,
                        physical_args[ordinal]
                    );
                    if ordinal > 0 {
                        assert_ne!(*child_use, invocation.arguments[ordinal - 1]);
                    }
                    let FunctionArgumentType::Value(ty) =
                        unit.types().get(definition.index()).unwrap()
                    else {
                        panic!("Boolean child")
                    };
                    assert_eq!(ty, &FunctionValueType::new(DataType::Boolean, true));
                }
                let FunctionArgumentType::Value(ty) =
                    unit.types().get(invocation.definition.index()).unwrap()
                else {
                    panic!("Boolean result")
                };
                assert_eq!(ty.data_type(), &DataType::Boolean);
                assert!(ty.nullable());
                assert_eq!(ty.logical_type(), ValueLogicalType::Physical);
                assert_eq!(program.graph().nodes().len(), 3);
                assert_eq!(program.provenance().operators().len(), 3);
                assert!(matches!(
                    program.graph().nodes()[0].kind(),
                    ProgramNodeKind::Values { .. }
                ));
                assert_eq!(
                    program.graph().nodes()[2]
                        .output_layout()
                        .schema()
                        .field(0)
                        .name(),
                    "result_0"
                );
            }
        }
    }
}
#[test]
fn wide_nary_compile_observes_actual_entry_interior_and_tail_with_original_typed_control() {
    let functions = functions();
    let source = package(fixture(Connective::And, Use::Value, 320).unwrap());
    let recorder = RefusingControl::new(CompileControlError::Cancelled, usize::MAX);
    let _ = compile(source.clone(), &functions, &recorder).unwrap();
    let trace = recorder.trace.lock().unwrap().clone();
    assert!(trace.iter().any(|(_, units)| *units == 256));
    assert!(trace.iter().all(|(_, units)| *units <= 256));
    for index in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = RefusingControl::new(cause.clone(), index);
            assert!(
                matches!(compile(source.clone(), &functions, &control), Err(FragmentCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
        }
    }
}

fn fixture_definition(package: &FragmentPackage) -> ExprId {
    package.fragment().nodes()[&NodeId::new(0)]
        .expressions
        .as_deref()
        .unwrap()
        .root(RootOrdinal::new(0))
        .unwrap()
        .definition
}
