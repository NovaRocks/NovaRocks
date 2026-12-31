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

//! Join lowering: orientation normalization with kind mirroring, per-use
//! lexical sources, direct hash results and nested-loop selection,
//! and explicit refusals. Fixtures are authored with the real physical
//! builder and published as checked packages.

use crate::units::PureUnitFixture;
use arrow_schema::DataType;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression::StaticExprKind;
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_compiler::{
    FragmentCompileError, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    JoinOutputSource::{Build, Mark, Probe},
    JoinType, LocalOperatorOrigin, LocalProgram, NestedLoopJoinType, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramNodeId, ProgramNodeKind, ProgramRootRef,
};
use novarocks_physical_plan::{
    Distribution, Fragment, FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage,
    FragmentPackageInput, FragmentSink, JoinDistribution, JoinKey, JoinKind, JoinSide,
    NestLoopJoinDistribution, NodeId, NodeKind, PhysicalProperties, PipelineDopDomain,
    PlanVersionId, ResultField, ResultPort, RowMultiplicity, ValueId, ValueOrigin,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
    SemanticParameters,
};
use std::collections::BTreeMap;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn functions() -> PureEngineFunctionCatalog {
    crate::catalogue::FUNCTIONS.predicate(novarocks_scalar_types::OperatorFunction::LessThan)
}

fn int64() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}

fn int64_nullable() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, true)
}

const LEFT: NodeId = NodeId::new(10);
const RIGHT: NodeId = NodeId::new(20);
const JOIN: NodeId = NodeId::new(30);

#[derive(Clone, Copy, Debug)]
enum Family {
    Hash {
        kind: JoinKind,
        build_side: JoinSide,
        null_safe: bool,
    },
    NestLoop {
        kind: JoinKind,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Residual {
    None,
    /// `left.v < right.w`.
    Separate,
    /// `<left key definition> < right.w`: one definition shared by the probe
    /// key root and the residual root.
    SharedKey,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Output {
    /// Every output occurrence the kind may publish, in physical input order.
    Natural,
    /// `[right.w (or its NULL extension), left.k]`.
    Permuted,
    Empty,
    Repeated,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    family: Family,
    residual: Residual,
    output: Output,
}

struct Fixture {
    package: Arc<FragmentPackage>,
    /// `[k, v]` of the left Values and `[k, w]` of the right Values.
    left: [ValueId; 2],
    right: [ValueId; 2],
    output: Vec<ValueId>,
    key: Option<JoinKey>,
    residual: Option<RootOrdinal>,
}

fn values(
    builder: &mut FragmentBuilder,
    constants: &mut novarocks_physical_plan::ConstantPools,
    node: NodeId,
    rows: &[[i64; 2]],
    canonical: bool,
) -> [ValueId; 2] {
    let ty = if canonical {
        FunctionValueType::new(DataType::Binary, false)
    } else {
        int64()
    };
    let columns = [0u32, 1].map(|ordinal| {
        builder
            .add_value(
                ty.clone(),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: ordinal,
                },
            )
            .unwrap()
    });
    let cells = rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| {
                    builder
                        .fixture_definition(
                            node,
                            ty.clone(),
                            if canonical {
                                novarocks_local_compiler::testkit::constants::binary(
                                    constants,
                                    &ty,
                                    &cell.to_be_bytes(),
                                    novarocks_local_compiler::testkit::options().constants,
                                )
                            } else {
                                novarocks_local_compiler::testkit::constants::i64(
                                    constants,
                                    &ty,
                                    *cell,
                                    novarocks_local_compiler::testkit::options().constants,
                                )
                            },
                        )
                        .and_then(|definition| {
                            builder.fixture_occurrence(
                                node,
                                definition,
                                EvaluationDemand::Value,
                                RootScope::AllPorts,
                            )
                        })
                        .unwrap()
                })
                .collect::<Vec<_>>()
                .into_boxed_slice()
        })
        .collect::<Vec<_>>();
    builder
        .add_values(node, cells.into_boxed_slice(), Box::from(columns))
        .unwrap();
    columns
}

fn singleton() -> PhysicalProperties {
    PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn kind_of(family: Family) -> JoinKind {
    match family {
        Family::Hash { kind, .. } | Family::NestLoop { kind } => kind,
    }
}

fn fixture(case: Case) -> Fixture {
    try_fixture(case).unwrap()
}

fn try_fixture(case: Case) -> Result<Fixture, novarocks_physical_plan::ValidationErrors> {
    try_join_fixture(case, false, false)
}

fn try_join_fixture(
    case: Case,
    exists: bool,
    scoped: bool,
) -> Result<Fixture, novarocks_physical_plan::ValidationErrors> {
    let catalogue = functions();
    let fragment_id = FragmentId::new(41);
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(fragment_id);
    let kind = kind_of(case.family);
    let canonical = !scoped
        && matches!(
            case.family,
            Family::Hash {
                kind: JoinKind::LeftMark,
                ..
            }
        );
    let key_ty = if canonical {
        FunctionValueType::new(DataType::Binary, false)
    } else {
        int64()
    };
    let left = values(
        &mut builder,
        &mut constants,
        LEFT,
        &[[1, 10], [2, 20], [3, 30]],
        canonical,
    );
    let right = values(
        &mut builder,
        &mut constants,
        RIGHT,
        &[[1, 15], [2, 5], [4, 40]],
        canonical,
    );
    let mut key_left_definition = None;
    let membership = kind == JoinKind::NullAwareLeftAnti || (kind == JoinKind::LeftMark && !exists);
    let key = match case.family {
        Family::NestLoop { .. } if !membership => None,
        _ => {
            let null_safe = matches!(
                case.family,
                Family::Hash {
                    null_safe: true,
                    ..
                }
            );
            let left_definition = builder
                .fixture_definition(JOIN, key_ty.clone(), ExprKind::input(left[0]))
                .unwrap();
            key_left_definition = Some(left_definition);
            let right_definition = builder
                .fixture_definition(JOIN, key_ty.clone(), ExprKind::input(right[0]))
                .unwrap();
            Some(JoinKey {
                left: builder
                    .fixture_occurrence(
                        JOIN,
                        left_definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )
                    .unwrap(),
                right: builder
                    .fixture_occurrence(
                        JOIN,
                        right_definition,
                        EvaluationDemand::Value,
                        RootScope::Port(1),
                    )
                    .unwrap(),
                null_safe,
                match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
            })
        }
    };
    let scope_keys = if scoped {
        let mut root = |value, port| {
            let definition = builder
                .fixture_definition(JOIN, int64(), ExprKind::input(value))
                .unwrap();
            builder
                .fixture_occurrence(
                    JOIN,
                    definition,
                    EvaluationDemand::Value,
                    RootScope::Port(port),
                )
                .unwrap()
        };
        vec![JoinKey {
            left: root(left[1], 0),
            right: root(right[1], 1),
            null_safe: false,
            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
        }]
        .into_boxed_slice()
    } else {
        Box::default()
    };
    let residual = match case.residual {
        Residual::None => None,
        Residual::Separate | Residual::SharedKey => {
            let lhs = if case.residual == Residual::SharedKey {
                key_left_definition.expect("a shared key definition")
            } else {
                builder
                    .fixture_definition(JOIN, int64(), ExprKind::input(left[1]))
                    .unwrap()
            };
            let rhs = builder
                .fixture_definition(JOIN, int64(), ExprKind::input(right[1]))
                .unwrap();
            let definition = novarocks_expression::testkit::add_catalogue_predicate(
                &catalogue,
                builder.unit(JOIN).unwrap(),
                &mut constants,
                novarocks_scalar_types::OperatorFunction::LessThan,
                vec![lhs, rhs],
            )
            .unwrap();
            let demand = EvaluationDemand::TruthOnly;
            Some(
                builder
                    .fixture_occurrence(JOIN, definition, demand, RootScope::AllPorts)
                    .unwrap(),
            )
        }
    };
    let mut extend = |of: ValueId| {
        builder
            .add_value(
                int64_nullable(),
                ValueOrigin::NullExtended { node: JOIN, of },
            )
            .unwrap()
    };
    // Each kind publishes what its output law allows, in input order.
    let (left_out, right_out): (Vec<ValueId>, Vec<ValueId>) = match kind {
        JoinKind::Cross | JoinKind::Inner => (left.to_vec(), right.to_vec()),
        JoinKind::LeftOuter => (left.to_vec(), right.iter().map(|v| extend(*v)).collect()),
        JoinKind::RightOuter => (left.iter().map(|v| extend(*v)).collect(), right.to_vec()),
        JoinKind::FullOuter => (
            left.iter().map(|v| extend(*v)).collect(),
            right.iter().map(|v| extend(*v)).collect(),
        ),
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti => {
            (left.to_vec(), vec![])
        }
        JoinKind::RightSemi | JoinKind::RightAnti => (vec![], right.to_vec()),
        JoinKind::LeftMark => (
            left.to_vec(),
            vec![
                builder
                    .add_value(
                        FunctionValueType::new(DataType::Boolean, membership),
                        ValueOrigin::JoinMark { node: JOIN },
                    )
                    .unwrap(),
            ],
        ),
    };
    let output = match case.output {
        Output::Natural => left_out.iter().chain(&right_out).copied().collect(),
        Output::Permuted => vec![right_out[1], left_out[0]],
        Output::Empty => vec![],
        Output::Repeated => vec![left_out[1], right_out[0], left_out[1]],
    };
    let null_extended = output
        .iter()
        .copied()
        .filter(|value| {
            matches!(
                builder.value(*value).unwrap().origin,
                ValueOrigin::NullExtended { .. }
            )
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let node_kind = match case.family {
        Family::Hash { build_side, .. } => NodeKind::HashJoin {
            kind,
            build_side,
            distribution: JoinDistribution::Singleton,
            null_extended,
            condition: if membership {
                novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                    member_relation: novarocks_scalar_types::KeyRelation::Equal,
                    value_equal_keys: Box::from([key.clone().unwrap()]),
                    scope_keys,
                    eligibility: residual,
                }
            } else {
                novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([key.clone().unwrap()]),
                    residual,
                }
            },
        },
        Family::NestLoop { .. } => NodeKind::NestLoopJoin {
            member: key
                .as_ref()
                .map(|key| novarocks_physical_plan::NestLoopMember {
                    probe: key.left,
                    build: key.right,
                    member_relation: novarocks_scalar_types::KeyRelation::Identical,
                }),
            kind,
            distribution: NestLoopJoinDistribution::Singleton,
            predicate: residual,
            null_extended,
        },
    };
    builder
        .add_join(
            JOIN,
            [LEFT, RIGHT],
            Box::from([singleton(), singleton()]),
            output.clone().into_boxed_slice(),
            Distribution::Singleton,
            node_kind,
        )
        .unwrap();
    for node in [LEFT, RIGHT, JOIN] {
        if builder.construction_unit(node).is_some() {
            novarocks_local_compiler::testkit::scan::seal_fixture_node(
                &catalogue,
                &mut builder,
                node,
                &constants,
                &Control,
            );
        }
    }
    let fragment = builder.finish_definition(
        JOIN,
        FragmentSink::Result,
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        },
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )?;
    Ok(Fixture {
        package: publish(fragment, constants),
        left,
        right,
        output,
        key,
        residual,
    })
}

fn publish(
    fragment: Fragment,
    constants: novarocks_physical_plan::ConstantPools,
) -> Arc<FragmentPackage> {
    let root = &fragment.nodes()[&fragment.root()];
    let result = ResultPort {
        fragment: fragment.id(),
        output: root.output.clone(),
        fields: root
            .output
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("join_{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty: fragment.values()[value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                constants,
                version: PlanVersionId::try_new([41; 16]).unwrap(),
                fragment,

                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters: SemanticParameters::try_new([]).unwrap(),
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                layouts: Default::default(),
            },
            novarocks_local_compiler::testkit::ADMISSION,
            &Control,
        )
        .unwrap(),
    )
}

fn compile_with(
    package: &Arc<FragmentPackage>,
    control: &dyn PureCompileControl,
) -> Result<LocalProgram, FragmentCompileError> {
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated = validate_fragment_connectors(package.clone(), &connectors, &Control).unwrap();
    compile_fragment(
        validated,
        &functions(),
        novarocks_local_compiler::testkit::options(),
        control,
    )
}

fn compile(package: &Arc<FragmentPackage>) -> LocalProgram {
    compile_with(package, &Control).unwrap_or_else(|error| panic!("join compiles: {error}"))
}

fn local_of(program: &LocalProgram, physical: NodeId) -> ProgramNodeId {
    program
        .graph()
        .nodes()
        .iter()
        .find(|node| {
            node.physical_sources()
                .iter()
                .any(|source| source.get() == physical.get())
                && !matches!(
                    node.kind(),
                    ProgramNodeKind::Project {
                        is_subordinate: true,
                        ..
                    }
                )
        })
        .unwrap()
        .local_id()
}

fn join_node(program: &LocalProgram) -> (ProgramNodeId, &ProgramNodeKind) {
    let node = program
        .graph()
        .nodes()
        .iter()
        .find(|node| {
            matches!(
                node.kind(),
                ProgramNodeKind::Join { .. } | ProgramNodeKind::NestedLoopJoin { .. }
            )
        })
        .unwrap();
    (node.local_id(), node.kind())
}

// Select an actual node field for an oracle; this is not an expression binding table.
#[derive(Clone, Copy)]
enum JoinField {
    Probe { key: u32 },
    Build { key: u32 },
    Residual,
    Predicate,
    Project { expression: u32 },
}
fn site(node: ProgramNodeId, field: JoinField) -> (ProgramNodeId, JoinField) {
    (node, field)
}
fn reference(program: &LocalProgram, (node, field): (ProgramNodeId, JoinField)) -> ProgramRootRef {
    match (program.graph().nodes()[node.index()].kind(), field) {
        (ProgramNodeKind::Join { condition, .. }, JoinField::Probe { key }) => {
            condition.keys()[key as usize].probe
        }
        (ProgramNodeKind::Join { condition, .. }, JoinField::Build { key }) => {
            condition.keys()[key as usize].build
        }
        (ProgramNodeKind::Join { condition, .. }, JoinField::Residual) => {
            condition.residual_predicate().unwrap()
        }
        (ProgramNodeKind::NestedLoopJoin { join_conjunct, .. }, JoinField::Predicate) => {
            join_conjunct.unwrap()
        }
        (ProgramNodeKind::Project { exprs, .. }, JoinField::Project { expression }) => {
            exprs[expression as usize]
        }
        _ => panic!("the selected join field exists"),
    }
}

/// Read actual per-use ordinals against the exact local input layout selected by the node field.
fn slot_sources(
    program: &LocalProgram,
    selector: (ProgramNodeId, JoinField),
) -> Vec<(novarocks_local_program::SlotId, ProgramChannelSite)> {
    let (node, field) = selector;
    let root_ref = reference(program, selector);
    let unit = program.unit(root_ref.unit).unwrap();
    let root = unit.root(root_ref.root).unwrap();
    let role = match field {
        JoinField::Probe { .. } => ProgramChannelLayoutRole::JoinLeft,
        JoinField::Build { .. } => ProgramChannelLayoutRole::JoinRight,
        JoinField::Residual | JoinField::Predicate => ProgramChannelLayoutRole::JoinScope,
        JoinField::Project { .. } => ProgramChannelLayoutRole::NodeOutput,
    };
    let owner = if let JoinField::Project { .. } = field {
        let ProgramNodeKind::Project { input, .. } = program.graph().nodes()[node.index()].kind()
        else {
            unreachable!()
        };
        *input
    } else {
        node
    };
    let input_layout = program
        .channels()
        .channel_layout(program.graph(), owner, role)
        .unwrap();
    let flow = unit.control_flow();
    let mut stack = vec![root.use_id];
    let mut out = Vec::new();
    while let Some(use_id) = stack.pop() {
        let invocation = &flow.uses()[&use_id];
        if matches!(
            unit.definitions()
                .node(invocation.definition)
                .unwrap()
                .kind(),
            StaticExprKind::Input
        ) {
            let ordinal = unit.input(use_id).unwrap().ordinal;
            out.push((
                input_layout.slots()[ordinal as usize],
                layout(owner, role, ordinal),
            ));
        }
        stack.extend(invocation.arguments.iter().rev().copied());
    }
    out
}

fn layout(node: ProgramNodeId, role: ProgramChannelLayoutRole, ordinal: u32) -> ProgramChannelSite {
    ProgramChannelSite::Layout {
        node,
        role,
        ordinal,
    }
}

fn hash(kind: JoinKind, build_side: JoinSide) -> Family {
    Family::Hash {
        kind,
        build_side,
        null_safe: false,
    }
}

#[test]
fn inner_join_with_right_build_keeps_orientation_and_binds_fresh_result_slots() {
    let source = fixture(Case {
        family: hash(JoinKind::Inner, JoinSide::Right),
        residual: Residual::Separate,
        output: Output::Natural,
    });
    let program = compile(&source.package);
    let (join, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        left,
        right,
        join_type,
        left_layout,
        right_layout,
        join_scope_layout,
        output_sources,
        condition,
        runtime_filters,
        ..
    } = kind
    else {
        unreachable!()
    };
    assert_eq!(*join_type, JoinType::Inner);
    assert_eq!(*left, local_of(&program, LEFT));
    assert_eq!(*right, local_of(&program, RIGHT));
    assert_eq!(condition.keys().len(), 1);
    assert!(!condition.keys()[0].null_safe);
    assert!(condition.residual_predicate().is_some() && runtime_filters.is_empty());
    // The scope is the probe slots followed by the build slots, unchanged.
    let scope = [left_layout.slots(), right_layout.slots()].concat();
    assert_eq!(join_scope_layout.slots(), scope.as_slice());
    assert_eq!(
        output_sources.as_ref(),
        [Probe(0), Probe(1), Build(0), Build(1)]
    );
    assert_eq!(program.graph().root(), join);
    let output = program.graph().nodes()[join.index()].output_layout();
    assert_eq!(output.slots().len(), 4);
    assert!(output.slots().iter().all(|slot| !scope.contains(slot)));
    let names = output
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(names, ["join_0", "join_1", "join_2", "join_3"]);
    assert_eq!(
        program
            .provenance()
            .operators()
            .values()
            .filter(|operator| operator.sources.iter().any(|s| s.get() == JOIN.get()))
            .map(|operator| operator.origin)
            .collect::<Vec<_>>(),
        vec![LocalOperatorOrigin::Direct]
    );
    // Each key root reads its own side; the residual reads the scope.
    use ProgramChannelLayoutRole as Role;
    assert_eq!(
        slot_sources(&program, site(join, JoinField::Probe { key: 0 })),
        vec![(left_layout.slots()[0], layout(join, Role::JoinLeft, 0))]
    );
    assert_eq!(
        slot_sources(&program, site(join, JoinField::Build { key: 0 })),
        vec![(right_layout.slots()[0], layout(join, Role::JoinRight, 0))]
    );
    assert_eq!(
        slot_sources(&program, site(join, JoinField::Residual)),
        vec![
            (left_layout.slots()[1], layout(join, Role::JoinScope, 1)),
            (right_layout.slots()[1], layout(join, Role::JoinScope, 3)),
        ]
    );
    // Every join layout role is typed; the residual root is TruthOnly.
    let channels = program.channels();
    for role in [
        Role::JoinLeft,
        Role::JoinRight,
        Role::JoinScope,
        Role::NodeOutput,
    ] {
        let width = channels
            .channel_layout(program.graph(), join, role)
            .unwrap()
            .slots()
            .len();
        for ordinal in 0..width {
            assert!(
                channels
                    .channel_type(layout(join, role, ordinal as u32))
                    .is_some()
            );
        }
    }
    let residual_ref = reference(&program, site(join, JoinField::Residual));
    let unit = program.unit(residual_ref.unit).unwrap();
    let residual_use = unit.root(residual_ref.root).unwrap().use_id;
    assert_eq!(
        unit.control_flow().uses()[&residual_use].context.demand,
        EvaluationDemand::TruthOnly
    );
    assert!(source.residual.is_some() && source.key.is_some());
}

#[test]
fn left_build_right_semi_and_anti_mirror_to_probe_preserving_left_kinds() {
    for (physical, local) in [
        (JoinKind::RightSemi, JoinType::LeftSemi),
        (JoinKind::RightAnti, JoinType::LeftAnti),
        (JoinKind::RightOuter, JoinType::LeftOuter),
        (JoinKind::Inner, JoinType::Inner),
    ] {
        let source = fixture(Case {
            family: hash(physical, JoinSide::Left),
            residual: Residual::Separate,
            output: Output::Natural,
        });
        let program = compile(&source.package);
        let (join, kind) = join_node(&program);
        let ProgramNodeKind::Join {
            left,
            right,
            join_type,
            left_layout,
            right_layout,
            output_sources,
            ..
        } = kind
        else {
            unreachable!()
        };
        assert_eq!(*join_type, local, "{physical:?}");
        // The physical right child is the local probe.
        assert_eq!(*left, local_of(&program, RIGHT));
        assert_eq!(*right, local_of(&program, LEFT));
        use ProgramChannelLayoutRole as Role;
        // The physical right key is the probe key, the left key the build key.
        assert_eq!(
            slot_sources(&program, site(join, JoinField::Probe { key: 0 })),
            vec![(left_layout.slots()[0], layout(join, Role::JoinLeft, 0))]
        );
        assert_eq!(
            slot_sources(&program, site(join, JoinField::Build { key: 0 })),
            vec![(right_layout.slots()[0], layout(join, Role::JoinRight, 0))]
        );
        // `left.v < right.w` reads the build side (physical left) after the
        // probe side (physical right) in the scope.
        assert_eq!(
            slot_sources(&program, site(join, JoinField::Residual)),
            vec![
                (right_layout.slots()[1], layout(join, Role::JoinScope, 3)),
                (left_layout.slots()[1], layout(join, Role::JoinScope, 1)),
            ]
        );
        assert_eq!(program.graph().root(), join);
        let expected = if matches!(physical, JoinKind::RightSemi | JoinKind::RightAnti) {
            vec![Probe(0), Probe(1)]
        } else {
            vec![Build(0), Build(1), Probe(0), Probe(1)]
        };
        assert_eq!(output_sources.as_ref(), expected);
        let _ = &source.right;
    }
}

#[test]
fn mirrored_right_outer_permutation_keeps_source_and_nullable_target_ordinals() {
    let source = fixture(Case {
        family: hash(JoinKind::RightOuter, JoinSide::Left),
        residual: Residual::Separate,
        output: Output::Permuted,
    });
    let program = compile(&source.package);
    let (join, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        left,
        right,
        join_type,
        output_sources,
        runtime_filters,
        ..
    } = kind
    else {
        unreachable!()
    };
    assert_eq!(*join_type, JoinType::LeftOuter);
    assert_eq!(*left, local_of(&program, RIGHT));
    assert_eq!(*right, local_of(&program, LEFT));
    assert!(runtime_filters.is_empty());
    assert_eq!(program.graph().root(), join);
    assert_eq!(output_sources.as_ref(), [Probe(1), Build(0)]);
    let output = program.graph().nodes()[join.index()].output_layout();
    assert_eq!(output.slots().len(), 2);
    assert!(!output.schema().field(0).is_nullable());
    assert!(output.schema().field(1).is_nullable());
}

#[test]
fn one_definition_shared_by_key_and_residual_keeps_a_source_per_use() {
    let source = fixture(Case {
        family: hash(JoinKind::Inner, JoinSide::Right),
        residual: Residual::SharedKey,
        output: Output::Natural,
    });
    let program = compile(&source.package);
    let (join, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        condition,
        left_layout,
        right_layout,
        ..
    } = kind
    else {
        unreachable!()
    };
    let residual = condition.residual_predicate().unwrap();
    let unit = program.unit(residual.unit).unwrap();
    let root = unit.root(residual.root).unwrap();
    let StaticExprKind::BoundCall { args } =
        unit.definitions().node(root.definition).unwrap().kind()
    else {
        panic!("the residual is the selected ordered comparison")
    };
    let [shared, _] = args[..] else {
        panic!("two comparison operands")
    };
    // One definition, two occurrences with different scopes.
    let probe = condition.keys()[0].probe;
    assert_eq!(probe.unit, residual.unit);
    assert_eq!(shared, unit.root(probe.root).unwrap().definition);
    use ProgramChannelLayoutRole as Role;
    let key = left_layout.slots()[0];
    assert_eq!(
        slot_sources(&program, site(join, JoinField::Probe { key: 0 })),
        vec![(key, layout(join, Role::JoinLeft, 0))]
    );
    assert_eq!(
        slot_sources(&program, site(join, JoinField::Residual)),
        vec![
            (key, layout(join, Role::JoinScope, 0)),
            (right_layout.slots()[1], layout(join, Role::JoinScope, 3)),
        ]
    );
}

#[test]
fn permuted_outer_output_binds_nullable_build_and_probe_directly() {
    let source = fixture(Case {
        family: hash(JoinKind::LeftOuter, JoinSide::Right),
        residual: Residual::None,
        output: Output::Permuted,
    });
    let program = compile(&source.package);
    let (join, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        join_type,
        output_sources,
        ..
    } = kind
    else {
        unreachable!()
    };
    assert_eq!(*join_type, JoinType::LeftOuter);
    assert_eq!(output_sources.as_ref(), [Build(1), Probe(0)]);
    assert_eq!(program.graph().root(), join);
    let output = program.graph().nodes()[join.index()].output_layout();
    assert_eq!(output.slots().len(), 2);
    assert_eq!(output.schema().field(0).name(), "join_0");
    assert!(output.schema().field(0).is_nullable());
    assert!(!output.schema().field(1).is_nullable());
}

#[test]
fn output_occurrences_are_independent_of_the_hash_condition_scope() {
    for (output, expected) in [
        (Output::Repeated, vec![Probe(1), Build(0), Probe(1)]),
        (Output::Empty, vec![]),
    ] {
        let source = fixture(Case {
            family: hash(JoinKind::Inner, JoinSide::Right),
            residual: Residual::Separate,
            output,
        });
        let program = compile(&source.package);
        let (join, kind) = join_node(&program);
        let ProgramNodeKind::Join {
            output_sources,
            join_scope_layout,
            ..
        } = kind
        else {
            unreachable!()
        };
        assert_eq!(program.graph().root(), join);
        assert_eq!(output_sources.as_ref(), expected);
        assert_eq!(join_scope_layout.slots().len(), 4);
        assert_eq!(
            slot_sources(&program, site(join, JoinField::Residual)).len(),
            2
        );
        let slots = program.graph().nodes()[join.index()]
            .output_layout()
            .slots();
        assert_eq!(slots.len(), expected.len());
        if output == Output::Repeated {
            assert_ne!(slots[0], slots[2]);
        }
    }
}

#[test]
fn nested_loop_permutation_selects_canonical_ordinals_and_null_extensions() {
    let source = fixture(Case {
        family: Family::NestLoop {
            kind: JoinKind::LeftOuter,
        },
        residual: Residual::Separate,
        output: Output::Permuted,
    });
    let program = compile(&source.package);
    let (join, _) = join_node(&program);
    let canonical = program.graph().nodes()[join.index()].output_layout();
    // Probe fields keep their types; build fields are NULL-extended.
    let nullable = canonical
        .schema()
        .fields()
        .iter()
        .map(|field| field.is_nullable())
        .collect::<Vec<_>>();
    assert_eq!(nullable, [false, false, true, true]);
    let root = program.graph().root();
    assert_eq!(root.index(), join.index() + 1);
    let selection = &program.graph().nodes()[root.index()];
    let ProgramNodeKind::Project {
        input,
        exprs,
        is_subordinate,
        ..
    } = selection.kind()
    else {
        panic!("a selection Project publishes the physical output")
    };
    assert_eq!((*input, *is_subordinate), (join, true));
    assert_eq!(exprs.len(), 2);
    // `[NULL-extended right.w, left.k]` reads canonical `[3, 0]`.
    for (expression, canonical_ordinal) in [(0u32, 3u32), (1, 0)] {
        assert_eq!(
            slot_sources(&program, site(root, JoinField::Project { expression })),
            vec![(
                canonical.slots()[canonical_ordinal as usize],
                layout(
                    join,
                    ProgramChannelLayoutRole::NodeOutput,
                    canonical_ordinal
                )
            )]
        );
    }
    let fields = selection.output_layout().schema();
    assert_eq!(fields.field(0).name(), "join_0");
    assert!(fields.field(0).is_nullable() && !fields.field(1).is_nullable());
    // Two split pieces under one cost owner.
    let pieces = program
        .provenance()
        .operators()
        .values()
        .filter(|operator| operator.sources.iter().any(|s| s.get() == JOIN.get()))
        .map(|operator| (operator.origin, operator.cost_owner))
        .collect::<Vec<_>>();
    assert_eq!(pieces.len(), 2);
    assert!(
        pieces
            .iter()
            .all(|(_, owner)| owner.get() as usize == join.index())
    );
    assert_eq!(source.output.len(), 2);
}

#[test]
fn nested_loop_kinds_lower_with_scope_predicates_and_singleton_mirroring() {
    for (physical, local, probe) in [
        (JoinKind::Cross, NestedLoopJoinType::Cross, LEFT),
        (JoinKind::Inner, NestedLoopJoinType::Inner, LEFT),
        (JoinKind::LeftOuter, NestedLoopJoinType::LeftOuter, LEFT),
        (JoinKind::LeftSemi, NestedLoopJoinType::LeftSemi, LEFT),
        (JoinKind::LeftAnti, NestedLoopJoinType::LeftAnti, LEFT),
        (JoinKind::LeftMark, NestedLoopJoinType::LeftMark, LEFT),
        (JoinKind::RightSemi, NestedLoopJoinType::LeftSemi, RIGHT),
        (JoinKind::RightAnti, NestedLoopJoinType::LeftAnti, RIGHT),
        (JoinKind::RightOuter, NestedLoopJoinType::RightOuter, LEFT),
        (JoinKind::FullOuter, NestedLoopJoinType::FullOuter, LEFT),
        (
            JoinKind::NullAwareLeftAnti,
            NestedLoopJoinType::NullAwareLeftAnti,
            LEFT,
        ),
    ] {
        let source = fixture(Case {
            family: Family::NestLoop { kind: physical },
            residual: if physical == JoinKind::Cross {
                Residual::None
            } else {
                Residual::Separate
            },
            output: Output::Natural,
        });
        let program = compile(&source.package);
        let (join, kind) = join_node(&program);
        let ProgramNodeKind::NestedLoopJoin {
            left,
            join_type,
            member,
            join_conjunct,
            join_scope_layout,
            ..
        } = kind
        else {
            panic!("{physical:?} lowers to a nested-loop join")
        };
        assert_eq!(*join_type, local);
        assert_eq!(*left, local_of(&program, probe));
        assert_eq!(join_conjunct.is_some(), physical != JoinKind::Cross);
        assert_eq!(
            member.is_some(),
            matches!(physical, JoinKind::NullAwareLeftAnti | JoinKind::LeftMark)
        );
        if let Some(member) = member {
            assert_eq!(
                member.member_relation,
                novarocks_scalar_types::KeyRelation::Identical
            );
            for reference in [member.probe, member.build] {
                assert_eq!(
                    program
                        .unit(reference.unit)
                        .unwrap()
                        .root(reference.root)
                        .unwrap()
                        .demand,
                    EvaluationDemand::Value
                );
            }
        }
        if physical != JoinKind::Cross {
            let root_ref = reference(&program, site(join, JoinField::Predicate));
            let root = program
                .unit(root_ref.unit)
                .unwrap()
                .root(root_ref.root)
                .unwrap();
            assert_eq!(root.demand, EvaluationDemand::TruthOnly);
            let reads = slot_sources(&program, site(join, JoinField::Predicate));
            assert_eq!(reads.len(), 2);
            for (slot, source) in reads {
                let ProgramChannelSite::Layout { role, ordinal, .. } = source else {
                    unreachable!()
                };
                assert_eq!(role, ProgramChannelLayoutRole::JoinScope);
                assert_eq!(join_scope_layout.slots()[ordinal as usize], slot);
            }
        }
        let _ = &source.left;
    }
}

#[test]
fn unsupported_kinds_and_orientations_are_explicit_refusals() {
    let refused = [
        // NAA still has no build-left mirror; no role is reconstructed.
        Case {
            family: hash(JoinKind::NullAwareLeftAnti, JoinSide::Left),
            residual: Residual::None,
            output: Output::Natural,
        },
    ];
    for case in refused {
        let source = fixture(case);
        assert!(
            matches!(
                compile_with(&source.package, &Control),
                Err(FragmentCompileError::Unsupported {
                    node: Some(JOIN),
                    ..
                })
            ),
            "{case:?}"
        );
    }
}

#[test]
fn unconditional_nested_membership_retains_operands_without_eligibility() {
    let source = fixture(Case {
        family: Family::NestLoop {
            kind: JoinKind::NullAwareLeftAnti,
        },
        residual: Residual::None,
        output: Output::Natural,
    });
    let program = compile(&source.package);
    assert!(matches!(
        join_node(&program).1,
        ProgramNodeKind::NestedLoopJoin {
            member: Some(_),
            join_conjunct: None,
            ..
        }
    ));
}

#[test]
fn existence_marks_are_not_nullable_and_have_no_member_roots() {
    for family in [
        Family::NestLoop {
            kind: JoinKind::LeftMark,
        },
        hash(JoinKind::LeftMark, JoinSide::Right),
    ] {
        let source = try_join_fixture(
            Case {
                family,
                residual: Residual::None,
                output: Output::Natural,
            },
            true,
            false,
        )
        .unwrap();
        let program = compile(&source.package);
        let (join, kind) = join_node(&program);
        match kind {
            ProgramNodeKind::Join { condition, .. } => {
                assert!(!condition.is_null_aware());
                assert_eq!(condition.keys().len(), 1);
            }
            ProgramNodeKind::NestedLoopJoin {
                member,
                join_conjunct,
                ..
            } => {
                assert!(member.is_none() && join_conjunct.is_none());
            }
            _ => unreachable!(),
        }
        let output = program.graph().nodes()[join.index()].output_layout();
        assert!(!output.schema().fields().last().unwrap().is_nullable());
    }
}

#[test]
fn hash_marks_compile_scope_keys_and_truth_only_eligibility_separately() {
    let source = try_join_fixture(
        Case {
            family: hash(JoinKind::LeftMark, JoinSide::Right),
            residual: Residual::Separate,
            output: Output::Natural,
        },
        false,
        true,
    )
    .unwrap();
    let program = compile(&source.package);
    let (_, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        condition:
            novarocks_local_program::ProgramJoinCondition::NullAwareEqual {
                value_equal_keys,
                scope_keys,
                member_relation,
                eligibility: Some(eligibility),
            },
        ..
    } = kind
    else {
        panic!("expected membership with eligibility")
    };
    assert_eq!(*member_relation, novarocks_scalar_types::KeyRelation::Equal);
    assert_eq!(value_equal_keys.len(), 1);
    assert_eq!(scope_keys.len(), 1);
    assert_ne!(value_equal_keys[0].probe, scope_keys[0].probe);
    assert_eq!(
        program
            .unit(eligibility.unit)
            .unwrap()
            .root(eligibility.root)
            .unwrap()
            .demand,
        EvaluationDemand::TruthOnly
    );
}

struct Trace {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    at: Option<usize>,
    cause: CompileControlError,
    refused: AtomicBool,
}
impl PureCompileControl for Trace {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(
            !self.refused.load(Ordering::SeqCst),
            "callback after original refusal"
        );
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        events.push((phase, units));
        if self.at == Some(at) {
            self.refused.store(true, Ordering::SeqCst);
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn every_join_compiler_control_prefix_refuses_with_its_own_cause() {
    let source = fixture(Case {
        family: hash(JoinKind::LeftOuter, JoinSide::Right),
        residual: Residual::SharedKey,
        output: Output::Permuted,
    });
    let baseline = Trace {
        events: Mutex::new(vec![]),
        at: None,
        cause: CompileControlError::Cancelled,
        refused: AtomicBool::new(false),
    };
    compile_with(&source.package, &baseline).unwrap();
    let expected = baseline.events.into_inner().unwrap();
    assert!(!expected.is_empty());
    // Every phase boundary, the last checkpoint and a fixed stride cover the
    // join owners' checkpoints without replaying every one of them.
    let stride = (expected.len() / 48).max(1);
    let positions = (0..expected.len())
        .filter(|&at| {
            at % stride == 0
                || at + 1 == expected.len()
                || expected[at.saturating_sub(1)].0 != expected[at].0
        })
        .collect::<Vec<_>>();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for &at in &positions {
            let control = Trace {
                events: Mutex::new(vec![]),
                at: Some(at),
                cause: cause.clone(),
                refused: AtomicBool::new(false),
            };
            assert!(matches!(
                compile_with(&source.package, &control),
                Err(FragmentCompileError::Control(actual)) if actual == cause
            ));
            assert_eq!(*control.events.lock().unwrap(), expected[..=at]);
        }
    }
}

#[test]
fn build_preserving_hash_kinds_keep_frozen_output_types_in_both_orientations() {
    for (physical, side, expected) in [
        (JoinKind::RightOuter, JoinSide::Right, JoinType::RightOuter),
        (JoinKind::FullOuter, JoinSide::Right, JoinType::FullOuter),
        (JoinKind::RightSemi, JoinSide::Right, JoinType::RightSemi),
        (JoinKind::RightAnti, JoinSide::Right, JoinType::RightAnti),
        (JoinKind::LeftOuter, JoinSide::Left, JoinType::RightOuter),
        (JoinKind::FullOuter, JoinSide::Left, JoinType::FullOuter),
        (JoinKind::LeftSemi, JoinSide::Left, JoinType::RightSemi),
        (JoinKind::LeftAnti, JoinSide::Left, JoinType::RightAnti),
    ] {
        for residual in [Residual::None, Residual::Separate] {
            let source = fixture(Case {
                family: hash(physical, side),
                residual,
                output: Output::Natural,
            });
            let program = compile(&source.package);
            let (_, kind) = join_node(&program);
            let ProgramNodeKind::Join {
                join_type,
                left_layout,
                right_layout,
                output_sources,
                ..
            } = kind
            else {
                unreachable!()
            };
            assert_eq!(*join_type, expected);
            if matches!(expected, JoinType::RightSemi | JoinType::RightAnti) {
                assert_eq!(output_sources.as_ref(), [Build(0), Build(1)]);
            }
            let root = &program.graph().nodes()[program.graph().root().index()];
            let actual = root.output_layout().schema();
            assert_eq!(actual.fields().len(), source.output.len());
            for (field, value) in actual.fields().iter().zip(&source.output) {
                let expected = &source.package.fragment().values()[value].ty;
                assert_eq!(field.data_type(), expected.data_type());
                assert_eq!(field.is_nullable(), expected.nullable());
            }
            assert_eq!(left_layout.slots().len(), 2);
            assert_eq!(right_layout.slots().len(), 2);
        }
    }
}

#[test]
fn hash_left_mark_lowers_canonical_keys_and_nullable_mark_without_build_output() {
    let source = fixture(Case {
        family: hash(JoinKind::LeftMark, JoinSide::Right),
        residual: Residual::None,
        output: Output::Natural,
    });
    let program = compile(&source.package);
    let (join, kind) = join_node(&program);
    let ProgramNodeKind::Join {
        join_type,
        condition,
        left_layout,
        output_sources,
        ..
    } = kind
    else {
        panic!("mark remains a hash join")
    };
    assert_eq!(*join_type, JoinType::LeftMark);
    assert_eq!(output_sources.as_ref(), [Probe(0), Probe(1), Mark]);
    assert!(condition.is_null_aware());
    assert_eq!(condition.keys().len(), 1);
    assert!(condition.scope_keys().is_empty());
    assert!(condition.residual_predicate().is_none());
    let output = program.graph().nodes()[join.index()].output_layout();
    assert_eq!(
        output.schema().fields().len(),
        left_layout.slots().len() + 1
    );
    assert_eq!(
        output.schema().fields().last().unwrap().data_type(),
        &DataType::Boolean
    );
    assert!(output.schema().fields().last().unwrap().is_nullable());
    for role in [JoinField::Probe { key: 0 }, JoinField::Build { key: 0 }] {
        assert_eq!(
            {
                let root_ref = reference(&program, site(join, role));
                program
                    .unit(root_ref.unit)
                    .unwrap()
                    .root(root_ref.root)
                    .unwrap()
                    .demand
            },
            novarocks_scalar_types::EvaluationDemand::Value
        );
    }
}
