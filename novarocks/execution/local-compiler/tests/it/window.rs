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

use crate::catalogue::FUNCTIONS;
/// The one Analytic node of a compiled window fragment.
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_functions::PreparedPureKernel;
use novarocks_local_compiler::testkit::window::*;
use novarocks_local_compiler::{FragmentCompileError, validate_fragment_connectors};
use novarocks_local_program::{
    AnalyticOutputColumn, LocalProgram, ProgramCallSite, ProgramNodeId, ProgramNodeKind,
    ProgramStateTemplate, WindowBoundary, WindowFrame as ProgramFrame, WindowFunctionKind,
    WindowType,
};
use novarocks_physical_plan::{NodeKind, PhysicalCallSite};
use novarocks_scalar_types::{EvaluationDemand, WindowBound, WindowFrameUnits};
use std::sync::Arc;

fn analytic(program: &LocalProgram) -> (ProgramNodeId, &ProgramNodeKind) {
    let root = program.graph().root();
    (root, program.graph().nodes()[root.index()].kind())
}

fn frame(
    window_type: WindowType,
    start: Option<WindowBoundary>,
    end: Option<WindowBoundary>,
) -> Option<ProgramFrame> {
    Some(ProgramFrame {
        start,
        end,
        window_type,
        exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
    })
}

fn count_after(
    root: novarocks_local_program::ProgramRootRef,
    n: u32,
) -> novarocks_local_program::WindowOffset {
    novarocks_local_program::WindowOffset::Count(novarocks_local_program::ProgramRootRef::new(
        root.unit,
        novarocks_expression_types::RootOrdinal::new(root.root.get() + n),
    ))
}
fn mixed() -> Shape {
    use WindowBound::{CurrentRow, Following, Preceding, UnboundedFollowing};
    let x = Arg::Column(X);
    let mut first = Call::window("first_value", &[x]).framed(
        WindowFrameUnits::Rows,
        Preceding(1),
        Following(2),
    );
    first.ignore_nulls = true;
    Shape {
        partitioned: true,
        ordered: true,
        calls: vec![
            Call::window("row_number", &[]),
            first,
            Call::window("last_value", &[x]).framed(
                WindowFrameUnits::Range,
                CurrentRow,
                UnboundedFollowing,
            ),
            Call::aggregate("count", &[x]),
            Call::window("lead", &[x, Arg::Constant(2), Arg::Constant(0)]),
        ],
    }
}

#[test]
fn every_window_call_lowers_to_a_prepared_call_with_its_own_explicit_frame() {
    use WindowBoundary::{CurrentRow, Following, Preceding};
    let program = try_compile(FUNCTIONS.relational_metadata(), &mixed()).unwrap();
    let (node, kind) = analytic(&program);
    let ProgramNodeKind::Analytic {
        input,
        partition_exprs,
        order_by_exprs,
        functions,
        output_columns,
    } = kind
    else {
        panic!("the window lowers to the local Analytic owner");
    };
    assert_eq!((partition_exprs.len(), order_by_exprs.len()), (1, 1));
    // The analytic Sort below leads with its partition key.
    let ProgramNodeKind::Sort {
        mode:
            novarocks_local_program::LocalSortMode::Partitioned {
                known_prefix: 0,
                partition_by: sort_partition,
            },
        order_by: sort_order,
        ..
    } = program.graph().nodes()[input.index()].kind()
    else {
        panic!("an analytic Sort feeds the window");
    };
    assert_eq!((sort_partition.len(), sort_order.len()), (1, 1));
    for (window, sort) in [
        (partition_exprs[0], sort_partition[0]),
        (order_by_exprs[0], sort_order[0]),
    ] {
        assert_eq!(
            (window.asc, window.nulls_first),
            (sort.asc, sort.nulls_first)
        );
    }
    assert!(sort_partition[0].asc && sort_partition[0].nulls_first);
    // Mixed frames in one node; a frameless call gets the derived default.
    let default = frame(WindowType::Range, None, Some(CurrentRow));
    let frames = functions.iter().map(|call| call.frame).collect::<Vec<_>>();
    assert_eq!(
        frames,
        vec![
            default,
            frame(
                WindowType::Rows,
                Some(Preceding(count_after(functions[1].args[0], 1))),
                Some(Following(count_after(functions[1].args[0], 2)))
            ),
            frame(WindowType::Range, Some(CurrentRow), None),
            default,
            default,
        ]
    );
    assert!(
        functions
            .iter()
            .all(|call| matches!(call.kind, WindowFunctionKind::Prepared { .. }))
    );
    assert_eq!(
        functions
            .iter()
            .map(|call| (
                call.ignore_nulls,
                call.args.len(),
                call.aggregate_binding.is_some()
            ))
            .collect::<Vec<_>>(),
        vec![
            (false, 0, false),
            (true, 1, false),
            (false, 1, false),
            (false, 1, true),
            (false, 3, false)
        ]
    );
    // The output is the whole input on its own channels, then the calls.
    let input_slots = program.graph().nodes()[input.index()]
        .output_layout()
        .slots();
    let expected = input_slots
        .iter()
        .map(|slot| AnalyticOutputColumn::InputSlotId(*slot))
        .chain((0..5).map(AnalyticOutputColumn::Window))
        .collect::<Vec<_>>();
    assert_eq!(output_columns, &expected);
    let output_slots = program.graph().nodes()[node.index()]
        .output_layout()
        .slots();
    assert_eq!(&output_slots[..3], input_slots);
}

#[test]
fn window_call_occurrences_retire_and_their_arguments_become_window_input_roots() {
    let shape = mixed();
    let catalog = catalog(FUNCTIONS.relational_metadata());
    let source = package(FUNCTIONS.relational_metadata(), &shape, &catalog);
    let program = try_compile(FUNCTIONS.relational_metadata(), &shape).unwrap();
    let (node, _) = analytic(&program);
    let ProgramNodeKind::Analytic {
        functions,
        partition_exprs,
        order_by_exprs,
        ..
    } = analytic(&program).1
    else {
        panic!("compiled Window");
    };
    let source_unit = source.fragment().nodes()[&WINDOW]
        .expressions
        .as_ref()
        .unwrap();
    let mut calls = 0;
    for (call, function) in functions.iter().enumerate() {
        calls += 1;
        let site = PhysicalCallSite::Window {
            node: WINDOW,
            call: call as u32,
        };
        let frozen = source.calls().entries()[&site].context;
        let resolved = &program.resolved_calls().calls()[&ProgramCallSite::Window {
            node,
            call: call as u32,
        }];
        assert_eq!(resolved.call_contract().context(), frozen.into());
        for (argument, reference) in function.args.iter().enumerate() {
            let unit = program.unit(reference.unit).unwrap();
            let compiled_root = unit.root(reference.root).unwrap();
            let source_call = match &source.fragment().nodes()[&WINDOW].kind {
                NodeKind::Window(spec) => &spec.calls[call],
                _ => unreachable!(),
            };
            let original = source_call.arguments[argument];
            assert_eq!(
                compiled_root.use_id,
                source_unit.root_use(original).unwrap()
            );
            assert_eq!(compiled_root.demand, EvaluationDemand::Value);
            assert!(
                unit.control_flow()
                    .root_use_ids()
                    .contains(&compiled_root.use_id)
            );
            assert_eq!(
                unit.control_flow().uses()[&compiled_root.use_id].context,
                source_unit.control_flow().uses()[&compiled_root.use_id].context
            );
        }
        let ProgramStateTemplate::WindowPartition {
            node: owner,
            call: ordinal,
            kernel,
        } = resolved.state_template()
        else {
            panic!("a window call owns a partition lifecycle");
        };
        assert_eq!((owner, ordinal), (node, call as u32));
        let PreparedPureKernel::Window(actual) = resolved.specialization().prepared() else {
            panic!("an exact window kernel");
        };
        assert!(Arc::ptr_eq(kernel, actual));
        let explicit = shape.calls[call].frame.is_some();
        assert_eq!(kernel.contract().options().frame().is_some(), explicit);
    }
    assert_eq!(calls, 5);
    assert_eq!((partition_exprs.len(), order_by_exprs.len()), (1, 1));
    for key in partition_exprs.iter().chain(order_by_exprs) {
        let reference = key.expr;
        let unit = program.unit(reference.unit).unwrap();
        assert!(unit.root(reference.root).is_some());
    }
    // Literal frame roots require no scalar calls.
    assert!(program.units().iter().all(|unit| unit.calls().is_empty()));
    let NodeKind::Window(spec) = &source.fragment().nodes()[&WINDOW].kind else {
        unreachable!()
    };
    let logical_roots = spec.partition_by.len()
        + spec.order_by.len()
        + spec
            .calls
            .iter()
            .map(|call| {
                call.arguments.len()
                    + call.order_by.len()
                    + call
                        .frame
                        .iter()
                        .flat_map(novarocks_physical_plan::window_frame_roots)
                        .count()
            })
            .sum::<usize>();
    assert_eq!(source_unit.roots().len(), logical_roots);
}

#[test]
fn window_direct_inputs_and_fixed_distances_retain_their_original_sources() {
    use novarocks_expression::StaticExprKind;
    use novarocks_local_program::WindowOffset;
    let metadata = FUNCTIONS.relational_metadata();
    let catalog = catalog(metadata);
    let source = package(metadata, &mixed(), &catalog);
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated =
        validate_fragment_connectors(Arc::clone(&source), &connectors, &Control).unwrap();
    let program = novarocks_local_compiler::compile_fragment(
        validated,
        &catalog,
        novarocks_local_compiler::testkit::options(),
        &Control,
    )
    .unwrap();
    let (
        node,
        ProgramNodeKind::Analytic {
            functions,
            order_by_exprs,
            ..
        },
    ) = analytic(&program)
    else {
        panic!("expected an analytic node")
    };
    let fixed = |root| {
        let StaticExprKind::Constant(value) = crate::units::kind(&program, root) else {
            panic!("a fixed window input must retain its constant root")
        };
        assert!(source.constants().entries().values().any(|pool| {
            pool.backing_identity() == value.pool().backing_identity()
                && Arc::ptr_eq(pool.field_ref(), value.pool().field_ref())
        }));
        (value.ordinal(), value.try_i64().unwrap().unwrap())
    };
    let first = &functions[1];
    let lead = &functions[4];
    for call in [first, lead] {
        assert_eq!(
            crate::units::input_ordinal(&program, call.args[0]),
            X as u32
        );
    }
    assert_eq!(fixed(lead.args[1]), (0, 2));
    assert_eq!(fixed(lead.args[2]), (1, 0));
    let distances = first
        .frame
        .unwrap()
        .offsets()
        .map(|offset| {
            let WindowOffset::Count(root) = offset else {
                panic!("expected a ROWS distance")
            };
            fixed(root).1
        })
        .collect::<Vec<_>>();
    assert_eq!(distances, [1, 2]);
    use novarocks_functions::WindowClass::{Partition, Peer, Row};
    let classify = |call, offsets| {
        let resolved = &program.resolved_calls().calls()[&ProgramCallSite::Window { node, call }];
        let PreparedPureKernel::Window(kernel) = resolved.specialization().prepared() else {
            panic!("expected the installed window specialization");
        };
        kernel.access().classify(
            !order_by_exprs.is_empty(),
            kernel.contract().options(),
            offsets,
        )
    };
    let offsets = [0, 1].map(|index| Some(u64::try_from(distances[index]).unwrap()));
    assert_eq!(classify(0, [None; 2]), Row { following: 0 });
    assert_eq!(classify(1, offsets), Row { following: 2 });
    assert_eq!(classify(1, [None; 2]), Partition);
    assert_eq!(classify(2, [None; 2]), Partition);
    assert_eq!(classify(3, [None; 2]), Peer);
    assert_eq!(classify(4, [None; 2]), Row { following: 2 });
}

#[test]
fn nth_value_preserves_both_inputs_and_the_original_suffix() {
    let mut nth = Call::window("nth_value", &[Arg::Column(X), Arg::Column(1)]).framed(
        WindowFrameUnits::Rows,
        WindowBound::CurrentRow,
        WindowBound::UnboundedFollowing,
    );
    nth.ignore_nulls = true;
    let program = try_compile(
        FUNCTIONS.relational_metadata(),
        &Shape {
            ordered: true,
            partitioned: true,
            calls: vec![nth],
        },
    )
    .unwrap();
    let (_, ProgramNodeKind::Analytic { functions, .. }) = analytic(&program) else {
        panic!("expected an analytic node")
    };
    let call = &functions[0];
    assert!(matches!(call.kind, WindowFunctionKind::Prepared { .. }));
    assert_eq!(call.args.len(), 2);
    assert_ne!(call.args[0], call.args[1]);
    assert!(call.ignore_nulls);
    assert_eq!(
        call.frame,
        frame(WindowType::Rows, Some(WindowBoundary::CurrentRow), None)
    );
}

#[test]
fn a_frameless_call_without_order_by_frames_the_whole_partition() {
    let program = try_compile(
        FUNCTIONS.relational_metadata(),
        &Shape {
            partitioned: true,
            ordered: false,
            calls: vec![
                Call::window("first_value", &[Arg::Column(X)]),
                Call::aggregate("count", &[]),
            ],
        },
    )
    .unwrap();
    let (_, ProgramNodeKind::Analytic { functions, .. }) = analytic(&program) else {
        panic!("the window lowers to the local Analytic owner");
    };
    for call in functions {
        assert_eq!(call.frame, frame(WindowType::Rows, None, None));
    }
}

#[test]
fn unsupported_window_shapes_are_refused_by_feature() {
    let x = Arg::Column(X);
    let refused = |call: Call| {
        try_compile(
            FUNCTIONS.relational_metadata(),
            &Shape {
                partitioned: true,
                ordered: true,
                calls: vec![Call::window("row_number", &[]), call],
            },
        )
        .unwrap_err()
    };
    let feature = |error: FragmentCompileError| match error {
        FragmentCompileError::Unsupported {
            node: Some(node),
            feature,
        } if node == WINDOW => feature,
        other => panic!("expected a window refusal, got {other}"),
    };
    // A whole-row count has no logical argument to use as a DISTINCT key.
    let mut distinct = Call::aggregate("count", &[]);
    distinct.distinct = true;
    assert_eq!(feature(refused(distinct)), "DISTINCT window call");
    let mut ordered = Call::aggregate("count", &[x]);
    ordered.function_order = true;
    assert_eq!(feature(refused(ordered)), "window function ORDER BY");
    let program = try_compile(
        FUNCTIONS.relational_metadata(),
        &Shape {
            partitioned: true,
            ordered: true,
            calls: vec![Call::window("first_value", &[x]).framed(
                WindowFrameUnits::Groups,
                WindowBound::Preceding(1),
                WindowBound::CurrentRow,
            )],
        },
    )
    .unwrap();
    let ProgramNodeKind::Analytic { functions, .. } = analytic(&program).1 else {
        unreachable!()
    };
    assert_eq!(functions[0].frame.unwrap().window_type, WindowType::Groups);
}

#[test]
fn sum_min_max_over_prepare_through_their_installed_window_kernels() {
    use WindowBound::{CurrentRow, Following, Preceding, UnboundedFollowing, UnboundedPreceding};
    let x = Arg::Column(X);
    let shape = Shape {
        partitioned: true,
        ordered: true,
        calls: vec![
            Call::aggregate("sum", &[x]),
            Call::aggregate("min", &[x]).framed(WindowFrameUnits::Rows, Preceding(1), Following(1)),
            Call::aggregate("max", &[x]).framed(
                WindowFrameUnits::Range,
                UnboundedPreceding,
                UnboundedFollowing,
            ),
            Call::aggregate("sum", &[x]).framed(WindowFrameUnits::Rows, CurrentRow, Following(2)),
        ],
    };
    let program = try_compile(FUNCTIONS.relational_metadata(), &shape).unwrap();
    let (node, kind) = analytic(&program);
    let ProgramNodeKind::Analytic { functions, .. } = kind else {
        panic!("the window lowers to the local Analytic owner");
    };
    use WindowBoundary::{CurrentRow as Current, Following as After, Preceding as Before};
    assert_eq!(
        functions.iter().map(|call| call.frame).collect::<Vec<_>>(),
        vec![
            frame(WindowType::Range, None, Some(Current)),
            frame(
                WindowType::Rows,
                Some(Before(count_after(functions[1].args[0], 1))),
                Some(After(count_after(functions[1].args[0], 2)))
            ),
            frame(WindowType::Range, None, None),
            frame(
                WindowType::Rows,
                Some(Current),
                Some(After(count_after(functions[3].args[0], 1)))
            ),
        ]
    );
    let calls = program.resolved_calls().calls();
    for (call, name) in ["sum", "min", "max", "sum"].into_iter().enumerate() {
        let function = &functions[call];
        assert!(matches!(function.kind, WindowFunctionKind::Prepared { .. }));
        assert!(function.aggregate_binding.is_some());
        let resolved = &calls[&ProgramCallSite::Window {
            node,
            call: call as u32,
        }];
        // Admission is the installed kernel of the frozen overload, never a
        // name: the prepared kernel is the owner's aggregate window adapter.
        assert_eq!(
            resolved.specialization().implementation().abi,
            novarocks_functions::PureKernelAbi::AggregateWindowV1
        );
        assert_eq!(
            resolved.call_contract().function_id().as_str(),
            format!("builtin.aggregate/{name}/v1")
        );
        let PreparedPureKernel::Window(kernel) = resolved.specialization().prepared() else {
            panic!("an aggregate OVER prepares an exact window kernel");
        };
        assert!(kernel.contract().aggregate().is_some());
    }
}

#[derive(Debug)]
struct WindowFundingRefusal;
impl std::fmt::Display for WindowFundingRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original Window output funding refusal")
    }
}
impl std::error::Error for WindowFundingRefusal {}

impl novarocks_failure_types::FailureProjection for WindowFundingRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(
                domain::LOCAL_COMPILER,
                std::num::NonZeroU16::new(1001).unwrap(),
            ),
        )
    }
}
struct WindowOutputHost {
    reject: bool,
    calls: Vec<novarocks_local_compiler::ProjectOutputRequestFacts>,
    completed: usize,
}
impl novarocks_local_compiler::ProjectMetadataScope for WindowOutputHost {
    type HostError = WindowFundingRefusal;
    fn materialize<C, B>(
        &mut self,
        facts: &novarocks_local_compiler::ProjectOutputRequestFacts,
        body: B,
    ) -> Result<
        novarocks_local_compiler::ProjectMetadataOutput,
        novarocks_local_compiler::ProjectMetadataFailure<Self::HostError, C>,
    >
    where
        C: From<FragmentCompileError>,
        B: FnOnce() -> Result<novarocks_local_compiler::ProjectMetadataOutput, C>,
    {
        self.calls.push(*facts);
        if self.reject {
            return Err(novarocks_local_compiler::ProjectMetadataFailure::Host(
                WindowFundingRefusal,
            ));
        }
        let output = body().map_err(novarocks_local_compiler::ProjectMetadataFailure::Body)?;
        assert!(output.exprs.is_empty());
        assert!(output.expr_slot_ids.is_empty());
        assert!(output.layout.schema().metadata().as_arc().is_none());
        self.completed += 1;
        Ok(output)
    }
}

fn compile_hosted_window_output(
    host: &mut WindowOutputHost,
) -> Result<LocalProgram, FragmentCompileError> {
    let catalog = catalog(FUNCTIONS.relational_metadata());
    let source =
        Arc::try_unwrap(package(FUNCTIONS.relational_metadata(), &mixed(), &catalog)).unwrap();
    let source = Arc::new(source.with_original_metadata_namespace(
        novarocks_scalar_types::owned_resources::metadata_materialization::MaterializedFieldNamespace::from_original_loans(Arc::from([])),
    ));
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated = validate_fragment_connectors(source, &connectors, &Control).unwrap();
    novarocks_local_compiler::compile_fragment_with_project_metadata_host(
        validated,
        &catalog,
        novarocks_local_compiler::testkit::options(),
        &Control,
        host,
    )
}

#[test]
fn window_typed_output_actual_birth_is_inside_original_compile_observer() {
    // This is the pure callback/body contract. tests separately prove
    // original GLOBAL funding, attributed allocation origins and last aliases.
    let direct = try_compile(FUNCTIONS.relational_metadata(), &mixed()).unwrap();
    let mut host = WindowOutputHost {
        reject: false,
        calls: Vec::new(),
        completed: 0,
    };
    let hosted = compile_hosted_window_output(&mut host).unwrap();
    assert_eq!(host.calls.len(), 1);
    assert_eq!(host.calls[0].node, WINDOW);
    assert!(host.calls[0].requests.allocation_requests_upper_bound > 0);
    assert!(host.calls[0].requests.allocation_request_bytes_upper_bound > 0);
    assert_eq!(host.completed, 1);
    let direct = direct.graph().nodes()[direct.graph().root().index()].output_layout();
    let hosted = hosted.graph().nodes()[hosted.graph().root().index()].output_layout();
    assert_eq!(hosted.schema(), direct.schema());
    assert_eq!(hosted.slots(), direct.slots());
    for ordinal in 0..hosted.slots().len() {
        assert_eq!(
            hosted.value_binding_at(ordinal),
            direct.value_binding_at(ordinal)
        );
    }
}

#[test]
fn window_typed_output_funding_refusal_precedes_actual_birth() {
    let mut host = WindowOutputHost {
        reject: true,
        calls: Vec::new(),
        completed: 0,
    };
    let error = compile_hosted_window_output(&mut host).unwrap_err();
    assert_eq!(host.calls.len(), 1);
    assert_eq!(host.calls[0].node, WINDOW);
    assert_eq!(host.completed, 0);
    let FragmentCompileError::ProjectMetadataHost { error } = error else {
        panic!("the original funding cause must remain nominal");
    };
    assert_eq!(error.to_string(), "original Window output funding refusal");
}

#[test]
fn aggregate_window_binds_the_full_installed_signature_and_state() {
    use novarocks_local_compiler::testkit::catalogue::{
        CountInput::*, ROW_COUNT, assert_count_binding, row_count_catalog,
    };
    let catalog = row_count_catalog(&[Rows, Text]);
    let shape = Shape {
        partitioned: true,
        ordered: true,
        calls: vec![Call::aggregate(&ROW_COUNT, &[])],
    };
    let package = package(catalog.metadata(), &shape, &catalog);
    let compile = |installed: &_| {
        let connectors =
            PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
        let validated =
            validate_fragment_connectors(Arc::clone(&package), &connectors, &Control).unwrap();
        novarocks_local_compiler::compile_fragment(
            validated,
            installed,
            novarocks_local_compiler::testkit::options(),
            &Control,
        )
    };
    let program = compile(&catalog).unwrap();
    let (node, ProgramNodeKind::Analytic { functions, .. }) = analytic(&program) else {
        panic!("aggregate OVER")
    };
    let prepared = &program.resolved_calls().calls()[&ProgramCallSite::Window { node, call: 0 }];
    let PreparedPureKernel::Window(kernel) = prepared.specialization().prepared() else {
        panic!("expected installed aggregate window")
    };
    let aggregate = kernel.contract().aggregate().unwrap();
    let resolved = &functions[0].aggregate_binding.as_ref().unwrap().1;
    assert_eq!(
        aggregate.phase(),
        novarocks_functions::AggregateKernelPhase::Single
    );
    assert!(resolved.argument_types.is_empty());
    assert_eq!(resolved.output_type, arrow_schema::DataType::Int64);
    assert_count_binding(
        &catalog,
        functions[0].frozen_aggregate.as_ref().unwrap(),
        resolved,
        aggregate,
    );
    let error = compile(&row_count_catalog(&[Text])).unwrap_err();
    assert!(
        matches!(
            error,
            FragmentCompileError::Owner {
                phase: "expressions",
                ..
            }
        ),
        "{error:?}"
    );
}
