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

//! Check the identity and lifecycle of prepared calls through their resolved public contracts.

use crate::fixtures::relational::*;
use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::{DataType, Field, Schema};
use novarocks_functions::*;
use novarocks_local_program::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, MAX_CONTROL_USE_REFERENCES, PureCompileControl,
};
use std::sync::Arc;
use std::sync::{Mutex, atomic::Ordering};

fn resolve(
    fixture: Fixture,
    calls: Vec<(ProgramCallSite, PureCallSpecialization)>,
    control: &dyn PureCompileControl,
) -> Result<ProgramResolvedCalls, ProgramResolvedCallsError> {
    ProgramResolvedCalls::try_new(&fixture.graph, &fixture.units, calls, control)
}

/// One compiled-only prepared call over the fixture source, with `frame`.
fn prepared_window_graph(frame: Option<WindowFrame>) -> Result<Fixture, LocalProgramError> {
    let output = layout(1, DataType::Int64);
    let nodes = vec![
        source(&output),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            ProgramNodeKind::Analytic {
                input: ProgramNodeId::new(0),
                partition_exprs: vec![],
                order_by_exprs: vec![],
                functions: vec![StaticWindowFunction {
                    // This fixture declares a window-only prepared call.
                    frozen_aggregate: None,
                    kind: WindowFunctionKind::Prepared {
                        aggregate_order: None,
                    },
                    args: vec![crate::fixtures::root(0, 0)],
                    function_order_by: vec![],
                    state_interpretation: None,
                    return_type: DataType::Int64,
                    aggregate_binding: None,
                    frame,
                    ignore_nulls: false,
                }],
                output_columns: vec![AnalyticOutputColumn::Window(0)],
            },
            output.clone(),
        ),
    ];
    program_result(
        expressions().inputs(),
        nodes,
        literal_source(DataType::Int64),
        vec![],
    )
}

#[test]
fn four_aggregate_phases_borrow_the_actual_frozen_handle_and_run_its_state() {
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    let call = Call::new(expressions().inputs(), &owner, 0);
    for (intermediate, finalize, phase) in [
        (false, false, AggregateKernelPhase::Partial),
        (false, true, AggregateKernelPhase::Single),
        (true, false, AggregateKernelPhase::Intermediate),
        (true, true, AggregateKernelPhase::Final),
    ] {
        let token = prepare_aggregate_token(&catalog, &call, phase);
        let original_call = token.call_contract() as *const FunctionCallContract;
        let resolved = resolve(
            aggregate_node(
                &owner,
                intermediate,
                finalize,
                StaticAggregateOrder::default(),
                0,
            ),
            vec![(aggregate_site(), token)],
            &COMPILE,
        )
        .unwrap();
        let entry = &resolved.calls()[&aggregate_site()];
        assert_eq!(entry.call_contract() as *const _, original_call);
        assert!(Arc::ptr_eq(
            entry.call_contract().selected_owner(),
            &call.selected
        ));
        assert_eq!(entry.implementation(), &owner.implementations[0]);
        let ProgramStateTemplate::Aggregate { scope, kernel } = entry.state_template() else {
            panic!("aggregate state scope")
        };
        assert_eq!(
            scope,
            ProgramAggregateCallScope::Aggregate {
                node: ProgramNodeId::new(1),
                call: 0
            }
        );
        let PreparedPureKernel::Aggregate(actual) = entry.specialization().prepared() else {
            panic!("actual aggregate")
        };
        assert!(std::ptr::eq(kernel, actual));
        assert_eq!(kernel.state_layout(), std::alloc::Layout::new::<SumState>());
        assert_eq!(kernel.contract().phase(), phase);
        run_aggregate(kernel, phase);
    }
    assert_eq!(owner.counts.refine.load(Ordering::Relaxed), 4);
    assert_eq!(owner.counts.aggregate.load(Ordering::Relaxed), 4);
    assert_eq!(owner.counts.state_create.load(Ordering::Relaxed), 4);
    assert_eq!(owner.counts.state_drop.load(Ordering::Relaxed), 4);
    assert_eq!(owner.counts.resolve.load(Ordering::Relaxed), 0);
}

#[test]
fn window_and_aggregate_over_keep_different_identity_with_the_same_partition_lifecycle() {
    for aggregate in [false, true] {
        let kind = if aggregate {
            FunctionKind::Aggregate
        } else {
            FunctionKind::Window
        };
        let owner = Arc::new(Owner::new(
            kind,
            &[if aggregate {
                PureKernelAbi::AggregateWindowV1
            } else {
                PureKernelAbi::WindowV1
            }],
        ));
        let catalog = if aggregate {
            aggregate_catalog(owner.clone())
        } else {
            seal(
                FunctionDefinition::try_new_pure_window(
                    "fixture_window",
                    FunctionVisibility::Public,
                    owner.clone(),
                )
                .unwrap(),
                owner.manifest(),
            )
            .unwrap()
        };
        let call = Call::new(expressions().inputs(), &owner, 0);
        let options = if aggregate {
            over_prepare(&call)
        } else {
            PureCallPreparation::Window {
                arguments: call.children(),
                options: window_options(),
            }
        };
        let token = catalog
            .prepare_frozen(
                call.input(),
                call.selected.clone(),
                &owner.frozen(&call.selected),
                options,
                &COMPILE,
            )
            .unwrap();
        let resolved = resolve(
            window_program(&owner, aggregate, Some(local_frame()), false),
            vec![(window_site(), token)],
            &COMPILE,
        )
        .unwrap();
        let entry = &resolved.calls()[&window_site()];
        assert_eq!(entry.call_contract().kind(), kind);
        let ProgramStateTemplate::WindowPartition {
            node,
            call: ordinal,
            kernel,
        } = entry.state_template()
        else {
            panic!("partition lifecycle")
        };
        assert_eq!((node, ordinal), (ProgramNodeId::new(1), 0));
        let PreparedPureKernel::Window(actual) = entry.specialization().prepared() else {
            panic!("actual partition")
        };
        assert!(std::ptr::eq(kernel, actual));
        assert_eq!(kernel.contract().aggregate().is_some(), aggregate);
        run_window(kernel.clone(), if aggregate { &[3, 12] } else { &[3, 5] });
        assert_eq!(owner.counts.begin.load(Ordering::Relaxed), 1);
        assert_eq!(owner.counts.finish.load(Ordering::Relaxed), 1);
        assert_eq!(owner.counts.instance_drop.load(Ordering::Relaxed), 1);
        assert_eq!(owner.counts.resolve.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn table_scope_borrows_the_exact_frozen_cursor_and_samples_only_selected_parent_rows() {
    let (owner, catalog) = table_fixture();
    let call = Call::new(expressions().inputs(), &owner, 0);
    let token = prepare_table_token(&catalog, &call);
    let resolved = resolve(
        table_program(DataType::Int64, DataType::Int64, 1),
        vec![(table_site(), token)],
        &COMPILE,
    )
    .unwrap();
    assert!(
        table_program(DataType::Int64, DataType::Int64, 1)
            .units
            .is_empty()
    );
    let entry = &resolved.calls()[&table_site()];
    let ProgramStateTemplate::TableCursor { node, kernel } = entry.state_template() else {
        panic!("cursor template")
    };
    assert_eq!(node, ProgramNodeId::new(1));
    let PreparedPureKernel::Table(actual) = entry.specialization().prepared() else {
        panic!("actual table")
    };
    assert!(std::ptr::eq(kernel, actual));
    let contract = kernel.contract().clone();
    let array: ArrayRef = Arc::new(Int64Array::from(vec![3, 999, 5]));
    let args = [EvaluatedArgument::Column(&array)];
    let rows = [0, 2];
    let input = SelectedTableInput::try_new(
        &contract,
        Selection::try_sparse(3, &rows).unwrap(),
        &args,
        &RUNTIME,
    )
    .unwrap();
    let mut cursor = TableEvaluationCursor::begin(kernel.clone(), input, &RUNTIME).unwrap();
    let capacity = TableStepCapacity {
        page: TablePageCapacity {
            rows: 1,
            completions: 1,
        },
        parent_errors: 0,
    };
    for (ordinal, value, eof) in [(0, 3, false), (1, 5, true)] {
        let TableCursorStep::Page(page) = cursor.next(capacity, &RUNTIME).unwrap() else {
            panic!("actual CPU page")
        };
        assert_eq!(integers(&page.columns[0]), [value]);
        assert_eq!(page.parent_ordinals.as_ref(), [ordinal]);
        assert_eq!(page.completed_parents.as_ref(), [ordinal]);
        assert_eq!(page.eof, eof);
    }
    cursor.finish(&RUNTIME).unwrap();
    drop(cursor);
    assert_eq!(owner.counts.refine.load(Ordering::Relaxed), 1);
    assert_eq!(owner.counts.begin.load(Ordering::Relaxed), 1);
    assert_eq!(owner.counts.finish.load(Ordering::Relaxed), 1);
    assert_eq!(owner.counts.instance_drop.load(Ordering::Relaxed), 1);
}

#[test]
fn writer_partial_and_final_keep_exact_state_scopes_without_requiring_internal_final_slot_in_input()
{
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    let program = writer_program(expressions().inputs(), &owner, 1, 2);
    let ProgramNodeKind::TableFinish {
        writer_multiplex_layout,
        final_aggregates,
        ..
    } = program.nodes()[2].kind()
    else {
        unreachable!()
    };
    assert_eq!(
        final_aggregates.calls[0].final_output_slot_id,
        SlotId::new(999)
    );
    assert!(!writer_multiplex_layout.slots().contains(&SlotId::new(999)));
    let resolved = resolve(
        program,
        writer_tokens(expressions().inputs(), &catalog, &owner),
        &COMPILE,
    )
    .unwrap();
    for (site, expected_scope, phase) in [
        (
            partial_site(),
            ProgramAggregateCallScope::WriterPartial {
                node: ProgramNodeId::new(1),
                call: 0,
            },
            AggregateKernelPhase::Partial,
        ),
        (
            final_site(),
            ProgramAggregateCallScope::WriterFinal {
                node: ProgramNodeId::new(2),
                call: 0,
            },
            AggregateKernelPhase::Final,
        ),
    ] {
        let entry = &resolved.calls()[&site];
        let ProgramStateTemplate::Aggregate { scope, kernel } = entry.state_template() else {
            panic!("writer state template")
        };
        assert_eq!(scope, expected_scope);
        let PreparedPureKernel::Aggregate(actual) = entry.specialization().prepared() else {
            panic!("writer aggregate")
        };
        assert!(std::ptr::eq(kernel, actual));
        run_aggregate(kernel, phase);
    }
    assert_eq!(owner.counts.state_create.load(Ordering::Relaxed), 2);
    assert_eq!(owner.counts.state_drop.load(Ordering::Relaxed), 2);
}

#[test]
fn relational_sites_reject_wrong_phase_ordinal_order_coverage_and_lifecycle() {
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    let call = Call::new(expressions().inputs(), &owner, 0);
    let make = || aggregate_node(&owner, false, false, StaticAggregateOrder::default(), 0);
    let single = prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Single);
    assert_eq!(
        resolve(make(), vec![(aggregate_site(), single)], &COMPILE).unwrap_err(),
        ProgramResolvedCallsError::WrongPhase
    );
    let partial = prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Partial);
    assert_eq!(
        resolve(
            make(),
            vec![(
                ProgramCallSite::Aggregate {
                    node: ProgramNodeId::new(1),
                    call: 1
                },
                partial.clone()
            )],
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::MissingSite(aggregate_site())
    );
    assert_eq!(
        resolve(make(), vec![], &COMPILE).unwrap_err(),
        ProgramResolvedCallsError::MissingSite(aggregate_site())
    );
    assert_eq!(
        resolve(
            make(),
            vec![
                (aggregate_site(), partial.clone()),
                (aggregate_site(), partial.clone())
            ],
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::DuplicateSite
    );
    let order = StaticAggregateOrder {
        is_asc_order: vec![false],
        nulls_first: vec![true],
        ..Default::default()
    };
    assert_eq!(
        resolve(
            aggregate_node(&owner, false, false, order, 0),
            vec![(aggregate_site(), partial.clone())],
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::WrongOrder
    );
    let over = catalog
        .prepare_frozen(
            call.input(),
            call.selected.clone(),
            &owner.frozen(&call.selected),
            over_prepare(&call),
            &COMPILE,
        )
        .unwrap();
    assert_eq!(
        resolve(make(), vec![(aggregate_site(), over)], &COMPILE).unwrap_err(),
        ProgramResolvedCallsError::WrongLifecycle
    );
    assert_eq!(
        resolve(
            window_program(&owner, true, Some(local_frame()), false),
            vec![(window_site(), partial)],
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::WrongLifecycle
    );
}

#[test]
fn wrong_window_geometry_and_table_ordered_carriers_are_rejected() {
    let owner = Arc::new(Owner::new(FunctionKind::Window, &[PureKernelAbi::WindowV1]));
    let catalog = seal(
        FunctionDefinition::try_new_pure_window(
            "fixture_window",
            FunctionVisibility::Public,
            owner.clone(),
        )
        .unwrap(),
        owner.manifest(),
    )
    .unwrap();
    let call = Call::new(expressions().inputs(), &owner, 0);
    let token = catalog
        .prepare_frozen(
            call.input(),
            call.selected.clone(),
            &owner.frozen(&call.selected),
            PureCallPreparation::Window {
                arguments: call.children(),
                options: window_options(),
            },
            &COMPILE,
        )
        .unwrap();
    for p in [
        window_program(&owner, false, None, false),
        window_program(&owner, false, Some(local_frame()), true),
    ] {
        assert_eq!(
            resolve(p, vec![(window_site(), token.clone())], &COMPILE).unwrap_err(),
            ProgramResolvedCallsError::WrongWindow
        );
    }
    let (owner, catalog) = table_fixture();
    let call = Call::new(expressions().inputs(), &owner, 0);
    let token = prepare_table_token(&catalog, &call);
    for (p, error) in [
        (
            table_program(DataType::Int32, DataType::Int64, 1),
            ProgramResolvedCallsError::TypeMismatch,
        ),
        (
            table_program(DataType::Int64, DataType::Int32, 1),
            ProgramResolvedCallsError::TypeMismatch,
        ),
        (
            table_program(DataType::Int64, DataType::Int64, 99),
            ProgramResolvedCallsError::WrongArguments,
        ),
    ] {
        assert_eq!(
            resolve(p, vec![(table_site(), token.clone())], &COMPILE).unwrap_err(),
            error
        );
    }
}

#[test]
fn writer_wrong_phase_and_absent_actual_input_slot_fail_while_internal_output_is_not_an_input() {
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    for p in [
        writer_program(expressions().inputs(), &owner, 99, 2),
        writer_program(expressions().inputs(), &owner, 1, 99),
    ] {
        assert_eq!(
            resolve(
                p,
                writer_tokens(expressions().inputs(), &catalog, &owner),
                &COMPILE
            )
            .unwrap_err(),
            ProgramResolvedCallsError::WrongArguments
        );
    }
    let mut tokens = writer_tokens(expressions().inputs(), &catalog, &owner);
    let mut call = Call::new(expressions().inputs(), &owner, 0);
    call.context_id = u32::MAX - 1;
    tokens[0].1 = prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Single);
    assert_eq!(
        resolve(
            writer_program(expressions().inputs(), &owner, 1, 2),
            tokens,
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::WrongPhase
    );
    let mut tokens = writer_tokens(expressions().inputs(), &catalog, &owner);
    tokens[1].1 = prepare_aggregate_token(
        &catalog,
        &Call::new(expressions().inputs(), &owner, 0),
        AggregateKernelPhase::Intermediate,
    );
    assert_eq!(
        resolve(
            writer_program(expressions().inputs(), &owner, 1, 2),
            tokens,
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::WrongPhase
    );
    let call = Call::new(expressions().inputs(), &owner, 0);
    let shared = vec![
        (
            partial_site(),
            prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Partial),
        ),
        (
            final_site(),
            prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Final),
        ),
    ];
    assert_eq!(
        resolve(
            writer_program(expressions().inputs(), &owner, 1, 2),
            shared,
            &COMPILE
        )
        .unwrap_err(),
        ProgramResolvedCallsError::DuplicateRelationCall
    );
}

struct Stop {
    at: usize,
    error: CompileControlError,
    observed: Mutex<Vec<u32>>,
}

impl PureCompileControl for Stop {
    fn checkpoint(&self, phase: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::LowerProgram);
        assert!(work <= 256);
        let mut observed = self.observed.lock().unwrap();
        let ordinal = observed.len();
        observed.push(work);
        if ordinal == self.at {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn resolved_relational_entry_and_positive_quantum_keep_all_three_typed_controls() {
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    let input = layout(1, DataType::Int64);
    let count = 300;
    let output = StaticLayout::try_new(
        Arc::new(Schema::new(
            (0..count)
                .map(|ordinal| Field::new(format!("aggregate_{ordinal}"), DataType::Int64, false))
                .collect::<Vec<_>>(),
        )),
        (0..count)
            .map(|ordinal| SlotId::new(ordinal as u32))
            .collect::<Vec<_>>()
            .into(),
    )
    .unwrap();
    let fixture = program(
        expressions().inputs(),
        vec![
            source(&input),
            ProgramNode::new_local(
                ProgramNodeId::new(1),
                vec![],
                ProgramNodeKind::Aggregate {
                    input: ProgramNodeId::new(0),
                    group_by: vec![],
                    functions: (0..count)
                        .map(|_| StaticAggregateCall {
                            filter_root: None,
                            frozen: Some(frozen_selection(&owner)),
                            state_interpretation: None,
                            name: "display_alias_without_catalogue_entry".into(),
                            inputs: vec![crate::fixtures::root(0, 0)],
                            input_is_intermediate: false,
                            types: None,
                            order: StaticAggregateOrder::default(),
                            resolved: Some(resolved_signature(&owner)),
                        })
                        .collect(),
                    need_finalize: false,
                    input_is_intermediate: false,
                    topn_filters: vec![].into(),
                    streaming_preaggregation_mode: None,
                },
                output,
            ),
        ],
        literal_source(DataType::Int64),
        vec![],
    );
    let tokens: Vec<_> = (0..count)
        .map(|ordinal| {
            let mut call = Call::new(expressions().inputs(), &owner, 0);
            call.context_id = u32::MAX - ordinal as u32;
            (
                ProgramCallSite::Aggregate {
                    node: ProgramNodeId::new(1),
                    call: ordinal as u32,
                },
                prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Partial),
            )
        })
        .collect();
    // Traversing sealed scalar roots belongs to the unit/final author. This
    // fixture supplies actual relation work to this original relation author.
    let baseline = Stop {
        at: usize::MAX,
        error: CompileControlError::Cancelled,
        observed: Mutex::default(),
    };
    resolve(fixture.clone(), tokens.clone(), &baseline).unwrap();
    let trace = baseline.observed.into_inner().unwrap();
    assert_eq!(trace.first(), Some(&0));
    assert!(trace.iter().sum::<u32>() >= 256);
    assert!(trace.iter().any(|&work| work > 0));
    for at in 0..trace.len() {
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let stop = Stop {
                at,
                error: error.clone(),
                observed: Mutex::default(),
            };
            let actual = match resolve(fixture.clone(), tokens.clone(), &stop) {
                Ok(_) => panic!("relation author ignored the original control refusal"),
                Err(error) => error,
            };
            assert_eq!(actual, ProgramResolvedCallsError::Control(error));
            assert_eq!(*stop.observed.lock().unwrap(), trace[..=at]);
        }
    }
}

#[test]
fn graph_reference_and_actual_relational_call_share_one_combined_near_over_budget() {
    let owner = Arc::new(Owner::new(
        FunctionKind::Aggregate,
        &[PureKernelAbi::AggregateWindowV1],
    ));
    let catalog = aggregate_catalog(owner.clone());
    let call = Call::new(expressions().inputs(), &owner, 0);
    let token = prepare_aggregate_token(&catalog, &call, AggregateKernelPhase::Partial);
    // One actual argument root plus group occurrences, then one actual call.
    let near = aggregate_node(
        &owner,
        false,
        false,
        StaticAggregateOrder::default(),
        MAX_CONTROL_USE_REFERENCES - 2,
    );
    assert_eq!(
        near.units[0].control_flow().use_reference_count(),
        MAX_CONTROL_USE_REFERENCES - 1
    );
    resolve(near, vec![(aggregate_site(), token.clone())], &COMPILE).unwrap();
    let over = aggregate_node(
        &owner,
        false,
        false,
        StaticAggregateOrder::default(),
        MAX_CONTROL_USE_REFERENCES - 1,
    );
    assert_eq!(
        over.units[0].control_flow().use_reference_count(),
        MAX_CONTROL_USE_REFERENCES
    );
    assert_eq!(
        resolve(over, vec![(aggregate_site(), token)], &COMPILE).unwrap_err(),
        ProgramResolvedCallsError::TooManyItems
    );
}

#[test]
fn prepared_window_calls_carry_their_own_explicit_frame() {
    let owner = Arc::new(Owner::new(FunctionKind::Window, &[PureKernelAbi::WindowV1]));
    let catalog = seal(
        FunctionDefinition::try_new_pure_window(
            "fixture_window",
            FunctionVisibility::Public,
            owner.clone(),
        )
        .unwrap(),
        owner.manifest(),
    )
    .unwrap();
    let call = Call::new(expressions().inputs(), &owner, 0);
    let prepare = |options| {
        catalog
            .prepare_frozen(
                call.input(),
                call.selected.clone(),
                &owner.frozen(&call.selected),
                PureCallPreparation::Window {
                    arguments: call.children(),
                    options,
                },
                &COMPILE,
            )
            .unwrap()
    };
    // Explicit ROWS UNBOUNDED PRECEDING .. CURRENT ROW, and an absent frame.
    let explicit = prepare(window_options());
    let absent = prepare(WindowCallOptions::try_new(None, false, &COMPILE).unwrap());
    let running = WindowFrame {
        start: None,
        end: Some(WindowBoundary::CurrentRow),
        window_type: WindowType::Range,
    };
    let offset = WindowFrame {
        start: Some(WindowBoundary::Preceding(1)),
        end: Some(WindowBoundary::CurrentRow),
        window_type: WindowType::Rows,
    };
    let resolve_frame = |frame, token: &PureCallSpecialization| {
        resolve(
            prepared_window_graph(Some(frame)).unwrap(),
            vec![(window_site(), token.clone())],
            &COMPILE,
        )
    };
    // An explicit prepared frame is the call's frame exactly; an absent one
    // stands for the compiler's offset-free default derivation.
    resolve_frame(local_frame(), &explicit).unwrap();
    resolve_frame(running, &absent).unwrap();
    for (frame, token) in [(running, &explicit), (offset, &absent)] {
        assert_eq!(
            resolve_frame(frame, token).unwrap_err(),
            ProgramResolvedCallsError::WrongWindow
        );
    }
    // A legacy call keeps exact equality: its explicit frame never stands for
    // an absent prepared one.
    assert_eq!(
        resolve(
            window_program(&owner, false, Some(local_frame()), false),
            vec![(window_site(), absent.clone())],
            &COMPILE,
        )
        .unwrap_err(),
        ProgramResolvedCallsError::WrongWindow
    );
    // A prepared call always carries its explicit frame.
    assert_eq!(
        prepared_window_graph(None).unwrap_err(),
        LocalProgramError::InvalidNodeShape
    );
}
