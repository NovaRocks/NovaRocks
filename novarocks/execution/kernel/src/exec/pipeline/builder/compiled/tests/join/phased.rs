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

//! Candidate work and output from each drive of the same compiled nested-loop probe.

use super::super::super::join_tests::{
    Rows, SINGLE, Spec, compile, packages,
    phased::{bind, declaration, finalize, input},
    single_plan, sorted,
};
use crate::exec::{
    chunk::Chunk,
    operators::{
        aggregate_fixture::runtime_construction_factory,
        family_fixture::int64_rows,
        hashjoin::{
            JoinParticipants,
            compiled_hash_join::{
                CompiledJoinFinalizeSourceFactory, CompiledJoinInputSinkFactory,
                CompiledJoinProbeProcessorFactory,
            },
        },
    },
    pipeline::{
        driver_step::{DriverStep, DriverTurn, WorkPages},
        input::RawInput,
        operator::Operator,
        operator_factory::OperatorFactory,
        step::{InputResult, NextStep},
        test_driver::TestDriver,
    },
};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::runtime_state::RuntimeState;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_local_program::{NestedLoopJoinType, ProgramNodeKind};
use novarocks_physical_plan::JoinKind;
use novarocks_value_arrays::decode::ValueConversionContext;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

fn drive_probe_input(
    probe: &mut dyn Operator,
    runtime: &RuntimeState,
    turn: &mut DriverTurn,
    input: Option<Chunk>,
    mut observe: impl FnMut(usize, &Rows, &NextStep),
) -> Rows {
    let error = runtime.error_state();
    let mut conversions = ValueConversionContext::default();
    let finishing = input.is_none();
    let mut ctx = DriverStep::new(&error, turn, &mut conversions);
    if let Some(chunk) = input {
        let InputResult::Accepted(accepted) = probe.try_push(&mut ctx, RawInput::for_test(chunk))
        else {
            panic!("published build must admit the original probe batch");
        };
        let accepted = accepted.unwrap();
        assert!(accepted.output.is_none());
        assert!(matches!(accepted.next, NextStep::Runnable));
    } else {
        probe.finish(&mut ctx).unwrap();
    }

    let mut output = Vec::new();
    // The existing TestDriver uses this guard for finite synchronous work.
    for _ in 0..100_000 {
        let mut ctx = DriverStep::new(&error, turn, &mut conversions);
        let step = probe.drive(&mut ctx).unwrap();
        let rows = int64_rows(step.output.as_slice());
        observe(ctx.step_work().visits(), &rows, &step.next);
        output.extend(rows);
        match step.next {
            NextStep::Runnable => {}
            NextStep::NeedInput if !finishing => return sorted(output),
            NextStep::Finished if finishing => return sorted(output),
            next => panic!("unexpected probe boundary: {next:?}"),
        }
    }
    panic!("finite nested-loop probe did not reach its boundary");
}

#[test]
fn inner_nested_loop_resumes_with_and_without_matches() {
    // The first field identifies each physical row; the residual compares x < y.
    let probes = [
        (Some(101), Some(10)),
        (Some(102), Some(0)),
        (Some(103), Some(20)),
    ];
    let builds = [
        (Some(201), Some(1)),
        (Some(202), Some(2)),
        (Some(203), Some(3)),
        (Some(204), Some(4)),
        (Some(205), Some(11)),
        (Some(206), Some(21)),
    ];
    let plan = single_plan(Spec::nested(JoinKind::Inner, true), &probes, &builds);
    let program = compile(packages(&plan).remove(&SINGLE).unwrap(), 1, true);
    let graph = program.graph();
    assert!(matches!(
        graph.nodes()[graph.root().index()].kind(),
        ProgramNodeKind::NestedLoopJoin {
            join_type: NestedLoopJoinType::Inner,
            ..
        }
    ));
    let frame = declaration(
        &program,
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
    );
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = LayoutProbe::new("nested-loop candidate pages");
    let construction = runtime_construction_factory(tracker.clone(), error.clone());
    let mut build =
        CompiledJoinInputSinkFactory::new(frame.clone(), error.clone(), None).create(1, 0);
    let mut finalizer =
        CompiledJoinFinalizeSourceFactory::new(frame.clone(), error.clone()).create(1, 0);
    let mut probe = CompiledJoinProbeProcessorFactory::new(frame, error).create(1, 0);
    for operator in [&mut build, &mut finalizer, &mut probe] {
        bind(operator.as_mut(), &runtime, &tracker, &construction);
    }
    let mut build_driver = TestDriver::new(build.as_mut(), &runtime);
    for batch in [&builds[..4], &builds[4..]] {
        build_driver
            .input_without_output(input(&program, &construction, false, batch))
            .unwrap();
    }
    build_driver.signal_eos().unwrap();
    assert!(matches!(
        build_driver.advance_to_boundary().unwrap().next,
        NextStep::Finished
    ));
    finalize(std::slice::from_mut(&mut finalizer), &runtime);

    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(4).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let expected = [
        [101, 10, 205, 11],
        [101, 10, 206, 21],
        [102, 0, 201, 1],
        [102, 0, 202, 2],
        [102, 0, 203, 3],
        [102, 0, 204, 4],
        [102, 0, 205, 11],
        [102, 0, 206, 21],
        [103, 20, 206, 21],
    ]
    .map(|row| row.map(Some).to_vec());

    let mut saw_unmatched_page = false;
    let first = drive_probe_input(
        probe.as_mut(),
        &runtime,
        &mut turn,
        Some(input(&program, &construction, true, &probes[..1])),
        |visits, rows, next| {
            if !saw_unmatched_page && visits != 0 {
                assert_eq!(visits, pages.rows());
                assert!(rows.is_empty());
                assert!(matches!(next, NextStep::Runnable));
                saw_unmatched_page = true;
            }
        },
    );
    assert!(
        saw_unmatched_page,
        "the first candidate page must exhaust its budget before a match"
    );
    assert_eq!(first.as_slice(), &expected[..2]);

    let mut yielded_matches = false;
    let mut resumed_matches = false;
    let second = drive_probe_input(
        probe.as_mut(),
        &runtime,
        &mut turn,
        Some(input(&program, &construction, true, &probes[1..])),
        |_, rows, next| {
            if rows.iter().any(|row| row[0] == Some(102)) {
                resumed_matches |= yielded_matches;
                yielded_matches |= matches!(next, NextStep::Runnable);
            }
        },
    );
    assert!(
        resumed_matches,
        "the same probe row must emit matches before and after a yield"
    );
    assert_eq!(second.as_slice(), &expected[2..]);
    let terminal = drive_probe_input(probe.as_mut(), &runtime, &mut turn, None, |_, _, _| {});
    assert!(
        terminal.is_empty(),
        "all nine pairs were delivered before EOS"
    );
    for operator in [&mut build, &mut finalizer, &mut probe] {
        operator.begin_exit().unwrap();
        operator.close().unwrap();
    }
    assert!(runtime.error().is_none());
}
