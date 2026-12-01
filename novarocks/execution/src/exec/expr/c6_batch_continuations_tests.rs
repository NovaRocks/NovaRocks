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

//! Two mixed continuation roots running through the original Project driver.

use std::{num::NonZeroU64, sync::Arc, time::Duration};

use arrow::array::{Array, Int64Array, ListArray};
use novarocks_failure_contract::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::DataFailureReason;
use novarocks_local_program::{LocalProgram, ProgramNodeKind, ProgramRootRef};
use novarocks_memory::{Account, ExternalRef, MemoryAuthority};
use novarocks_test_compile_to_execute::compiler_results::compiler_results;
use novarocks_type_contract::ControlShape;
use novarocks_types::{AttemptId, QueryExecutionId, QueryId};

use crate::{
    exec::{
        chunk::Chunk,
        operators::{ResultSinkBuffer, ResultSinkFactory},
        pipeline::{
            binding::ExchangeBindings, executor::prepare_compiled_program_pipeline_execution,
        },
    },
    runtime::{
        execution_runtime::test_execution_runtime,
        mem_tracker::MemTracker,
        query_memory::QueryMemoryBinding,
        runtime_state::RuntimeState,
        task::{ExecutionFailureCause, ExecutionResult, io::NoopTaskEventSink},
    },
};

const WRAPPER_DEPTH: usize = 80;

fn deep_abs(expression: &str) -> String {
    format!(
        "{}{expression}{}",
        "abs(".repeat(WRAPPER_DEPTH),
        ")".repeat(WRAPPER_DEPTH)
    )
}

fn project_sql(catch_second_error: bool) -> String {
    let nested = deep_abs("y + abs(x) + regexp_count(hay, pat)");
    let other = deep_abs("x + regexp_count(concat(hay, CAST(x AS VARCHAR)), pat)");
    let other = if catch_second_error {
        format!("TRY({other})")
    } else {
        other
    };
    format!(
        "SELECT transform(xs, x -> transform(ys, y -> TRY({nested}))) AS nested,
                transform(xs, x -> {other}) AS other
         FROM (VALUES
            (ARRAY[BIGINT '2', 4], ARRAY[BIGINT '1', 3], 'ababa', 'a'),
            (ARRAY[BIGINT '7'], ARRAY[BIGINT '5', 6], 'aa', '[a'),
            (ARRAY[BIGINT '3', 10], ARRAY[BIGINT '2'], 'z', CAST(NULL AS VARCHAR)),
            (ARRAY[BIGINT '8'], ARRAY[BIGINT '6'], 'z', 'q')
         ) AS t(xs, ys, hay, pat)"
    )
}

fn compile_project(catch_second_error: bool) -> (Arc<LocalProgram>, ProgramRootRef) {
    let sql = project_sql(catch_second_error);
    let source = novarocks_sql_testkit::try_sql_source_with_declared_fields(&sql, &[]).unwrap();
    let functions = novarocks_sql_testkit::installed_builtin_owner_catalogue();
    let programs: Vec<_> = compiler_results(&source, &functions)
        .into_values()
        .map(|program| Arc::new(program.unwrap()))
        .collect();
    let mut projects = programs.iter().flat_map(|program| {
        program
            .graph()
            .nodes()
            .iter()
            .filter_map(move |node| match node.kind() {
                ProgramNodeKind::Project { exprs, .. } => {
                    let uses_mixed_controls = exprs.iter().any(|site| {
                        let unit = program.unit(site.unit).unwrap();
                        unit.control_flow().uses().iter().any(|(id, occurrence)| {
                            unit.root_of_use(*id) == Some(site.root)
                                && matches!(occurrence.control, ControlShape::OrderedRegexp)
                        })
                    });
                    uses_mixed_controls.then_some((program, exprs.as_slice()))
                }
                _ => None,
            })
    });
    let (program, project) = projects.next().expect("authored mixed Project");
    assert!(
        projects.next().is_none(),
        "one Project runs the two authored roots"
    );
    assert!(
        program
            .graph()
            .nodes()
            .iter()
            .any(|node| matches!(node.kind(), ProgramNodeKind::Values { .. })),
        "the Project fragment owns its Values source"
    );

    let [first, second] = project else {
        panic!("the mixed Project must process exactly two roots");
    };
    for (site, expected_lambdas) in [(first, 2), (second, 1)] {
        let unit = program.unit(site.unit).unwrap();
        let flow = unit.control_flow();
        let root = unit.root(site.root).unwrap();
        let mut pending = vec![(root.use_id, 1)];
        let mut max_depth = 0;
        let mut lambdas = 0;
        let mut regexps = 0;
        let mut selected_reuse = false;
        while let Some((id, depth)) = pending.pop() {
            let occurrence = &flow.uses()[&id];
            max_depth = max_depth.max(depth);
            lambdas += usize::from(matches!(
                occurrence.control,
                ControlShape::HigherOrder { .. }
            ));
            regexps += usize::from(matches!(occurrence.control, ControlShape::OrderedRegexp));
            selected_reuse |= unit.reuse_scope(id).is_some();
            pending.extend(occurrence.arguments.iter().map(|&child| (child, depth + 1)));
        }
        assert!(
            max_depth > WRAPPER_DEPTH,
            "actual Project root depth is {max_depth}"
        );
        assert_eq!((lambdas, regexps), (expected_lambdas, 1));
        if expected_lambdas == 2 {
            assert!(
                selected_reuse,
                "the nested body must enter lexical selected reuse"
            );
        }
    }
    let error_site = *second;
    (Arc::clone(program), error_site)
}

fn run(program: Arc<LocalProgram>) -> (ExecutionResult<Vec<Chunk>>, Account, Arc<MemoryAuthority>) {
    let runtime = test_execution_runtime();
    let authority = Arc::clone(runtime.memory_authority());
    authority.install_delivery_metadata_budget().unwrap();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 << 20).unwrap())
        .unwrap();
    let query_id = QueryId::new(36, 303);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::try_new(execution, Arc::clone(&authority), work.clone()).unwrap();
    let process = MemTracker::new_root("mixed Project process fixture");
    let tracker = MemTracker::new_observation_query("mixed Project query fixture", &process);
    let state = Arc::new(
        RuntimeState::for_local_execution(
            None,
            None,
            Some(query_id),
            None,
            None,
            Some(tracker),
            Some(Arc::clone(&runtime)),
        )
        .with_query_memory(Some(binding)),
    );
    let output = ResultSinkBuffer::new();
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    let result = prepare_compiled_program_pipeline_execution(
        program,
        Duration::from_millis(10),
        Box::new(ResultSinkFactory::new(output.clone())),
        ExchangeBindings::default(),
        None,
        dop,
        state,
        Arc::new(NoopTaskEventSink),
    )
    .and_then(|prepared| prepared.start().join());
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    (result.map(|()| output.take_chunks()), work, authority)
}

fn assert_work_retired(work: Account, authority: Arc<MemoryAuthority>) {
    assert!(work.work_peak_committed_bytes().unwrap() > 0);
    let receipt = work.retire_after_owner_exit().unwrap();
    assert_eq!(receipt.transferred_payload, 0);
    assert!(work.is_retired());
    assert_eq!(work.work_committed_bytes(), Some(0));
    assert!(
        authority
            .maintain(authority.maintenance_scan_bound().unwrap())
            .complete
    );
}

fn int_list(array: &ListArray, row: usize) -> Vec<Option<i64>> {
    assert!(!array.is_null(row));
    array
        .value(row)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn c6_project_runs_two_deep_mixed_roots_on_one_batch() {
    let (program, _) = compile_project(true);
    let (batches, work, authority) = run(program);
    let batches = batches.unwrap();
    let [chunk] = batches.as_slice() else {
        panic!("the two Project roots must produce one real output batch");
    };
    let batch = chunk.record_batch();
    assert_eq!((batch.num_rows(), batch.num_columns()), (4, 2));

    let nested = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let other = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let expected_nested = [
        vec![vec![Some(6), Some(8)], vec![Some(8), Some(10)]],
        vec![vec![None, None]],
        vec![vec![None], vec![None]],
        vec![vec![Some(14)]],
    ];
    let expected_other = [
        vec![Some(5), Some(7)],
        vec![None],
        vec![None, None],
        vec![Some(8)],
    ];
    for (row, (expected_nested, expected_other)) in
        expected_nested.into_iter().zip(expected_other).enumerate()
    {
        assert!(!nested.is_null(row));
        let values = nested.value(row);
        let values = values.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(
            (0..values.len())
                .map(|element| int_list(values, element))
                .collect::<Vec<_>>(),
            expected_nested,
        );
        assert_eq!(int_list(other, row), expected_other);
    }

    drop(batches);
    assert_work_retired(work, authority);

    let (program, site) = compile_project(false);
    let (failure, work, authority) = run(program);
    let failure = failure.expect_err("the required second root has one malformed regexp row");
    let ExecutionFailureCause::RequiredRow(error) = failure.cause() else {
        panic!("expected the original required row error, got {failure:?}");
    };
    assert_eq!(error.root(), site.root);
    assert_eq!(error.batch_row(), 1);
    assert_eq!(error.error().selected_ordinal(), 1);
    assert_eq!(
        error.error().reason(),
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
    );
    assert_eq!(
        error.error().message(),
        "unterminated regexp character class"
    );
    drop(failure);
    assert_work_retired(work, authority);
}
