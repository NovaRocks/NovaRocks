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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0218."
)]

//! Verify physical ownership of selected JSON and membership backing.
#[path = "support/shift_runtime_funding.rs"]
mod support;

use arrow::{
    array::{Array, ArrayRef, BooleanArray, LargeBinaryArray, StringArray, StringViewArray},
    datatypes::{DataType, Field},
};
use novarocks_execution::runtime::{
    mem_tracker::{process_mem_tracker, query_tracker_label},
    query_memory::QueryMemoryBinding,
    scalar_memory::test_support::{RuntimeScalarFrameForTest, RuntimeScalarWrapperForTest},
    task::ExecutionFailureCause,
};
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, KernelFailure, Selection,
    json_value::{Kind, Node},
};
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, QueryContext,
};
use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
use std::sync::{Arc, Mutex};
use support::{batch_for_arguments, pooled_runtime_for_names, program_for_arguments, site, task};

static JSON_TEST_OWNER: Mutex<()> = Mutex::new(());

fn binding(query: i64) -> (Arc<LocalMemoryManager>, QueryMemoryBinding) {
    binding_with_limit(query, 12 << 20)
}

fn binding_with_limit(query: i64, limit: u64) -> (Arc<LocalMemoryManager>, QueryMemoryBinding) {
    let manager = Arc::new(LocalMemoryManager::for_worker(16 << 20, 4 << 20, 12 << 20).unwrap());
    let execution = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(37, query),
        novarocks_execution_types::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    let context = manager
        .open_query(ExternalRef::new(37, query as u64), Some(limit))
        .unwrap();
    let scope = context
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_scope(execution, &manager, scope).unwrap();
    (manager, binding)
}

#[test]
fn native_json_task_keeps_original_tracker_until_last_backing_alias_on_another_thread() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let (memory, binding) = binding(309);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["json_parse"]);
    let program = program_for_arguments(
        "json_parse",
        &[FunctionValueType::new(DataType::Utf8, true)],
        &["json_parse"],
        &binding,
    );
    let query = binding.execution().query_id();
    let label = query_tracker_label(query.high(), query.low());
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program.clone(),
        site(&program),
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let tracker = process_mem_tracker()
        .children()
        .into_iter()
        .find(|tracker| tracker.label() == label)
        .expect("the original task created this query tracker");
    let input = batch_for_arguments(
        &program,
        vec![Arc::new(StringArray::from(vec![
            Some("null"),
            None,
            Some("[1,2]"),
        ]))],
    );
    let output = frame.evaluate(&input).unwrap();
    let json = output.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
    assert!(matches!(
        Node::from_root(json.value(0)).unwrap().kind().unwrap(),
        Kind::Null
    ));
    assert!(json.is_null(1));
    assert!(matches!(
        Node::from_root(json.value(2)).unwrap().kind().unwrap(),
        Kind::Array(_)
    ));

    let mut aliases = [
        json.values().clone(),
        json.offsets().inner().inner().clone(),
        json.nulls().unwrap().buffer().clone(),
    ]
    .into_iter();
    let last = aliases.next().unwrap();
    drop(output);
    drop(input);
    drop(frame);
    drop(program);
    drop(runtime);
    let retained = tracker.current();
    assert!(
        retained > 0,
        "the task has exited and backing is still live"
    );

    for alias in aliases {
        drop(alias);
        assert_eq!(tracker.current(), retained);
    }
    let shared = last.clone();
    drop(last);
    assert_eq!(tracker.current(), retained);
    std::thread::spawn(move || drop(shared)).join().unwrap();
    assert_eq!(tracker.current(), 0);
}

#[test]
fn json_value_task_publishes_typed_parse_data_and_requires_an_allocation_host() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let (memory, binding) = binding(311);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["json_parse"]);
    let program = program_for_arguments(
        "json_parse",
        &[FunctionValueType::new(DataType::Utf8, true)],
        &["json_parse"],
        &binding,
    );
    let input = batch_for_arguments(
        &program,
        vec![Arc::new(StringArray::from(vec!["1", "{]", "2"]))],
    );
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program.clone(),
        site(&program),
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let failure = frame.evaluate(&input).unwrap_err();
    let ExecutionFailureCause::RequiredRow(row) = failure.cause() else {
        panic!("expected original typed parse failure: {failure:?}");
    };
    assert_eq!(row.batch_row(), 1);
    assert!(matches!(row.error().reason(), DataFailureReason::Domain(_)));
    assert_eq!(row.error().message(), "Invalid JSON input");

    let mut unbound = RuntimeScalarFrameForTest::try_new(
        program.clone(),
        site(&program),
        runtime,
        task(&binding),
        Some(binding),
    )
    .unwrap();
    assert!(matches!(
        unbound.evaluate(&input).unwrap_err().cause(),
        ExecutionFailureCause::Kernel(KernelFailure::InvalidProgram(_))
    ));
    assert!(matches!(
        unbound.evaluate(&input).unwrap_err().cause(),
        ExecutionFailureCause::Kernel(KernelFailure::InstanceFailed)
    ));
}

fn publish_driver_step<T>(binding: &QueryMemoryBinding, body: impl FnOnce() -> T) -> T {
    let output = binding.run_attributed(body).unwrap();
    binding.check_publication().unwrap();
    output
}

fn close_original_task(binding: QueryMemoryBinding) -> QueryContext {
    let query = binding.memory_scope().unwrap().query().clone();
    let retained = query.accounted_bytes();
    assert!(retained > 0);
    assert_eq!(query.pool().residual_bytes(), 0);
    drop(binding);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().residual_bytes(), retained);
    query
}

#[test]
fn selected_json_text_releases_each_ordinary_backing() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    for reversed in [false, true] {
        let (memory, binding) = binding(401);
        let names = ["json_parse", "json_format"];
        let (runtime, _pump) = pooled_runtime_for_names(memory, &names);
        let parse = program_for_arguments(
            "json_parse",
            &[FunctionValueType::new(DataType::Utf8, true)],
            &names,
            &binding,
        );
        let input = batch_for_arguments(
            &parse,
            vec![Arc::new(StringArray::from(
                (0..4096)
                    .map(|row| (row % 3 != 0).then_some("{\"funded_payload\": null}"))
                    .collect::<Vec<_>>(),
            ))],
        );
        let mut parser = RuntimeScalarFrameForTest::try_new_with_allocation_host(
            parse.clone(),
            site(&parse),
            runtime.clone(),
            task(&binding),
            Some(binding.clone()),
        )
        .unwrap();
        let json = parser.evaluate(&input).unwrap();
        let json_type = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap();
        let format = program_for_arguments("json_format", &[json_type], &names, &binding);
        let format_input = batch_for_arguments(&format, vec![json]);
        let mut formatter = RuntimeScalarFrameForTest::try_new_with_allocation_host(
            format.clone(),
            site(&format),
            runtime.clone(),
            task(&binding),
            Some(binding.clone()),
        )
        .unwrap();
        let output = publish_driver_step(&binding, || formatter.evaluate(&format_input).unwrap());
        assert_eq!(output.data_type(), &DataType::Utf8View);
        let strings = output.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(strings.len(), 4096);
        for row in 0..strings.len() {
            if row % 3 == 0 {
                assert!(strings.is_null(row));
            } else {
                assert!(matches!(
                    strings.value(row),
                    "{\"funded_payload\":null}" | "{\"funded_payload\": null}"
                ));
            }
        }
        assert!(!strings.data_buffers().is_empty());
        let mut aliases = strings.data_buffers().to_vec();
        aliases.extend([
            strings.views().inner().clone(),
            strings.nulls().unwrap().buffer().clone(),
        ]);
        assert!(aliases.iter().all(|buffer| buffer.len() >= 512));
        for (index, buffer) in aliases.iter().enumerate() {
            assert!(
                aliases[..index]
                    .iter()
                    .all(|prior| prior.data_ptr() != buffer.data_ptr())
            );
        }
        drop(output);
        drop(formatter);
        drop(format_input);
        drop(format);
        drop(parser);
        drop(input);
        drop(parse);
        runtime.shutdown_driver_execution().unwrap();
        drop(runtime);
        let query = close_original_task(binding);
        let pool = query.pool();
        let visible_bytes = aliases.iter().map(|alias| alias.len() as i64).sum::<i64>();
        let retained = pool.residual_bytes();
        assert!(retained >= visible_bytes);
        let duplicate = aliases.clone();
        drop(duplicate);
        assert_eq!(pool.residual_bytes(), retained);
        if reversed {
            aliases.reverse();
        }
        let mut live_bytes = visible_bytes;
        for alias in aliases {
            let before = pool.residual_bytes();
            let bytes = alias.len() as i64;
            std::thread::spawn(move || drop(alias)).join().unwrap();
            live_bytes -= bytes;
            let after = pool.residual_bytes();
            assert!(before - after >= bytes);
            assert!(after >= live_bytes);
        }
        assert_eq!(pool.residual_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
    }
}

fn compile_json_path_root(
    sql: &str,
    fields: &[Field],
    function: &str,
) -> (Arc<LocalProgram>, ProgramRootRef) {
    use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
    use novarocks_sql_testkit::sql_source_with_declared_fields;
    use novarocks_test_compile_to_execute::{
        compiler_results::compiler_results_with_declared_read_fields, programs::compiled_roots,
    };

    let source = sql_source_with_declared_fields(sql, fields);
    compiler_results_with_declared_read_fields(
        &source,
        fields,
        &installed_builtin_owner_catalogue(),
    )
    .into_values()
    .map(Result::unwrap)
    .find_map(|program| {
        let site = compiled_roots(&program).find_map(|(site, unit, root)| {
            let call = unit.calls().get(&root.use_id)?.call_contract();
            (call.function_id().as_str() == function).then_some(site)
        })?;
        Some((Arc::new(program), site))
    })
    .expect("real SQL/JSON path program")
}

fn path_text_input(ty: &DataType, inputs: Vec<Option<&str>>) -> ArrayRef {
    match ty {
        DataType::Utf8 => Arc::new(StringArray::from(inputs)),
        DataType::Utf8View => Arc::new(StringViewArray::from(inputs)),
        other => panic!("unexpected argument carrier {other:?}"),
    }
}

#[test]
fn selected_json_path_keeps_the_original_work_through_the_last_output_alias() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let (memory, binding) = binding(411);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["__json_path_query"]);
    let (program, site) = compile_json_path_root(
        "SELECT JSON_QUERY(doc, 'lax $.payload' RETURNING JSON WITH UNCONDITIONAL ARRAY WRAPPER) FROM t",
        &[Field::new("doc", DataType::Utf8, true)],
        "builtin.scalar/__json_path_query/v1",
    );
    let schema = program.unit(site.unit).unwrap().scopes()[0]
        .schema()
        .clone();
    let document = format!(r#"{{"payload":"{}"}}"#, "y".repeat(1024));
    let inputs = vec![Some(document.as_str()); 24];
    let values = path_text_input(schema.field(0).data_type(), inputs);
    let input = arrow::record_batch::RecordBatch::try_new(schema, vec![values]).unwrap();
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program,
        site,
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let output = publish_driver_step(&binding, || frame.evaluate(&input).unwrap());
    let json = output.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
    assert_eq!(json.len(), 24);
    for value in json.iter() {
        let Kind::Array(items) = Node::from_root(value.unwrap()).unwrap().kind().unwrap() else {
            panic!("wrapper must preserve the JSON array");
        };
        assert_eq!(items.len(), 1);
    }
    let alias = json.values().clone();
    assert!(alias.len() >= 24 * 1024);
    drop(output);
    drop(frame);
    runtime.shutdown_driver_execution().unwrap();
    drop(runtime);
    let query = close_original_task(binding);
    assert!(query.pool().residual_bytes() >= alias.len() as i64);
    std::thread::spawn(move || drop(alias)).join().unwrap();
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn selected_json_path_merges_dynamic_defaults_before_task_memory_retires() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let (memory, binding) = binding(412);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["__json_path_value"]);
    let (program, site) = compile_json_path_root(
        "SELECT JSON_VALUE(doc, 'lax $.payload' DEFAULT fallback ON EMPTY) FROM t",
        &[
            Field::new("doc", DataType::Utf8, true),
            Field::new("fallback", DataType::Utf8, true),
        ],
        "builtin.scalar/__json_path_value/v1",
    );
    let schema = program.unit(site.unit).unwrap().scopes()[0]
        .schema()
        .clone();
    let payload = "x".repeat(1024);
    let fallback = "y".repeat(1024);
    let document = format!(r#"{{"payload":"{payload}"}}"#);
    let documents = (0..24)
        .map(|row| {
            Some(if row % 2 == 0 {
                document.as_str()
            } else {
                "{}"
            })
        })
        .collect();
    let input = arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![
            path_text_input(schema.field(0).data_type(), documents),
            path_text_input(
                schema.field(1).data_type(),
                vec![Some(fallback.as_str()); 24],
            ),
        ],
    )
    .unwrap();
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program,
        site,
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let output = publish_driver_step(&binding, || frame.evaluate(&input).unwrap());
    let values = output.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(values.len(), 24);
    for (row, value) in values.iter().enumerate() {
        let expected = if row % 2 == 0 {
            payload.as_str()
        } else {
            fallback.as_str()
        };
        assert_eq!(value, Some(expected));
    }
    let aliases = values.data_buffers().to_vec();
    assert!(!aliases.is_empty());
    drop(output);
    drop(frame);
    runtime.shutdown_driver_execution().unwrap();
    drop(runtime);
    let query = close_original_task(binding);
    assert!(query.pool().residual_bytes() >= 1024);
    std::thread::spawn(move || drop(aliases)).join().unwrap();
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn selected_json_parse_keeps_sparse_data_rows_and_the_shared_diagnostic_backing() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let (memory, binding) = binding(402);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["json_parse"]);
    let program = program_for_arguments(
        "json_parse",
        &[FunctionValueType::new(DataType::Utf8, true)],
        &["json_parse"],
        &binding,
    );
    let mut wrapper = RuntimeScalarWrapperForTest::try_new_with_allocation_host(
        &program,
        site(&program),
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let input = Arc::new(StringArray::from(vec!["{]"])) as arrow::array::ArrayRef;
    let arguments = [EvaluatedArgument::Scalar(&input)];
    let rows: Vec<_> = (0..128).map(|index| 2 * index).collect();
    let selected = publish_driver_step(&binding, || {
        wrapper
            .evaluate(Selection::try_sparse(256, &rows).unwrap(), &arguments)
            .unwrap()
    });
    let (selection, values, errors) = selected.into_parts();
    assert_eq!(selection.iter().collect::<Vec<_>>(), rows);
    assert_eq!(values.null_count(), rows.len());
    assert_eq!(errors.len(), rows.len());
    for (ordinal, error) in errors.iter().enumerate() {
        assert_eq!(error.selected_ordinal(), ordinal);
        assert_eq!(error.message(), "Invalid JSON input");
        assert!(matches!(error.reason(), DataFailureReason::Domain(_)));
    }
    let errors = Arc::new(errors);
    let alias = errors.clone();
    assert_eq!(alias[0].message().as_ptr(), errors[0].message().as_ptr());
    drop(errors);
    drop(values);
    drop(wrapper);
    drop(program);
    runtime.shutdown_driver_execution().unwrap();
    drop(runtime);
    let query = close_original_task(binding);
    let diagnostic_backing = std::mem::size_of::<novarocks_functions::RowDataError>() * rows.len();
    assert!(query.pool().residual_bytes() >= diagnostic_backing as i64);
    std::thread::spawn(move || {
        assert_eq!(alias[127].selected_ordinal(), 127);
        assert_eq!(alias[127].message(), "Invalid JSON input");
    })
    .join()
    .unwrap();
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn nonterminal_json_wildcard_refunds_temporary_backing_and_preserves_a_reported_limit() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _allocator = novarocks_server_application::memory_observation::snapshot();

    const LOW_LIMIT: u64 = 64 << 10;
    const HIGH_LIMIT: u64 = 12 << 20;
    let (program, site) = compile_json_path_root(
        "SELECT JSON_EXISTS(doc, 'strict $[*].x' ERROR ON ERROR) FROM t",
        &[Field::new("doc", DataType::Utf8, false)],
        "builtin.scalar/__json_path_exists/v1",
    );
    let schema = program.unit(site.unit).unwrap().scopes()[0]
        .schema()
        .clone();
    let items = vec![r#"{"x":1}"#; 16_384];
    let document = format!("[{}]", items.join(","));
    let input = arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![path_text_input(
            schema.field(0).data_type(),
            vec![Some(&document)],
        )],
    )
    .unwrap();
    let warm = arrow::record_batch::RecordBatch::try_new(
        input.schema(),
        vec![path_text_input(
            input.schema().field(0).data_type(),
            vec![Some(r#"[{"x":1}]"#)],
        )],
    )
    .unwrap();

    for limit in [HIGH_LIMIT, LOW_LIMIT] {
        let (memory, binding) = binding_with_limit(413, limit);
        let (runtime, _pump) = pooled_runtime_for_names(memory, &["__json_path_exists"]);
        let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
            Arc::clone(&program),
            site,
            Arc::clone(&runtime),
            task(&binding),
            Some(binding.clone()),
        )
        .unwrap();
        // Warm persistent invocation state before measuring the full input.
        drop(publish_driver_step(&binding, || {
            frame.evaluate(&warm).unwrap()
        }));
        let scope = binding.memory_scope().unwrap();
        let baseline = scope.accounted_bytes();
        assert!(scope.peak_bytes() < LOW_LIMIT);
        let process_before = novarocks_server_application::memory_observation::snapshot();
        let output = binding
            .run_attributed(|| frame.evaluate(&input))
            .unwrap()
            .unwrap();
        let process_after = novarocks_server_application::memory_observation::snapshot();
        assert!(
            process_after.allocated_total_bytes - process_before.allocated_total_bytes > LOW_LIMIT
        );
        let output = output.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(output.iter().collect::<Vec<_>>(), vec![Some(true)]);
        assert_eq!(scope.accounted_bytes(), baseline);

        let publication = binding.check_publication();
        if limit == HIGH_LIMIT {
            publication.unwrap();
        } else {
            use novarocks_execution_types::failure::FailureProjection;
            let refusal = publication.unwrap_err().failure_fact();
            let report = scope.check_limit().unwrap_err();
            let bytes = refusal.resource().unwrap();
            assert_eq!(report.limit_bytes, LOW_LIMIT);
            assert_eq!(bytes.limit, Some(report.limit_bytes));
            assert_eq!(bytes.committed, u64::try_from(report.allocated_bytes).ok());
            assert_eq!(bytes.requested, Some(report.delta_bytes));
            assert!(
                i128::from(report.allocated_bytes) + i128::from(report.delta_bytes)
                    > i128::from(LOW_LIMIT)
            );
            assert_eq!(
                binding.check_publication().unwrap_err().failure_fact(),
                refusal
            );
        }
        let query = scope.query().clone();
        drop(frame);
        drop(binding);
        runtime.shutdown_driver_execution().unwrap();
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(query.pool().accounted_bytes(), 0);
    }
}

#[test]
fn runtime_in_releases_dynamic_candidate_batches_before_requesting_the_next() {
    use arrow::{array::Int64Array, record_batch::RecordBatch};
    use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
    use novarocks_sql_testkit::signed_inlist_source;
    use novarocks_test_compile_to_execute::programs::compiled_signed_inlist_root;

    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _allocator = novarocks_server_application::memory_observation::snapshot();
    const ROWS: usize = 256;
    const CANDIDATES: usize = 512;
    let candidates = (1..=CANDIDATES)
        .map(|offset| format!("k + BIGINT '{offset}'"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("SELECT k IN ({candidates}) FROM t0");
    let (program, site) = compiled_signed_inlist_root(
        &signed_inlist_source(&sql, DataType::Int64),
        &installed_builtin_owner_catalogue(),
    );
    let unit = program.unit(site.unit).unwrap();
    let root = unit.root(site.root).unwrap();
    let schema = unit.scope(root.scope).unwrap().schema().clone();
    let input = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from_iter_values(0..ROWS as i64))],
    )
    .unwrap();
    let (memory, binding) = binding_with_limit(415, 512 << 10);
    let (runtime, _pump) = pooled_runtime_for_names(memory, &["__operator_add"]);
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program,
        site,
        Arc::clone(&runtime),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();

    let scope = binding.memory_scope().unwrap();
    let baseline = scope.accounted_bytes();
    let process_before = novarocks_server_application::memory_observation::snapshot();
    let output = binding
        .run_attributed(|| frame.evaluate(&input))
        .unwrap()
        .unwrap();
    let actual = output.as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(actual.len(), ROWS);
    assert!(actual.iter().all(|value| value == Some(false)));

    // Every candidate evaluates to a distinct BIGINT array with a real
    // backing above the allocator's attribution threshold. Retaining all
    // candidate batches would meet the reporting quantum and exceed the limit.
    let candidate_bytes = (ROWS * size_of::<i64>()) as u64;
    let peak = scope.peak_bytes();
    let process_after = novarocks_server_application::memory_observation::snapshot();
    assert!(
        process_after.allocated_total_bytes - process_before.allocated_total_bytes
            >= candidate_bytes
    );
    assert!(
        i128::from(peak) < i128::from(baseline) + i128::from(candidate_bytes) * CANDIDATES as i128
    );
    binding.check_publication().unwrap();
    drop(output);
    drop(frame);
    assert_eq!(scope.accounted_bytes(), baseline);
    runtime.shutdown_driver_execution().unwrap();
}

struct PlanControl;

impl novarocks_scalar_types::PureCompileControl for PlanControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}

fn static_path_package(
    sql: &str,
    execution: novarocks_execution_types::QueryExecutionId,
) -> (Vec<u8>, novarocks_execution_types::ExchangeTopology) {
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::task_execution::descriptor::{
        DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeTopology,
        RuntimeEndpoint,
    };
    use novarocks_execution_types::{ExchangeEdgeId, FragmentNodeId, TaskIdentity};
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_physical_plan::{Distribution, FragmentSink, NodeKind};
    use novarocks_plan_codec::physical_package_v2::encode_fragment_package;
    use novarocks_test_compile_to_execute::compiler_results::source_packages;
    use prost::Message;

    let source = novarocks_sql_testkit::sql_source(sql, DataType::Utf8);
    let candidate = source_packages(&source)
        .into_values()
        .find(|package| {
            let fragment = package.fragment();
            let expression = fragment.nodes().values().any(|node| {
                node.expressions.as_ref().is_some_and(|unit| {
                    unit.requests()
                        .values()
                        .any(|request| request.json_path.is_some())
                })
            });
            expression
                && matches!(fragment.sink(), FragmentSink::Stream { .. })
                && fragment.nodes().values().all(|node| {
                    !matches!(
                        node.kind,
                        NodeKind::ExchangeSource { .. } | NodeKind::Scan { .. }
                    )
                })
        })
        .expect("a locally computable original SQL fragment");
    let [cut] = candidate.cuts().outbound.as_ref() else {
        panic!("the original SQL fragment must have one output cut");
    };
    assert_eq!(cut.partitioning.source, Distribution::Singleton);
    let destination_node = FragmentNodeId::new(i32::try_from(cut.destination_node.get()).unwrap());
    let destination = ExchangeDestination::new(
        TaskIdentity::new(
            execution,
            StageId::new(2).unwrap(),
            TaskId::new(2).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        UniqueId::new(1, 3),
        RuntimeEndpoint::new("127.0.0.1", 1).unwrap(),
        destination_node,
    );
    let edge = ExchangeEdge::try_new(
        ExchangeEdgeId::new(1).unwrap(),
        destination_node,
        DataStreamPartitionType::Unpartitioned,
        vec![destination],
        0,
        std::num::NonZeroU32::MIN,
    )
    .unwrap();
    let topology = ExchangeTopology::try_new(vec![edge], vec![]).unwrap();
    let bytes = encode_fragment_package(&candidate, &PlanControl)
        .unwrap()
        .encode_to_vec();
    (bytes, topology)
}

fn observe_preparation(
    binding: &QueryMemoryBinding,
    memory: Arc<novarocks_memory::LocalMemoryManager>,
    package: Vec<u8>,
    topology: novarocks_execution_types::ExchangeTopology,
    runtime: Arc<novarocks_execution::runtime::execution_runtime::ExecutionRuntime>,
) -> novarocks_native_adapter::worker_task_execution::NativePreparationMemoryObservation {
    use novarocks_native_adapter::worker_task_execution::{
        CompiledPackageInterpreter, observe_original_native_preparation,
    };
    use novarocks_plan_codec::{
        physical_package_v2::test_support::decode_limits,
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    let control = PlanControl;
    let providers =
        novarocks_connector_api::PureProviderProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            &control,
        )
        .unwrap();
    let compiler = Arc::new(CompiledPackageInterpreter::new(
        FragmentDecodeResourceModel::try_new(&control).unwrap(),
        decode_limits(),
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        Arc::new(providers),
    ));
    observe_original_native_preparation(binding, memory, runtime, compiler, package, topology)
}

#[test]
fn static_json_regex_is_charged_to_the_task_until_the_last_program_alias_exits() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _allocator = novarocks_server_application::memory_observation::snapshot();
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    let manager = Arc::new(LocalMemoryManager::for_worker(64 << 20, 0, 12 << 20).unwrap());
    let query = manager
        .open_query(ExternalRef::new(414, 415), None)
        .unwrap();
    let owner = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let execution = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(414, 415),
        novarocks_execution_types::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    let binding = QueryMemoryBinding::for_worker_scope(execution, &manager, owner).unwrap();
    let pattern = "a".repeat(1024);
    let sql = format!(
        r#"SELECT JSON_EXISTS(doc, 'strict $.x ? (@ like_regex "^{pattern}$")' ERROR ON ERROR)
        FROM (VALUES ('{{"x":"a"}}'), ('{{"x":"b"}}')) AS t(doc)"#
    );
    let (package, topology) = static_path_package(&sql, binding.execution());
    let (runtime, _pump) = pooled_runtime_for_names(manager.clone(), &["__json_path_exists"]);
    let result = observe_preparation(
        &binding,
        manager.clone(),
        package,
        topology,
        Arc::clone(&runtime),
    );
    assert!(result.installed);
    assert!(result.refusal.is_none());
    let program = result
        .program
        .expect("the original operator's published compiled program");
    let pool = manager.pool().unwrap();
    let regex_storage = (pattern.len() * size_of::<char>()) as i64;
    assert!(result.accounted_at_return >= regex_storage);
    assert!(pool.accounted_bytes() >= regex_storage);
    let site = novarocks_test_compile_to_execute::programs::compiled_roots(&program)
        .find_map(|(site, unit, root)| {
            (unit
                .calls()
                .get(&root.use_id)?
                .call_contract()
                .function_id()
                .as_str()
                == "builtin.scalar/__json_path_exists/v1")
                .then_some(site)
        })
        .expect("the actual installed path expression");
    let path_unit = Arc::clone(program.unit(site.unit).unwrap());
    let schema = path_unit.scopes()[0].schema().clone();
    let matches = format!(r#"{{"x":"{pattern}"}}"#);
    let input = arrow::record_batch::RecordBatch::try_new(
        schema.clone(),
        vec![path_text_input(
            schema.field(0).data_type(),
            vec![Some(&matches), Some(r#"{"x":"b"}"#)],
        )],
    )
    .unwrap();
    let binding = binding.for_task(1).unwrap();
    let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
        program.clone(),
        site,
        runtime.clone(),
        task(&binding),
        Some(binding.clone()),
    )
    .unwrap();
    let output = publish_driver_step(&binding, || frame.evaluate(&input).unwrap());
    assert_eq!(
        output
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(true), Some(false)]
    );
    drop(output);
    drop(frame);
    drop(input);
    drop(schema);
    runtime.shutdown_driver_execution().unwrap();
    let alias = Arc::clone(&program);
    drop(program);
    drop(binding);
    assert_eq!(query.accounted_bytes(), 0);
    assert!(pool.residual_bytes() >= regex_storage);
    std::thread::spawn(move || drop(alias)).join().unwrap();
    // The expression unit retains the compiled path and regex after the
    // entire program and all other compiled operators have been destroyed.
    assert!(pool.residual_bytes() >= regex_storage);
    std::thread::spawn(move || drop(path_unit)).join().unwrap();
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
}
