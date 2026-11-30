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

//! Verify physical ownership and the original Task's funding for selected JSON.
#[path = "support/shift_runtime_funding.rs"]
mod support;

use arrow::{
    array::{Array, LargeBinaryArray, StringArray, StringViewArray},
    datatypes::DataType,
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
use novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES;
use novarocks_memory::{AccountKind, AuthorityConfig, ExternalRef, MemoryAuthority, TopUpPolicy};
use novarocks_type_contract::{FunctionValueType, ValueLogicalType};
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
};
use support::{batch_for_arguments, program_for_arguments, runtime_for_names, site, task};

static JSON_TEST_OWNER: Mutex<()> = Mutex::new(());

fn binding(query: i64) -> QueryMemoryBinding {
    binding_with_work_limit(query, false)
}

fn binding_with_work_limit(query: i64, governed: bool) -> QueryMemoryBinding {
    let bytes = 16u64 << 20;
    let mut cfg = AuthorityConfig::new(bytes, bytes * 3 / 4, bytes / 4);
    cfg.max_accounts = 8;
    cfg.max_active_owners = 16;
    cfg.metadata_budget_bytes = 1 << 20;
    cfg.top_up = TopUpPolicy::uniform(1);
    let authority = Arc::new(MemoryAuthority::new(cfg).unwrap());
    let account = if governed {
        authority.create_governed_work(ExternalRef::NONE, NonZeroU64::new(bytes * 3 / 4).unwrap())
    } else {
        authority.create_account(AccountKind::Work, ExternalRef::NONE)
    }
    .unwrap();
    let execution = novarocks_types::identity::QueryExecutionId::new(
        novarocks_types::QueryId::new(37, query),
        novarocks_types::identity::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    QueryMemoryBinding::try_new(execution, authority, account).unwrap()
}

#[test]
fn native_json_task_keeps_original_grant_until_last_backing_alias_on_another_thread() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let binding = binding(309);
    let runtime = runtime_for_names(&binding, &["json_parse"]);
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
fn native_json_task_publishes_typed_parse_data_and_requires_an_allocation_host() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let binding = binding(311);
    let runtime = runtime_for_names(&binding, &["json_parse"]);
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

fn query_and_residual_tagged_bytes() -> i128 {
    let sample = novarocks_server_application::memory_observation::attribution_snapshot();
    sample.classified[0].tagged_bytes + sample.classified[1].tagged_bytes
}

#[test]
fn selected_json_text_releases_each_view_backing_under_the_original_funding() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    for reversed in [false, true] {
        let binding = binding_with_work_limit(401, true);
        let names = ["json_parse", "json_format"];
        let runtime = runtime_for_names(&binding, &names);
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
                    .map(|row| (row % 3 != 0).then_some("{\"external_key\": null}"))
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
        let strings = output.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(strings.len(), 4096);
        for row in 0..strings.len() {
            if row % 3 == 0 {
                assert!(strings.is_null(row));
            } else {
                assert!(matches!(
                    strings.value(row),
                    "{\"external_key\":null}" | "{\"external_key\": null}"
                ));
            }
        }
        assert!(!strings.data_buffers().is_empty());
        let mut aliases = strings.data_buffers().to_vec();
        aliases.push(strings.views().inner().clone());
        aliases.push(strings.nulls().unwrap().buffer().clone());
        drop(output);
        drop(formatter);
        drop(format_input);
        drop(format);
        drop(parser);
        drop(input);
        drop(parse);
        runtime.shutdown_driver_execution().unwrap();
        drop(runtime);
        let retained = query_and_residual_tagged_bytes();
        let visible_bytes = aliases.iter().map(|alias| alias.len() as u64).sum::<u64>();
        let before_retirement = binding.account().work_committed_bytes().unwrap();
        binding.account().retire_after_owner_exit().unwrap();
        let commitment = binding.account().work_committed_bytes().unwrap();
        assert!(commitment >= visible_bytes && commitment <= before_retirement);
        assert_eq!(query_and_residual_tagged_bytes(), retained);
        let duplicate = aliases.clone();
        drop(duplicate);
        assert_eq!(query_and_residual_tagged_bytes(), retained);
        assert_eq!(binding.account().work_committed_bytes(), Some(commitment));
        if reversed {
            aliases.reverse();
        }
        let mut live_bytes = visible_bytes;
        for alias in aliases {
            let before_free = query_and_residual_tagged_bytes();
            let before_commitment = binding.account().work_committed_bytes().unwrap();
            let bytes = alias.len() as u64;
            std::thread::spawn(move || drop(alias)).join().unwrap();
            let physical_drop = before_free - query_and_residual_tagged_bytes();
            if bytes >= ATTRIBUTION_THRESHOLD_BYTES as u64 {
                assert!(physical_drop >= i128::from(bytes));
            }
            live_bytes -= bytes;
            // Byte views share the original structural grant until the last
            // backing alias exits. Their backing releases can arrive earlier.
            let committed = binding.account().work_committed_bytes().unwrap();
            assert!(committed >= live_bytes && committed <= before_commitment);
        }
        assert_eq!(binding.account().work_committed_bytes(), Some(0));
    }
}

#[test]
fn selected_json_parse_keeps_sparse_data_rows_and_the_shared_diagnostic_backing() {
    let _isolated = JSON_TEST_OWNER
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let _ = novarocks_server_application::memory_observation::snapshot();
    let binding = binding_with_work_limit(402, true);
    let runtime = runtime_for_names(&binding, &["json_parse"]);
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
            .0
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
    let retained = query_and_residual_tagged_bytes();
    let before_retirement = binding.account().work_committed_bytes().unwrap();
    binding.account().retire_after_owner_exit().unwrap();
    assert_eq!(query_and_residual_tagged_bytes(), retained);
    let committed = binding.account().work_committed_bytes().unwrap();
    let diagnostic_backing = std::mem::size_of::<novarocks_functions::RowDataError>() * rows.len();
    assert!(committed >= diagnostic_backing as u64 && committed <= before_retirement);
    std::thread::spawn(move || {
        assert_eq!(alias[127].selected_ordinal(), 127);
        assert_eq!(alias[127].message(), "Invalid JSON input");
    })
    .join()
    .unwrap();
    assert!(retained - query_and_residual_tagged_bytes() >= i128::from(committed));
    assert_eq!(binding.account().work_committed_bytes(), Some(0));
}
