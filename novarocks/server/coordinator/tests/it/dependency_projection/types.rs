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

use super::{owner, stock};
use arrow::datatypes::DataType;
use novarocks_plan_codec::host_projection_v2::{AdmissionRefusal, ProjectionFailure};
use novarocks_plan_codec::physical_type_v2::{
    TypeCodecError, encode_borrowed_type_table_writer_sources_in,
    encode_borrowed_type_table_writer_sources_with_host_in,
};
use novarocks_plan_codec_testkit::Control;
use novarocks_plan_codec_testkit::types::{limits, value};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::statement_error::StatementError;
use novarocks_query_admission::AdmissionConfig;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType, ValueLogicalType,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn sql_dependency_type_host_abort_control_adapter_matches_full_original_emission() {
    let v = value();
    let values = [(u32::MAX, &v)];
    let fields = [];
    // Explicit finite fixture source envelope, not the actual retained total.
    // It includes Arrow Field/metadata backing omitted by the old inline-only invoice.
    let source = 64 * 1024;
    let control = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let original = encode_borrowed_type_table_writer_sources_in(
        &values,
        &fields,
        &[],
        source,
        limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    let owner = owner();
    let task = owner.test_query();
    let resources = owner.clone();
    let scope = task.statement.clone();
    let mut reservation = None;
    let mut callbacks = 0;
    let same = encode_borrowed_type_table_writer_sources_with_host_in(
        &values,
        &fields,
        &[],
        source,
        limits(),
        &mut |facts| -> Result<(), AdmissionRefusal<StatementError>> {
            callbacks += 1;
            stock(
                &mut reservation,
                &resources,
                &scope,
                facts.allocation_request_bytes_upper_bound,
            )
            .map_err(AdmissionRefusal::Host)
        },
        &mut work,
    )
    .unwrap();
    assert_eq!(same.as_wire(), original.as_wire());
    assert!(callbacks > 1);
    assert!(resources.results.snapshot().retained_bytes > 0);
    drop(same);
    drop(reservation);
    assert_eq!(resources.results.snapshot().retained_bytes, 0);
}
#[test]
fn sql_dependency_type_host_abort_borrows_the_actual_foreign_authority_cause_without_control() {
    let actual = owner();
    let foreign = owner();
    let task = actual.test_query();
    let cause = stock(&mut None, &foreign, &task.statement, 1).unwrap_err();
    assert_eq!(cause, StatementError::Conflict);
    let v = FunctionValueType::try_with_logical_type(
        DataType::Int64,
        false,
        ValueLogicalType::Physical,
    )
    .unwrap();
    let values = [(0, &v)];
    let source = std::mem::size_of_val(&values) + std::mem::size_of_val(&v);
    let control = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let calls = AtomicUsize::new(0);
    let error = encode_borrowed_type_table_writer_sources_with_host_in(
        &values,
        &[],
        &[],
        source,
        limits(),
        &mut |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(AdmissionRefusal::Host(&cause))
        },
        &mut work,
    )
    .err()
    .unwrap();
    assert!(matches!(error,ProjectionFailure::Host(error) if std::ptr::eq(error,&cause)));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(control.checkpoint_count(), 1);
    assert_eq!(actual.results.snapshot().retained_bytes, 0);
    assert_eq!(foreign.results.snapshot().retained_bytes, 0);
}
#[test]
fn sql_dependency_type_host_abort_every_actual_admission_rolls_back_and_has_no_tail() {
    let v = value();
    let values = [(0, &v)];
    // Explicit finite fixture source envelope, not the actual retained total.
    // It includes Arrow Field/metadata backing omitted by the old inline-only invoice.
    let source = 64 * 1024;
    let actual = owner();
    let resources = actual.clone();
    let task = actual.test_query();
    let scope = task.statement.clone();
    let foreign = owner();
    let count = AtomicUsize::new(0);
    let mut held = None;
    let control = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let success = encode_borrowed_type_table_writer_sources_with_host_in(
        &values,
        &[],
        &[],
        source,
        limits(),
        &mut |facts| -> Result<(), AdmissionRefusal<StatementError>> {
            count.fetch_add(1, Ordering::Relaxed);
            stock(
                &mut held,
                &resources,
                &scope,
                facts.allocation_request_bytes_upper_bound,
            )
            .map_err(AdmissionRefusal::Host)
        },
        &mut work,
    )
    .unwrap();
    drop(success);
    drop(held);
    for at in 1..=count.load(Ordering::Relaxed) {
        let mut seen = 0;
        let mut held = None;
        let control = Control::new(None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let error = encode_borrowed_type_table_writer_sources_with_host_in(
            &values,
            &[],
            &[],
            source,
            limits(),
            &mut |facts| -> Result<(), AdmissionRefusal<StatementError>> {
                seen += 1;
                if seen == at {
                    let cause = stock(&mut None, &foreign, &task.statement, 1).unwrap_err();
                    return Err(AdmissionRefusal::Host(cause));
                }
                stock(
                    &mut held,
                    &resources,
                    &scope,
                    facts.allocation_request_bytes_upper_bound,
                )
                .map_err(AdmissionRefusal::Host)
            },
            &mut work,
        )
        .err()
        .unwrap();
        assert!(matches!(
            error,
            ProjectionFailure::Host(StatementError::Conflict)
        ));
        assert_eq!(seen, at);
        drop(held);
        assert_eq!(resources.results.snapshot().retained_bytes, 0);
        assert_eq!(foreign.results.snapshot().retained_bytes, 0);
    }
}

#[test]
fn sql_dependency_type_host_abort_only_result_overflow_uses_control_projection_and_keeps_cause() {
    let actual = owner();
    let task = actual.test_query();
    let window = task.statement.results().preparation();
    let held = window.track_payload_bytes(u64::MAX).unwrap();
    let v = FunctionValueType::try_with_logical_type(
        DataType::Int64,
        false,
        ValueLogicalType::Physical,
    )
    .unwrap();
    let values = [(0, &v)];
    let source = std::mem::size_of_val(&values) + std::mem::size_of_val(&v);
    let control = Control::new(None);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut provenance = None;
    let error = encode_borrowed_type_table_writer_sources_with_host_in(
        &values,
        &[],
        &[],
        source,
        limits(),
        &mut |facts| -> Result<(), AdmissionRefusal<StatementError>> {
            let bytes = u64::try_from(facts.allocation_request_bytes_upper_bound).unwrap();
            assert!(bytes > 0);
            let cause = window.track_payload_bytes(bytes).unwrap_err();
            assert_eq!(
                cause,
                novarocks_query_results::ResultError::ArithmeticOverflow
            );
            provenance = Some(cause);
            Err(AdmissionRefusal::Control(
                CompileControlError::ResourceExhausted,
            ))
        },
        &mut work,
    )
    .err()
    .unwrap();
    assert!(matches!(
        error,
        ProjectionFailure::Codec(TypeCodecError::Control(
            CompileControlError::ResourceExhausted
        ))
    ));
    assert_eq!(
        provenance,
        Some(novarocks_query_results::ResultError::ArithmeticOverflow)
    );
    assert_eq!(window.retained_payload_bytes(), u64::MAX);
    drop(held);
    assert_eq!(window.retained_payload_bytes(), 0);
}
