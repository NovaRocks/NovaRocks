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

//! Deep and wide SQL text, from planning through the package codec to values.

use crate::{
    fixtures::{compile_sql_package_roundtrip, product_functions},
    programs::{batch, producer_root},
};
use arrow::{
    array::{Array, ArrayRef, BooleanArray, Int64Array},
    datatypes::{DataType, Field},
    record_batch::RecordBatch,
};
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationInput, testkit::PassThroughCallHost,
};
use novarocks_functions::{
    DataFailureReason, ScalarInvocationActivation, ScalarInvocationScope, Selection,
};
use novarocks_local_program::{LocalProgram, ProgramRootRef};
use novarocks_sql_testkit::{packages::Control, sql_source_with_declared_fields_in};
use std::sync::Arc;

/// Evaluate one projected root and list each row error by its row.
pub(super) fn evaluate_root(
    program: &LocalProgram,
    site: ProgramRootRef,
    input: &RecordBatch,
) -> (ArrayRef, Vec<(usize, DataFailureReason)>) {
    let rows = Selection::all(input.num_rows());
    let output = CompiledExpressionInstance::try_new(
        Arc::clone(program.unit(site.unit).unwrap()),
        site.root,
        &Control,
    )
    .unwrap()
    .evaluate(
        EvaluationInput::Batch {
            batch: input,
            source: None,
        },
        ScalarInvocationScope::new(rows, rows),
        ScalarInvocationActivation::Activated,
        &Control,
        &mut PassThroughCallHost,
    )
    .unwrap();
    let errors = output
        .errors()
        .iter()
        .map(|error| (error.selected_ordinal(), error.reason()))
        .collect();
    (output.values().clone(), errors)
}

/// Evaluate `expression` over the nullable BIGINT column `k`.
fn evaluate(
    expression: &str,
    input: Vec<Option<i64>>,
) -> (ArrayRef, Vec<(usize, DataFailureReason)>) {
    let fields = [Field::new("k", DataType::Int64, true)];
    let source = sql_source_with_declared_fields_in(
        product_functions(),
        &format!("SELECT {expression} AS result FROM fixture.source"),
        &fields,
    );
    let programs = compile_sql_package_roundtrip(&source, &fields, |_| {});
    let (program, site) = producer_root(&programs);
    let input = batch(&program, site, Arc::new(Int64Array::from(input)));
    evaluate_root(&program, site, &input)
}

#[test]
fn a_thousand_additions_keep_values_nulls_and_overflow() {
    const TERMS: usize = 1_000;
    let (values, errors) = evaluate(
        &format!("k{}", " + 1".repeat(TERMS)),
        vec![Some(5), None, Some(i64::MAX - 1_000), Some(i64::MAX - 999)],
    );
    let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.iter().take(3).collect::<Vec<_>>(),
        [Some(1_005), None, Some(i64::MAX)]
    );
    assert_eq!(errors, [(3, DataFailureReason::NumericOutOfRange)]);
}

#[test]
fn an_error_and_a_null_below_two_thousand_calls_reach_the_root() {
    const CALLS: usize = 2_000;
    let (values, errors) = evaluate(
        &format!("{}10 / k{}", "abs(".repeat(CALLS), ")".repeat(CALLS)),
        vec![Some(-5), None, Some(0), Some(3)],
    );
    let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        [values.value(0), values.value(3)],
        [2, 3],
        "integer division truncates before abs"
    );
    assert!(values.iter().nth(1).unwrap().is_none());
    assert_eq!(errors, [(2, DataFailureReason::DivisionByZero)]);
}

#[test]
fn eleven_thousand_disjuncts_keep_three_valued_results() {
    // Every multiple of three below 33,000 is listed.
    let terms = (0..11_000)
        .map(|term| format!("k = {}", term * 3))
        .collect::<Vec<_>>()
        .join(" OR ");
    let (values, errors) = evaluate(
        &terms,
        vec![Some(0), Some(1), Some(32_997), Some(33_000), None],
    );
    assert!(errors.is_empty());
    assert_eq!(
        values.to_data(),
        BooleanArray::from(vec![Some(true), Some(false), Some(true), Some(false), None]).to_data()
    );
}
