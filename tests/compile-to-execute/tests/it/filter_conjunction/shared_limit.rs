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

//! The SQL owns the predicate. The drivers share a separate Limit downstream.

use std::{sync::Arc, time::Duration};

use crate::compiler_results::compiler_results_with_declared_read_fields;
use arrow::datatypes::{DataType, Field};
use novarocks_execution::exec::pipeline::driver::{DriverState, shared_limit_drivers_for_test};
use novarocks_expression::{StaticExprKind, testkit::HarnessControl};
use novarocks_failure_types::{FailureProjection, kernel_reason};
use novarocks_functions::{CastOperation, testkit::installed_bundles};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind, ProgramRootRef};
use novarocks_scalar_types::{CompilePhase, OperatorFunction, TrinoCastMode};
use novarocks_sql_testkit::sql_source_with_columns_in;

fn cast_filter() -> (Arc<LocalProgram>, ProgramNodeId) {
    let functions = installed_bundles(&[
        &novarocks_conversion_functions::ConversionFunctions,
        &novarocks_value_functions::ValueFunctions,
    ]);
    let source = sql_source_with_columns_in(
        functions.clone(),
        "SELECT raw FROM fixture.ndv_null_contract WHERE CAST(raw AS BIGINT) > 0",
        &[("raw", DataType::Utf8)],
    );
    let mut owner = None;
    for program in compiler_results_with_declared_read_fields(
        &source,
        &[Field::new("raw", DataType::Utf8, true)],
        &functions,
    )
    .into_values()
    {
        let program = Arc::new(program.unwrap());
        for node in program.graph().nodes() {
            let predicates: &[ProgramRootRef] = match node.kind() {
                ProgramNodeKind::Filter { predicates, .. } => predicates,
                ProgramNodeKind::Scan { residuals, .. } if !residuals.is_empty() => residuals,
                _ => continue,
            };
            let [predicate] = predicates else {
                panic!("the SQL retains exactly one predicate");
            };
            assert!(owner.replace((program.clone(), node.local_id())).is_none());
            assert_eq!(node.output_layout().slots().len(), 1);
            assert_cast_predicate(&program, *predicate);
        }
    }
    owner.expect("the SQL retains its compiled filter")
}

fn assert_cast_predicate(program: &LocalProgram, predicate: ProgramRootRef) {
    let unit = program.unit(predicate.unit).unwrap();
    let root = unit.root(predicate.root).unwrap();
    let uses = unit.control_flow().uses();
    let definitions = unit.definitions();
    // The comparison freezes the SQL right operand first: 0 < CAST(raw AS BIGINT).
    assert_eq!(
        unit.calls()[&root.use_id].call_contract().function_id(),
        &OperatorFunction::LessThan.function_id(),
    );
    let [zero, cast] = uses[&root.use_id].arguments.as_ref() else {
        panic!("ordered comparison requires two arguments");
    };
    let zero = definitions.node(uses[zero].definition).unwrap();
    assert_eq!(zero.data_type(), &DataType::Int64);
    // An integer literal may be folded or retain its widening coercion.
    let zero = match zero.kind() {
        StaticExprKind::PreparedCast {
            child,
            operation: CastOperation::Carrier,
            cast_mode: TrinoCastMode::Implicit,
        } => definitions.node(*child).unwrap(),
        _ => zero,
    };
    let StaticExprKind::Constant(value) = zero.kind() else {
        panic!("the left operand must be the original zero");
    };
    assert_eq!(
        value
            .signed_integer_observed(CompilePhase::Validate, &HarnessControl)
            .unwrap(),
        Some(0),
    );
    let conversion = definitions.node(uses[cast].definition).unwrap();
    assert_eq!(conversion.data_type(), &DataType::Int64);
    assert!(matches!(
        conversion.kind(),
        StaticExprKind::PreparedCast {
            operation: CastOperation::Carrier,
            cast_mode: TrinoCastMode::Explicit,
            ..
        }
    ));
    let [raw] = uses[cast].arguments.as_ref() else {
        panic!("the CAST has one source");
    };
    let input = unit.input(*raw).expect("CAST reads the raw column");
    assert_eq!(input.ordinal, 0);
    let field = unit.scope(input.scope).unwrap().schema().field(0);
    assert_eq!(field.data_type(), &DataType::Utf8);
    assert!(field.is_nullable());
}

#[test]
fn shared_limit_preserves_cast_errors_in_requested_batches() {
    let (program, node) = cast_filter();
    for sibling_exhausted in [false, true] {
        let mut drivers = shared_limit_drivers_for_test(
            program.clone(),
            node,
            vec!["1", "bad"],
            sibling_exhausted.then_some(7),
        );
        if sibling_exhausted {
            let sibling = drivers.sibling.as_mut().unwrap();
            assert_eq!(
                sibling.process(Duration::from_secs(1)),
                DriverState::Finished
            );
            assert_eq!(
                drivers.filtered.process(Duration::from_secs(1)),
                DriverState::Finished
            );
            assert_eq!(drivers.filtered_source_polls(), 0);
        } else {
            // The second row belongs to the same requested batch. The CAST
            // must fail before Limit can claim even the first row.
            match drivers.filtered.process(Duration::from_secs(1)) {
                DriverState::Failed(failure) => assert_eq!(
                    failure.failure_fact().reason(),
                    kernel_reason::INVALID_CAST_ARGUMENT,
                    "unexpected failure before evaluating the CAST: {failure}"
                ),
                other => panic!("requested batch must report its CAST error: {other:?}"),
            }
            assert_eq!(drivers.filtered_source_polls(), 1);
        }
    }
}

#[test]
fn shared_limit_retires_a_pulled_batch_before_the_first_cast() {
    let (program, node) = cast_filter();
    let mut drivers = shared_limit_drivers_for_test(program, node, vec!["bad"], Some(7));
    // One source step hands the original input to the edge. A zero slice
    // returns control before the transform can evaluate its predicate.
    assert_eq!(drivers.filtered.process(Duration::ZERO), DriverState::Ready);
    assert_eq!(drivers.filtered_source_polls(), 1);
    assert_eq!(
        drivers
            .sibling
            .as_mut()
            .unwrap()
            .process(Duration::from_secs(1)),
        DriverState::Finished
    );
    assert_eq!(
        drivers.filtered.process(Duration::from_secs(1)),
        DriverState::Finished
    );
    assert_eq!(drivers.filtered_source_polls(), 1);
}
