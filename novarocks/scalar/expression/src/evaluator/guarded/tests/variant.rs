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

use crate::test_catalogue::{Conversion, Legacy, Value, installed};
use crate::{
    EvaluationInput, ScopeLayouts,
    evaluator::CompiledExpressionInstance,
    testkit::{
        CountingAllocator, HarnessControl, PassThroughCallHost, constant_policy,
        expression_text::{TextColumn, TextContext, type_expression_text},
    },
};
use arrow::{
    array::{ArrayRef, BooleanArray, Int64Array, LargeBinaryArray},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use novarocks_expression_types::{RootOrdinal, ValueId};
use novarocks_functions::{
    AggregateStateAllocator, ScalarInvocationActivation, ScalarInvocationScope, Selection,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionValueType, SemanticParameters,
    ValueLogicalType,
};
use std::sync::Arc;

#[test]
fn variant_selected_subscript_uses_the_original_case_and_try_owners() {
    let columns = [
        TextColumn {
            name: "flag".into(),
            value: ValueId::new(0),
            value_type: FunctionValueType::new(DataType::Boolean, false),
        },
        TextColumn {
            name: "v".into(),
            value: ValueId::new(1),
            value_type: FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Variant,
            )
            .unwrap(),
        },
        TextColumn {
            name: "n".into(),
            value: ValueId::new(2),
            value_type: FunctionValueType::new(DataType::Int64, false),
        },
    ];
    // [Variant Int8 3]. The invalid envelope on the unselected CASE row
    // would escape TRY if any kernel visited it.
    let array = [9, 0, 0, 0, 1, 0, 0, 3, 1, 0, 2, 12, 3];
    let arrays: [ArrayRef; 3] = [
        Arc::new(BooleanArray::from(vec![true, true, false, true])),
        Arc::new(LargeBinaryArray::from(vec![
            Some(array.as_slice()),
            Some(array.as_slice()),
            Some(b"broken".as_slice()),
            None,
        ])),
        Arc::new(Int64Array::from(vec![1, 0, 0, 0])),
    ];
    let functions = installed(&[&Value, &Legacy, &Conversion]);
    let parameters = SemanticParameters::default();
    let policy = constant_policy();
    for (sql, visible_errors) in [
        (
            "CASE WHEN flag THEN TRY(CAST(v[n] AS BIGINT)) ELSE BIGINT '17' END",
            0,
        ),
        (
            "CASE WHEN flag THEN TRY_CAST(v[n] AS BIGINT) ELSE BIGINT '17' END",
            1,
        ),
    ] {
        let typed = type_expression_text(
            sql,
            &columns,
            &TextContext {
                functions: &functions,
                constant_policy: policy,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                parameters: &parameters,
            },
            &HarnessControl,
        )
        .unwrap();
        let layout = typed.layout().unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|column| column.value_type.try_to_field(&column.name).unwrap())
                    .collect::<Vec<_>>(),
            )),
            arrays.to_vec(),
        )
        .unwrap();
        assert_eq!(batch.schema(), *layout.schema());
        let mut compile =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
        let compiled = crate::compile_expr_set_pure(
            typed.unit(),
            typed.environment(),
            ScopeLayouts {
                ports: std::slice::from_ref(layout),
                all_ports: None,
            },
            policy,
            &functions,
            &mut compile,
        )
        .unwrap();
        compile.finish().unwrap();
        let host: Arc<dyn AggregateStateAllocator> = Arc::new(CountingAllocator::new(usize::MAX));
        let mut instance = CompiledExpressionInstance::try_new_with_allocator(
            compiled,
            RootOrdinal::new(0),
            &HarnessControl,
            Some(host),
        )
        .unwrap();
        let selection = Selection::all(4);
        let output = instance
            .evaluate(
                EvaluationInput::Batch {
                    batch: &batch,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                ScalarInvocationActivation::Activated,
                &HarnessControl,
                &mut PassThroughCallHost,
            )
            .unwrap();
        assert_eq!(
            output
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(3), None, Some(17), None]
        );
        assert_eq!(output.errors().len(), visible_errors);
        if visible_errors > 0 {
            assert_eq!(output.errors()[0].selected_ordinal(), 1);
            assert_eq!(
                output.errors()[0].message(),
                "VARIANT array indices start at 1"
            );
        }
    }
}
