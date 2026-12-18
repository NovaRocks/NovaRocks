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

use super::*;
use arrow::{
    array::ListArray,
    datatypes::{Float32Type, Int32Type, Int64Type},
};

#[test]
fn captured_split_keeps_try_local_to_each_limit() {
    let a = "a".repeat(128);
    let b = "b".repeat(128);
    let first = format!("{a},x");
    let last = format!("{b}:y");
    let arrays = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(1), Some(0), Some(2)]),
        Some(vec![]),
        Some(vec![Some(1), Some(2), Some(2)]),
    ]);
    let columns = [
        column("limits", 1, arrays.data_type().clone(), false),
        column("source_text", 2, DataType::Utf8, false),
        column("separator", 3, DataType::Utf8, false),
    ];
    let data = batch(
        &columns,
        vec![
            Arc::new(arrays),
            Arc::new(StringArray::from(vec![
                first.as_str(),
                "unused",
                last.as_str(),
            ])),
            Arc::new(StringArray::from(vec![",", "", ":"])),
        ],
    );
    let functions = installed(&[&Text, &Collection, &Value]);
    let parameters = parameters();
    let ctx = context(&functions, &parameters);
    let typed = compile(
        "transform(limits, k -> TRY(split(source_text, separator, k)))",
        &columns,
        &ctx,
    );
    let output = evaluate(&typed, &data);
    assert!(matches!(output.consistency, Consistency::Compared { .. }));
    assert!(output.batch.errors.is_empty());
    let outer = output
        .batch
        .values
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(outer.value_offsets(), [0, 3, 3, 6]);
    assert_eq!(outer.null_count(), 0);
    let inner = outer.values().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(inner.value_offsets(), [0, 1, 1, 3, 4, 6, 8]);
    assert!(inner.is_null(1));
    assert_eq!(inner.null_count(), 1);
    let expected = [first.as_str(), &a, "x", last.as_str(), &b, "y", &b, "y"];
    let values = inner.values();
    let actual = if let Some(v) = values.as_any().downcast_ref::<StringViewArray>() {
        v.iter().collect::<Vec<_>>()
    } else {
        values
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect()
    };
    assert_eq!(actual, expected.map(Some));
}

#[test]
fn vector_inputs_are_coerced_before_the_original_call() {
    let left = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(3), Some(4)])]);
    let right =
        ListArray::from_iter_primitive::<Float32Type, _, _>([Some(vec![Some(6.), Some(8.)])]);
    let columns = [
        column("v1", 1, left.data_type().clone(), false),
        column("v2", 2, right.data_type().clone(), false),
    ];
    let data = batch(&columns, vec![Arc::new(left), Arc::new(right)]);
    let functions = installed(&[&Numeric, &Collection, &Conversion]);
    let parameters = parameters();
    let ctx = context(&functions, &parameters);
    for (name, expected) in [
        ("euclidean_distance", 5.),
        ("cosine_similarity", 1.),
        ("cosine_distance", 0.),
        ("dot_product", 50.),
    ] {
        let typed = compile(&format!("{name}(v1,v2)"), &columns, &ctx);
        let output = evaluate(&typed, &data);
        assert!(output.batch.errors.is_empty());
        assert_eq!(
            output
                .batch
                .values
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }
}

#[test]
fn changing_limit_prevents_dictionary_only_reuse() {
    use arrow::array::{DictionaryArray, types::Int32Type};
    let functions = installed(&[&Text, &Collection, &Value]);
    let parameters = parameters();
    let ctx = context(&functions, &parameters);
    let city = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 0, 0]),
        Arc::new(StringArray::from(vec!["a,b"])),
    )
    .unwrap();
    let columns = [
        column("city", 1, DataType::Utf8View, false),
        column("k", 2, DataType::Int64, false),
    ];

    use novarocks_expression::{
        CompiledExpressionInstance, EvaluationInput, ScopeLayouts, compile_expr_set_pure,
        testkit::PassThroughCallHost,
    };
    use novarocks_expression_types::RootOrdinal;
    use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let typed = compile("TRY(split(city, ',', k))", &columns, &ctx);
    let layout = typed.layout().unwrap();
    let mut work =
        CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
    let compiled = compile_expr_set_pure(
        typed.unit(),
        typed.environment(),
        ScopeLayouts {
            ports: std::slice::from_ref(layout),
            all_ports: None,
        },
        constant_policy(),
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let schema = Schema::new(vec![
        layout
            .schema()
            .field(0)
            .clone()
            .with_data_type(city.data_type().clone()),
        layout.schema().field(1).clone(),
    ]);
    let data = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(city), Arc::new(Int64Array::from(vec![1, 0, 2]))],
    )
    .unwrap();
    let mut evaluator =
        CompiledExpressionInstance::try_new(compiled, RootOrdinal::new(0), &HarnessControl)
            .unwrap();
    let all = Selection::all(3);
    let checked = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &data,
                source: None,
            },
            ScalarInvocationScope::new(all, all),
            ScalarInvocationActivation::Activated,
            &HarnessControl,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert!(checked.errors().is_empty());
    let arrays = checked
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(arrays.value_offsets(), [0, 1, 1, 3]);
    assert!(arrays.is_null(1));
    let text = arrays
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        text.iter().collect::<Vec<_>>(),
        [Some("a,b"), Some("a"), Some("b")]
    );
}

#[test]
fn required_double_elements_keep_the_selected_vector_overload() {
    let values = ListArray::new(
        Arc::new(arrow::datatypes::Field::new_list_field(
            DataType::Float64,
            false,
        )),
        arrow::buffer::OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(Float64Array::from(vec![3., 4.])),
        None,
    );
    let columns = [column("coords", 1, values.data_type().clone(), false)];
    let data = batch(&columns, vec![Arc::new(values)]);
    let functions = installed(&[&Numeric, &Collection, &Conversion]);
    let parameters = parameters();
    let ctx = context(&functions, &parameters);
    for (name, expected) in [
        ("euclidean_distance", 0.),
        ("cosine_similarity", 1.),
        ("cosine_distance", 0.),
        ("dot_product", 25.),
    ] {
        let typed = compile(&format!("{name}(coords,coords)"), &columns, &ctx);
        let unit = typed.unit();
        let root = unit.definition(unit.roots()[0].definition).unwrap();
        let ExprKind::FunctionCall { function, .. } = &root.kind else {
            panic!()
        };
        use novarocks_functions::{
            FunctionArgument,
            testkit::{CallBinding, CallCase},
        };
        let arguments = [0, 1].map(|_| FunctionArgument::Value {
            value_type: columns[0].value_type.clone(),
            constant: None,
        });
        let selected = CallCase::scalar(name, &functions, CallBinding::User(name), &arguments)
            .bind(&HarnessControl)
            .unwrap();
        assert_eq!(function.overload, selected.selected.overload);
        assert_eq!(function.function_id, selected.function_id);
        assert_eq!(
            root.ty,
            FunctionValueType::new(DataType::Float64, name.starts_with("cosine_"))
        );
        let output = evaluate(&typed, &data);
        assert!(output.batch.errors.is_empty());
        assert_eq!(
            output
                .batch
                .values
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }
}
