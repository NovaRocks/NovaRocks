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

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryViewArray, Int64Array, ListArray, StringViewArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionKind, FunctionValueType, PureKernelAbi,
    testkit::{
        CallBinding, CallCase, CompileRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};

#[test]
fn builtin_pilots_publish_the_selected_installations() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let rows: Vec<_> = catalogue
        .public_function_overloads()
        .filter(|row| {
            matches!(
                row.name,
                "atan2" | "pow" | "power" | "reverse" | "last_day_of_month"
            )
        })
        .collect();
    let expected = [
        (
            "atan2",
            "double, double",
            "double",
            "(f64,f64)->f64",
            "selected-v1",
            "numeric-binary-profile-v1",
        ),
        (
            "pow",
            "double, double",
            "double",
            "(f64,f64)->f64",
            "selected-v1",
            "numeric-binary-profile-v1",
        ),
        (
            "power",
            "double, double",
            "double",
            "(f64,f64)->f64",
            "selected-v1",
            "numeric-binary-profile-v1",
        ),
        (
            "reverse",
            "varchar(x)",
            "varchar(x)",
            "(varchar(x))->varchar(x)",
            "selected-v1",
            "string-reverse-profile-v1",
        ),
        (
            "reverse",
            "varbinary",
            "varbinary",
            "(binary)->binary",
            "selected-v1",
            "string-reverse-profile-v1",
        ),
        (
            "reverse",
            "array(T)",
            "array(T)",
            "(list<any<T>>)->list<any<T>>",
            "array-selected-v1",
            "string-reverse-profile-v1",
        ),
        (
            "last_day_of_month",
            "date",
            "date",
            "(date)->date",
            "selected-v1",
            "date-shift-profile-v1",
        ),
        (
            "last_day_of_month",
            "timestamp(p)",
            "date",
            "(timestamp(p))->date",
            "selected-v1",
            "date-shift-profile-v1",
        ),
        (
            "last_day_of_month",
            "timestamp(p) with time zone",
            "date",
            "(timestamp(p) with time zone)->date",
            "selected-v1",
            "date-shift-profile-v1",
        ),
    ];
    assert_eq!(rows.len(), expected.len());
    for (name, arguments, result, signature, implementation, support) in expected {
        let row = rows
            .iter()
            .find(|row| row.name == name && row.argument_types == arguments)
            .unwrap_or_else(|| panic!("missing {name}({arguments})"));
        assert_eq!(row.return_type, result);
        assert_eq!(
            row.function_id.as_str(),
            format!("builtin.scalar/{name}/v1")
        );
        assert_eq!(
            row.overload_id.as_str(),
            format!("builtin.scalar/{name}/{signature}")
        );
        let installed = catalogue
            .installed_overload_observed(
                row.function_id,
                FunctionKind::Scalar,
                row.overload_id,
                &control,
            )
            .unwrap();
        let (kernel, installed_support) = installed.checked_installation().unwrap();
        assert_eq!(installed_support, support);
        assert_eq!(kernel.implementation.abi, PureKernelAbi::ScalarV1);
        assert_eq!(
            kernel.implementation.implementation.as_str(),
            format!("builtin.scalar/{name}/{implementation}")
        );
    }
}

fn lists(values: &[Option<i64>], lengths: [usize; 5]) -> ArrayRef {
    use arrow_buffer::{BooleanBuffer, NullBuffer};
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, true)),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(Int64Array::from(values.to_vec())),
        Some(NullBuffer::new(BooleanBuffer::from(vec![
            true, true, false, true, false,
        ]))),
    ))
}

#[test]
fn mixed_reverse_dispatches_all_three_overloads_by_name_and_exact_identity() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let binary_input: Vec<Option<&[u8]>> =
        vec![Some(b"ab\xff"), Some(b""), None, Some(b"\x80a"), None];
    let binary_result: Vec<Option<&[u8]>> =
        vec![Some(b"\xffba"), Some(b""), None, Some(b"a\x80"), None];
    for (signature, input, result) in [
        (
            "varchar(x)",
            Arc::new(StringViewArray::from(vec![
                Some("a\u{301}"),
                Some(""),
                None,
                Some("é中"),
                None,
            ])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("\u{301}a"),
                Some(""),
                None,
                Some("中é"),
                None,
            ])) as ArrayRef,
        ),
        (
            "varbinary",
            Arc::new(BinaryViewArray::from(binary_input)) as ArrayRef,
            Arc::new(BinaryViewArray::from(binary_result)) as ArrayRef,
        ),
        (
            "array(T)",
            lists(&[Some(2), None, Some(3), Some(9), Some(8)], [3, 0, 0, 2, 0]),
            lists(&[Some(3), None, Some(2), Some(8), Some(9)], [3, 0, 0, 2, 0]),
        ),
    ] {
        let public = catalogue
            .public_function_overloads()
            .find(|row| row.name == "reverse" && row.argument_types == signature)
            .unwrap();
        let ty =
            FunctionValueType::from_legacy_declared_projection(input.data_type().clone(), true);
        let arguments = [FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        }];
        let runtime = [EvaluatedArgument::Column(&input)];
        let expected = [
            ExpectedRow::Value,
            ExpectedRow::Value,
            ExpectedRow::SqlNull,
            ExpectedRow::Value,
            ExpectedRow::SqlNull,
        ];
        for binding in [
            CallBinding::User("reverse"),
            CallBinding::Exact {
                function: public.function_id,
                overload: public.overload_id,
            },
        ] {
            let call = CallCase::scalar("reverse", &catalogue, binding, &arguments);
            let mut case = ScalarCase::new(
                call,
                expected.len(),
                &runtime,
                &ty,
                Some(&result),
                &expected,
            );
            case.additional_selection = Some(&[0, 2, 3, 4]);
            check_scalar(&case).unwrap();
        }
    }
}

#[test]
fn only_the_complete_catalogue_installs_all_operators() {
    use novarocks_functions::{
        OperatorFunctionCatalogError, validate_installed_operator_functions,
    };
    use novarocks_scalar_types::OperatorFunction;

    let control = CompileRecorder::new(None);
    let complete = shared_installed_builtin_owner_catalogue();
    validate_installed_operator_functions(&complete, &control).unwrap();
    let subset = novarocks_builtin_functions::testkit::rng_subset();
    assert_eq!(subset.metadata().definitions().len(), 1);
    assert!(
        subset
            .metadata()
            .definition("rand", FunctionKind::Scalar)
            .is_some()
    );
    assert!(matches!(
        validate_installed_operator_functions(&subset, &control),
        Err(OperatorFunctionCatalogError::MissingDefinition(id))
            if id == OperatorFunction::Negation.function_id()
    ));
}
