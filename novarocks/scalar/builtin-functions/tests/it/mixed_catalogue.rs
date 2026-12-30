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
        ),
        (
            "pow",
            "double, double",
            "double",
            "(f64,f64)->f64",
            "selected-v1",
        ),
        (
            "power",
            "double, double",
            "double",
            "(f64,f64)->f64",
            "selected-v1",
        ),
        (
            "reverse",
            "varchar(x)",
            "varchar(x)",
            "(varchar(x))->varchar(x)",
            "selected-v1",
        ),
        (
            "reverse",
            "varbinary",
            "varbinary",
            "(binary)->binary",
            "selected-v1",
        ),
        (
            "reverse",
            "array(T)",
            "array(T)",
            "(list<any<T>>)->list<any<T>>",
            "array-selected-v1",
        ),
        (
            "last_day_of_month",
            "date",
            "date",
            "(date)->date",
            "selected-v1",
        ),
        (
            "last_day_of_month",
            "timestamp(p)",
            "date",
            "(timestamp(p))->date",
            "selected-v1",
        ),
        (
            "last_day_of_month",
            "timestamp(p) with time zone",
            "date",
            "(timestamp(p) with time zone)->date",
            "selected-v1",
        ),
    ];
    assert_eq!(rows.len(), expected.len());
    for (name, arguments, result, signature, implementation) in expected {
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
        let installation = installed.checked_installation().unwrap();
        assert_eq!(
            installation.support(),
            novarocks_functions::InstallationSupport::RegisteredScalar
        );
        let kernel = installation.identity();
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
fn cardinality_dispatches_collections_and_sketches_by_exact_identity() {
    use arrow_array::{
        BinaryArray,
        builder::{Int32Builder, MapBuilder},
    };
    use novarocks_scalar_types::ValueLogicalType;
    let catalogue = shared_installed_builtin_owner_catalogue();
    let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    for _ in 0..3 {
        for i in 0..3 {
            map.keys().append_value(i);
            map.values().append_null();
        }
        map.append(true).unwrap();
        map.append(false).unwrap();
    }
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<
        arrow_array::types::Int32Type,
        _,
        _,
    >([
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(1), None]),
        None,
    ]));
    let map: ArrayRef = Arc::new(map.finish());
    let digest: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&[2u8, 12, 0, 0][..]),
        None,
        Some(&[2u8, 12, 0, 0][..]),
        None,
        Some(&[2u8, 12, 0, 0][..]),
        None,
    ]));
    // Trino 484 make_set_digest(7), with one signed hash and one count.
    let seven: &[u8] = &[
        0x01, 0x08, 0x00, 0x00, 0x00, 0x02, 0x0b, 0x01, 0x00, 0x81, 0x29, 0xe1, 0x30, 0x00, 0x20,
        0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xb2, 0x8f, 0x7f, 0x25, 0x93, 0x29, 0xe1, 0x30, 0x01,
        0x00,
    ];
    let set: ArrayRef = Arc::new(BinaryArray::from([Some(seven), None].repeat(3)));
    let expected = [
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
    ];
    let result_ty = FunctionValueType::new(DataType::Int64, true);
    let rows: Vec<_> = catalogue
        .public_function_overloads()
        .filter(|row| row.name == "cardinality")
        .collect();
    assert_eq!(rows.len(), 4);
    for (signature, input, count) in [
        ("array(T)", list, 2i64),
        ("map(K,V)", map, 3),
        ("HyperLogLog", digest, 0),
        ("setdigest", set, 1),
    ] {
        let ty = match signature {
            "HyperLogLog" => FunctionValueType::try_with_logical_type(
                DataType::Binary,
                true,
                ValueLogicalType::HyperLogLog,
            )
            .unwrap(),
            "setdigest" => FunctionValueType::try_with_logical_type(
                DataType::Binary,
                true,
                ValueLogicalType::SetDigest,
            )
            .unwrap(),
            _ => {
                FunctionValueType::from_legacy_declared_projection(input.data_type().clone(), true)
            }
        };
        let args = [FunctionArgument::Value {
            value_type: ty,
            constant: None,
        }];
        let runtime = [EvaluatedArgument::Column(&input)];
        let result: ArrayRef = Arc::new(Int64Array::from([Some(count), None].repeat(3)));
        let public = rows
            .iter()
            .find(|row| row.argument_types == signature)
            .unwrap();
        for binding in [
            CallBinding::User("cardinality"),
            CallBinding::Exact {
                function: public.function_id,
                overload: public.overload_id,
            },
        ] {
            let call = CallCase::scalar("cardinality", &catalogue, binding, &args);
            check_scalar(&ScalarCase::new(
                call,
                expected.len(),
                &runtime,
                &result_ty,
                Some(&result),
                &expected,
            ))
            .unwrap();
        }
        for other in rows.iter().filter(|row| row.argument_types != signature) {
            let call = CallCase::scalar(
                "cardinality",
                &catalogue,
                CallBinding::Exact {
                    function: other.function_id,
                    overload: other.overload_id,
                },
                &args,
            );
            assert!(
                check_scalar(&ScalarCase::new(
                    call,
                    expected.len(),
                    &runtime,
                    &result_ty,
                    Some(&result),
                    &expected
                ))
                .is_err()
            );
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

fn temporal_type(ty: novarocks_scalar_types::TemporalType) -> FunctionValueType {
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(ValueKind::Temporal(ty), false, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}

#[test]
fn arithmetic_overloads_compete_across_bundles_and_replay_the_selected_formals() {
    use novarocks_functions::{
        FunctionArgumentType, FunctionBindingError, FunctionResultType,
        authoring::render_value_type, testkit::PreparedCallPair,
    };
    use novarocks_scalar_types::{
        IntervalField::{Day, Month, Second, Year},
        IntervalQualifier,
        OperatorFunction::*,
        TemporalPrecision, TemporalType,
    };
    let catalog = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let sql_null = FunctionValueType::new(DataType::Null, true);
    let integer = FunctionValueType::new(DataType::Int32, false);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    let double = FunctionValueType::new(DataType::Float64, false);
    let decimal = FunctionValueType::new(DataType::Decimal128(2, 1), false);
    let date = FunctionValueType::new(DataType::Date32, false);
    let interval = |first, last: novarocks_scalar_types::IntervalField| {
        temporal_type(TemporalType::Interval(
            IntervalQualifier::new(first, last, 9, last.default_fractional_precision()).unwrap(),
        ))
    };
    let day = interval(Day, Day);
    let ds = interval(Day, Second);
    let year = interval(Year, Year);
    let ym = interval(Year, Month);
    let millis = temporal_type(TemporalType::Timestamp(TemporalPrecision::DEFAULT));
    let micros = temporal_type(TemporalType::Timestamp(TemporalPrecision::MICROSECONDS));
    let argument = |value_type: &FunctionValueType| FunctionArgument::Value {
        value_type: value_type.clone(),
        constant: None,
    };
    let bind = |operator: novarocks_scalar_types::OperatorFunction,
                types: &[&FunctionValueType]| {
        let args = types.iter().map(|ty| argument(ty)).collect::<Vec<_>>();
        CallCase::scalar(
            operator.catalog_name(),
            &catalog,
            CallBinding::Operator(operator),
            &args,
        )
        .bind(&control)
    };
    for (operator, types) in [
        (Add, [&sql_null, &sql_null]),
        (Subtract, [&sql_null, &sql_null]),
        (Multiply, [&sql_null, &sql_null]),
        (Divide, [&sql_null, &sql_null]),
        (Multiply, [&sql_null, &bigint]),
        (Divide, [&sql_null, &double]),
        (Add, [&sql_null, &ds]),
        (Add, [&ds, &sql_null]),
        (Add, [&sql_null, &ym]),
        (Add, [&ym, &sql_null]),
        (Add, [&millis, &sql_null]),
    ] {
        let failure = bind(operator, &types).unwrap_err();
        let FunctionBindingError::AmbiguousOverload {
            arguments,
            candidates,
        } = failure
        else {
            panic!("unexpected {operator:?} failure: {failure:?}")
        };
        assert_eq!(&*arguments, &types.map(render_value_type));
        assert!(candidates.len() > 1, "{operator:?} {arguments:?}");
    }
    assert!(matches!(
        bind(Negation, &[&sql_null]),
        Err(FunctionBindingError::AmbiguousOverload { .. })
    ));
    for (operator, types) in [
        (Modulo, [&day, &integer]),
        (Add, [&date, &integer]),
        (Divide, [&decimal, &day]),
    ] {
        assert_eq!(
            bind(operator, &types).unwrap_err(),
            FunctionBindingError::NoMatchingOverload
        );
    }
    let day_name = "interval day(9)";
    let ds_name = "interval day(9) to second(6)";
    let ym_name = "interval year(9) to month";
    let typed_null = FunctionValueType::new(DataType::Int32, true);
    for (operator, types, expected, result) in [
        (
            Modulo,
            [&sql_null, &sql_null],
            ["tinyint", "tinyint"],
            "tinyint",
        ),
        (
            Multiply,
            [&sql_null, &integer],
            ["integer", "integer"],
            "integer",
        ),
        (Divide, [&double, &sql_null], ["double", "double"], "double"),
        (Multiply, [&day, &decimal], [day_name, "double"], day_name),
        (Multiply, [&decimal, &day], ["double", day_name], day_name),
        (Divide, [&day, &decimal], [day_name, "double"], day_name),
        (Divide, [&day, &typed_null], [day_name, "double"], day_name),
        (Divide, [&day, &sql_null], [day_name, "double"], day_name),
        (Add, [&sql_null, &day], [ds_name, day_name], ds_name),
        (Add, [&day, &sql_null], [day_name, ds_name], ds_name),
        (
            Add,
            [&sql_null, &year],
            [ym_name, "interval year(9)"],
            ym_name,
        ),
        (
            Add,
            [&year, &sql_null],
            ["interval year(9)", ym_name],
            ym_name,
        ),
        (
            Add,
            [&date, &day],
            ["date", "interval day(9) to second(0)"],
            "date",
        ),
        (
            Add,
            [&millis, &day],
            ["timestamp(3)", "interval day(9) to second(0)"],
            "timestamp(3)",
        ),
        (
            Add,
            [&millis, &ds],
            ["timestamp(3)", ds_name],
            "timestamp(6)",
        ),
        (
            Add,
            [&micros, &day],
            ["timestamp(6)", "interval day(9) to second(0)"],
            "timestamp(6)",
        ),
    ] {
        let bound = bind(operator, &types).unwrap();
        assert_eq!(bound.function_id, operator.function_id());
        let coerced = bound
            .selected
            .argument_types
            .iter()
            .enumerate()
            .map(|(index, formal)| {
                let FunctionArgumentType::Value(ty) = formal else {
                    panic!("expected scalar argument")
                };
                assert_eq!(
                    render_value_type(ty),
                    expected[index],
                    "{operator:?} {types:?}"
                );
                assert_eq!(ty.nullable(), types[index].nullable());
                argument(ty)
            })
            .collect::<Vec<_>>();
        let FunctionResultType::Scalar(output) = &bound.selected.result_type else {
            panic!("expected scalar result")
        };
        assert_eq!(render_value_type(output), result, "{operator:?} {types:?}");
        assert_eq!(output.nullable(), types.iter().any(|ty| ty.nullable()));
        let call = CallCase::scalar(
            operator.catalog_name(),
            &catalog,
            CallBinding::Operator(operator),
            &coerced,
        );
        let fresh = call.prepare_fresh(&bound, &control).unwrap();
        let frozen = call
            .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
            .unwrap();
        PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    }
}

#[test]
fn values_and_hidden_subscripts_use_the_same_combined_installation() {
    use novarocks_functions::{FunctionResultType, testkit::PreparedCallPair};
    use novarocks_scalar_types::{OperatorFunction, ValueLogicalType};
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let variant = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let number = FunctionValueType::new(DataType::Int64, false);
    let boolean = FunctionValueType::new(DataType::Boolean, false);
    let key = FunctionValueType::new(DataType::Utf8View, false);
    let missing = variant.with_nullable(true).unwrap();
    let subscript = OperatorFunction::VariantSubscript;
    let equal = OperatorFunction::Equal;
    for (binding, left, right, result) in [
        (
            CallBinding::Operator(subscript),
            &variant,
            &number,
            &variant,
        ),
        (CallBinding::Operator(subscript), &variant, &key, &missing),
        (CallBinding::Operator(equal), &number, &number, &boolean),
        (CallBinding::User("greatest"), &number, &number, &number),
        (CallBinding::User("least"), &number, &number, &number),
    ] {
        let args = [left, right].map(|ty| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        });
        let call = CallCase::scalar("combined value declarations", &catalogue, binding, &args);
        let bound = call.bind(&control).unwrap();
        assert_eq!(
            *bound.selected.argument_types,
            args.each_ref().map(FunctionArgument::argument_type)
        );
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(result.clone())
        );
        let fresh = call.prepare_fresh(&bound, &control).unwrap();
        let frozen = call
            .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
            .unwrap();
        PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    }
    assert!(
        !catalogue
            .public_function_overloads()
            .any(|row| row.function_id == &subscript.function_id()
                || row.function_id == &equal.function_id())
    );
}

#[test]
fn contains_selects_the_array_or_network_family_by_argument_types() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let mut forms = catalogue
        .public_function_overloads()
        .filter(|row| row.name == "contains")
        .map(|row| (row.argument_types, row.return_type))
        .collect::<Vec<_>>();
    forms.sort_unstable();
    assert_eq!(
        forms,
        [
            ("array(T), T", "boolean"),
            ("varchar, ipaddress", "boolean")
        ]
    );
    let text = FunctionValueType::new(DataType::Utf8, false);
    let address = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        novarocks_scalar_types::ValueLogicalType::IpAddress,
    )
    .unwrap();
    let texts = FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
        false,
    );
    let control = CompileRecorder::new(None);
    for (arguments, bound) in [
        ([text.clone(), address.clone()], true),
        ([texts.clone(), text.clone()], true),
        ([text.clone(), text], false),
        ([texts, address], false),
    ] {
        let arguments = arguments.map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        });
        let call = CallCase::scalar(
            "contains",
            &catalogue,
            CallBinding::User("contains"),
            &arguments,
        );
        assert_eq!(call.bind(&control).is_ok(), bound);
    }
}

#[test]
fn public_mod_preserves_compact_arguments_for_every_numeric_overload() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let mut forms = catalogue
        .public_function_overloads()
        .filter(|row| row.name == "mod")
        .map(|row| (row.argument_types, row.return_type))
        .collect::<Vec<_>>();
    forms.sort_unstable();
    assert_eq!(
        forms,
        [
            ("bigint,bigint", "bigint"),
            (
                "decimal(p1,s1),decimal(p2,s2)",
                "decimal(result_precision,result_scale)"
            ),
            ("double,double", "double"),
            ("integer,integer", "integer"),
            ("real,real", "real"),
            ("smallint,smallint", "smallint"),
            ("tinyint,tinyint", "tinyint"),
        ]
    );
}

#[test]
fn numeric_installations_keep_exact_identities_and_per_overload_effects() {
    use novarocks_functions::{
        FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVolatility,
        authoring::{
            ArgumentControl, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
        },
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let unary = [
        "acos", "asin", "atan", "cbrt", "ceil", "ceiling", "cos", "degrees", "exp", "floor", "ln",
        "log10", "log2", "radians", "sign", "sin", "sqrt", "tan",
    ];
    let profiles = [
        ("abs", 7),
        ("mod", 7),
        ("rand", 5),
        ("random", 5),
        ("log", 1),
        ("pi", 1),
        ("e", 1),
        ("round", 14),
        ("truncate", 4),
    ];
    for (name, count) in profiles.into_iter().chain(unary.map(|name| {
        let count = if matches!(name, "ceil" | "ceiling" | "floor" | "sign") {
            7
        } else {
            1
        };
        (name, count)
    })) {
        let metadata = catalogue.metadata();
        let declaration = metadata
            .definition(name, FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap();
        let function = declaration.function_id();
        assert_eq!(function.as_str(), format!("builtin.scalar/{name}/v1"));
        assert_eq!(declaration.overloads().len(), count);
        assert_eq!(
            metadata
                .checked_pure_installations()
                .filter(|record| &record.identity().function == function)
                .count(),
            count
        );
        let random = matches!(name, "rand" | "random");
        let version = if matches!(name, "round" | "truncate") {
            2
        } else {
            1
        };
        for overload in declaration.overloads() {
            let installed = catalogue
                .installed_overload_observed(
                    function,
                    FunctionKind::Scalar,
                    &overload.identity,
                    &control,
                )
                .unwrap();
            let installation = installed.checked_installation().unwrap();
            assert_eq!(
                installation.support(),
                novarocks_functions::InstallationSupport::RegisteredScalar
            );
            let kernel = installation.identity();
            assert_eq!(kernel.implementation.overload, overload.identity);
            assert_eq!(kernel.implementation.abi, PureKernelAbi::ScalarV1);
            assert_eq!(
                kernel.implementation.implementation.as_str(),
                format!("builtin.scalar/{name}/selected-v{version}")
            );
            let effects = installed.effects();
            assert_eq!(
                effects.value_stability,
                if random {
                    FunctionVolatility::Volatile
                } else {
                    FunctionVolatility::Immutable
                }
            );
            assert_eq!(
                effects.instance_state,
                if random {
                    FunctionInstanceState::ScalarInstance
                } else {
                    FunctionInstanceState::None
                }
            );
            let may_raise = name == "round"
                || name == "mod" && !overload.argument_pattern.starts_with("(f")
                || (name == "abs" || random) && overload.argument_pattern.starts_with("(i");
            assert_eq!(
                effects.own_row_error,
                if may_raise {
                    FunctionIntrinsicRowError::MayRaise
                } else {
                    FunctionIntrinsicRowError::NoRowError
                },
                "{name} {}",
                overload.argument_pattern
            );
            assert_eq!(effects.failure_behavior, FunctionFailureBehavior::Propagate);
            assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            let mut observable = ObservableEffects::NONE;
            observable.rng_sampling = random;
            assert_eq!(effects.observable_effects, observable);
            assert!(effects.environment_dependencies.is_empty());
        }
    }
    let metadata = novarocks_builtin_functions::builtin_engine_function_catalog();
    assert!(
        metadata
            .definition("dround", FunctionKind::Scalar)
            .is_none()
    );
    for name in ["sinh", "cosh", "tanh"] {
        let declaration = metadata
            .definition(name, FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap();
        assert_eq!(declaration.overloads().len(), 1);
        assert!(
            metadata
                .checked_pure_installations()
                .all(|record| &record.identity().function != declaration.function_id())
        );
    }
}

#[test]
fn abs_sealing_requires_the_complete_original_installation_in_any_order() {
    use novarocks_functions::EngineFunctionCatalogBuilder;
    let metadata = novarocks_builtin_functions::builtin_engine_function_catalog();
    let definition = metadata.definition("abs", FunctionKind::Scalar).unwrap();
    let function = definition.binding_declaration().unwrap().function_id();
    let seal = |entries| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder.register(definition.clone()).unwrap();
        builder.seal_checked_pure(entries)
    };
    let mut entries = metadata
        .checked_pure_installations()
        .filter(|record| &record.identity().function == function)
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 7);
    let original = seal(entries.clone()).unwrap();
    entries.reverse();
    assert_eq!(original.digest(), seal(entries.clone()).unwrap().digest());
    entries.pop();
    assert!(seal(entries).is_err());
}

#[test]
fn concatenation_selects_the_original_scalar_and_array_implementations() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let text = DataType::Utf8View;
    let item = DataType::Int64;
    let array = DataType::List(Arc::new(Field::new_list_field(item.clone(), true)));
    let texts = DataType::List(Arc::new(Field::new_list_field(text.clone(), true)));
    for (name, types, result, implementation, strict_tail) in [
        (
            "concat",
            vec![text.clone(); 2],
            text.clone(),
            "selected-v1",
            true,
        ),
        (
            "concat",
            vec![DataType::BinaryView; 2],
            DataType::BinaryView,
            "selected-v1",
            true,
        ),
        (
            "concat",
            vec![array.clone()],
            array.clone(),
            "array-selected-v1",
            true,
        ),
        (
            "concat",
            vec![array.clone(); 2],
            array.clone(),
            "array-selected-v1",
            true,
        ),
        (
            "concat",
            vec![item.clone(), array.clone()],
            array.clone(),
            "prepend-selected-v1",
            true,
        ),
        (
            "concat",
            vec![array.clone(), item],
            array,
            "append-selected-v1",
            true,
        ),
        (
            "concat_ws",
            vec![text.clone(); 2],
            text.clone(),
            "selected-v1",
            false,
        ),
        (
            "concat_ws",
            vec![text.clone(), texts],
            text,
            "selected-v1",
            true,
        ),
    ] {
        let args = types
            .iter()
            .map(|ty| FunctionArgument::Value {
                value_type: FunctionValueType::from_legacy_declared_projection(ty.clone(), true),
                constant: None,
            })
            .collect::<Vec<_>>();
        let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
        let bound = call.bind(&control).unwrap();
        let selected = &bound.selected;
        let installed = catalogue
            .installed_overload_observed(
                &bound.function_id,
                bound.kind,
                &selected.overload,
                &control,
            )
            .unwrap();
        let installation = installed.checked_installation().unwrap();
        assert_eq!(
            installation.support(),
            novarocks_functions::InstallationSupport::RegisteredScalar
        );
        let kernel = installation.identity();
        assert_eq!(kernel.implementation.abi, PureKernelAbi::ScalarV1);
        assert_eq!(
            kernel.implementation.implementation.as_str(),
            format!("builtin.scalar/{name}/{implementation}")
        );
        assert_eq!(
            selected.result_type,
            novarocks_functions::FunctionResultType::Scalar(
                FunctionValueType::from_legacy_declared_projection(result, true)
            )
        );
        assert!(installed.effects().null_behavior.rejects_null_at(0));
        assert_eq!(
            installed.effects().null_behavior.rejects_null_at(1),
            strict_tail
        );
        let exact = CallCase::scalar(
            name,
            &catalogue,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &selected.overload,
            },
            &args,
        );
        assert_eq!(exact.bind(&control).unwrap().selected, *selected);
        let fresh = call.prepare_fresh(&bound, &control).unwrap();
        let effects = fresh.call_contract().effects();
        let frozen = exact.prepare_frozen(&bound, effects, &control).unwrap();
        let novarocks_functions::PreparedPureKernel::Scalar(kernel) = frozen.into_prepared() else {
            panic!("scalar")
        };
        assert!(kernel.permits_selected_row_reuse());
        for position in 0..types.len() {
            assert!(
                kernel.supports_scalar_broadcast(position),
                "{name} {types:?}"
            );
        }
        let static_effects = installed
            .static_scalar_effects_observed(&bound.function_id, selected, &control)
            .unwrap();
        let may_raise = !matches!(implementation, "prepend-selected-v1" | "append-selected-v1");
        use novarocks_functions::FunctionIntrinsicRowError::MayRaise;
        assert_eq!(installed.effects().own_row_error == MayRaise, may_raise);
        assert_eq!(static_effects.own_effects.may_raise_row_error, may_raise);
        assert_eq!(
            effects.own_row_error == MayRaise,
            implementation == "selected-v1" || types.len() == 1
        );
    }
}

#[test]
fn string_signatures_reject_wrong_domains_and_preserve_selected_assignments() {
    use novarocks_functions::{
        FunctionArgumentType, FunctionBindingError, FunctionBindingRequest, FunctionResultType,
    };
    use novarocks_scalar_types::ValueLogicalType;
    let metadata = novarocks_builtin_functions::builtin_engine_function_catalog();
    let control = CompileRecorder::new(None);
    let value = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    let physical = |ty| value(FunctionValueType::new(ty, false));
    let text = || physical(DataType::Utf8);
    let bind = |name, args: &[FunctionArgument]| {
        metadata.resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: args,
                logical_argument_count: args.len(),
                expected_result_type: None,
            },
            &control,
        )
    };
    for n in 0..=4 {
        let args = (0..n).map(|_| text()).collect::<Vec<_>>();
        let result = bind("concat", &args);
        if n < 2 {
            assert!(result.is_err());
        } else {
            assert!(
                matches!(result.unwrap().selected.result_type,FunctionResultType::Scalar(ref ty) if ty.data_type()==&DataType::Utf8View)
            );
        }
    }
    let unknown = || value(FunctionValueType::new(DataType::Null, true));
    let separator = bind("concat_ws", &[unknown(), unknown()]).unwrap();
    assert_eq!(
        separator.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8View, true))
    );
    let installed_catalogue = shared_installed_builtin_owner_catalogue();
    let installed = installed_catalogue
        .installed_overload_observed(
            &separator.function_id,
            separator.kind,
            &separator.selected.overload,
            &control,
        )
        .unwrap();
    assert!(installed.effects().null_behavior.rejects_null_at(0));
    let upper = bind("upper", &[text()]).unwrap();
    assert_eq!(
        upper.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8View, false))
    );
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    for (name, args) in [
        ("upper", vec![value(json)]),
        ("upper", vec![text(), text()]),
        ("substring", vec![text()]),
        ("substring", vec![text(), text()]),
        (
            "substring",
            vec![
                text(),
                physical(DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Int32,
                    true,
                )))),
            ],
        ),
    ] {
        assert!(
            matches!(
                bind(name, &args),
                Err(FunctionBindingError::NoMatchingOverload)
            ),
            "{name}"
        );
    }
    for (offset, nullable) in [(DataType::Int16, false), (DataType::Null, true)] {
        let source = [text(), value(FunctionValueType::new(offset, nullable))];
        let bound = bind("substring", &source).unwrap();
        let target = FunctionValueType::new(DataType::Int64, nullable);
        assert_eq!(
            bound.selected.argument_types[1],
            FunctionArgumentType::Value(target.clone())
        );
        let materialized = [text(), value(target)];
        metadata
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    logical_argument_count: 2,
                    arguments: &materialized,
                    expected_result_type: None,
                },
                &control,
            )
            .unwrap();
    }
}

#[test]
fn hidden_predicates_bind_only_by_operator_identity() {
    use novarocks_functions::FunctionIntrinsicRowError as Error;
    use novarocks_scalar_types::OperatorFunction;
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    for (operator, ty, count, expected) in [
        (
            OperatorFunction::Like,
            DataType::Utf8View,
            2,
            Error::NoRowError,
        ),
        (
            OperatorFunction::Like,
            DataType::Utf8View,
            3,
            Error::MayRaise,
        ),
        (
            OperatorFunction::BooleanNot,
            DataType::Boolean,
            1,
            Error::NoRowError,
        ),
    ] {
        let args = vec![
            FunctionArgument::Value {
                value_type: FunctionValueType::new(ty, false),
                constant: None
            };
            count
        ];
        let call = CallCase::scalar(
            "predicate",
            &catalogue,
            CallBinding::Operator(operator),
            &args,
        );
        let bound = call.bind(&control).unwrap();
        assert_eq!(bound.function_id, operator.function_id());
        let prepared = call.prepare_fresh(&bound, &control).unwrap();
        assert_eq!(prepared.call_contract().effects().own_row_error, expected);
        assert!(
            !catalogue
                .public_function_overloads()
                .any(|row| row.function_id == &bound.function_id)
        );
    }
}

#[test]
fn array_calls_prepare_the_original_overload_after_exact_layout_conversions() {
    use novarocks_functions::{FunctionArgumentType, FunctionResultType, PreparedPureKernel};
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let list = |child: DataType, nullable, large| {
        let field = Arc::new(Field::new_list_field(child, nullable));
        if large {
            DataType::LargeList(field)
        } else {
            DataType::List(field)
        }
    };
    let check = |name: &str, actual: &[DataType], target: &[DataType], expected: DataType| {
        let arguments = |types: &[DataType]| {
            types
                .iter()
                .map(|ty| FunctionArgument::Value {
                    value_type: FunctionValueType::from_legacy_declared_projection(
                        ty.clone(),
                        true,
                    ),
                    constant: None,
                })
                .collect::<Vec<_>>()
        };
        let raw = arguments(actual);
        let original = CallCase::scalar(name, &catalogue, CallBinding::User(name), &raw);
        let bound = original.bind(&control).unwrap();
        assert_eq!(bound.selected.argument_types.len(), target.len());
        for (formal, expected) in bound.selected.argument_types.iter().zip(target) {
            let FunctionArgumentType::Value(ty) = formal else {
                panic!("expected value")
            };
            assert_eq!(ty.data_type(), expected, "{name} {actual:?}");
        }
        let FunctionResultType::Scalar(result) = &bound.selected.result_type else {
            panic!("expected scalar")
        };
        assert_eq!(result.data_type(), &expected, "{name} {actual:?}");
        let args = arguments(target);
        let exact = CallCase::scalar(
            name,
            &catalogue,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            },
            &args,
        );
        let converted = exact.bind(&control).unwrap();
        assert_eq!(converted.selected, bound.selected);
        let fresh = exact.prepare_fresh(&converted, &control).unwrap();
        let frozen = exact
            .prepare_frozen(&converted, fresh.call_contract().effects(), &control)
            .unwrap();
        for prepared in [fresh, frozen] {
            let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
                panic!("expected scalar")
            };
            assert!(kernel.permits_selected_row_reuse());
        }
    };
    let text = list(DataType::Utf8View, true, false);
    for sep in [DataType::Utf8, DataType::Utf8View] {
        for item in [DataType::Utf8, DataType::Utf8View] {
            check(
                "concat_ws",
                &[sep.clone(), list(item, false, false)],
                &[sep.clone(), text.clone()],
                DataType::Utf8View,
            );
        }
    }
    let required = list(DataType::Int32, false, false);
    let nullable = list(DataType::Int32, true, false);
    for types in [
        vec![required.clone()],
        vec![required.clone(); 2],
        vec![required.clone(), DataType::Int32],
        vec![DataType::Int32, required.clone()],
    ] {
        check("concat", &types, &types, nullable.clone());
    }
    let outer = list(nullable.clone(), true, false);
    for raw in [
        vec![list(required.clone(), true, false), outer.clone()],
        vec![outer.clone(), list(required.clone(), true, false)],
    ] {
        check(
            "concat",
            &raw,
            &[outer.clone(), outer.clone()],
            outer.clone(),
        );
    }
    check(
        "concat",
        &[outer.clone(), required.clone()],
        &[outer.clone(), nullable.clone()],
        outer.clone(),
    );
    check(
        "concat",
        &[required.clone(), outer.clone()],
        &[nullable.clone(), outer.clone()],
        outer.clone(),
    );
    for (layouts, view) in [
        (
            [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View],
            DataType::Utf8View,
        ),
        (
            [
                DataType::Binary,
                DataType::LargeBinary,
                DataType::BinaryView,
            ],
            DataType::BinaryView,
        ),
    ] {
        for left in &layouts {
            for right in &layouts {
                for (la, lb) in [(false, false), (true, false), (false, true), (true, true)] {
                    let result = list(view.clone(), true, la || lb);
                    check(
                        "concat",
                        &[list(left.clone(), true, la), list(right.clone(), true, lb)],
                        &[result.clone(), result.clone()],
                        result,
                    );
                }
            }
        }
    }
}

#[test]
fn nested_overloads_reselect_exactly_and_prepare_on_selected_layouts() {
    use novarocks_functions::{
        FunctionArgumentType, FunctionFailureBehavior, FunctionIntrinsicRowError,
        FunctionVolatility, PreparedPureKernel,
        authoring::{
            ArgumentControl, CharacterKind, CharacterWidth, FunctionInstanceState,
            FunctionNullBehavior, NestedOperation, Signature, TypePath, TypeSpec, TypeStep,
        },
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    // Public signatures expose the candidate set, independently of ranking.
    for (name, signatures) in [
        (
            "split",
            vec![
                ("varchar(x), varchar(y)", "array(varchar(x))"),
                ("varchar(x), varchar(y), bigint", "array(varchar(x))"),
            ],
        ),
        (
            "euclidean_distance",
            vec![("array(double), array(double)", "double")],
        ),
        (
            "cosine_similarity",
            vec![("array(double), array(double)", "double")],
        ),
    ] {
        let candidates = catalogue
            .public_function_overloads()
            .filter(|row| row.name == name)
            .collect::<Vec<_>>();
        assert_eq!(candidates.len(), signatures.len());
        for (arguments, result) in signatures {
            assert!(
                candidates.iter().any(|row| row.kind == FunctionKind::Scalar
                    && row.deterministic
                    && row.argument_types == arguments
                    && row.return_type == result),
                "{name}({arguments})"
            );
        }
    }
    let arg = |ty| FunctionArgument::Value {
        value_type: ty,
        constant: None,
    };
    let check = |name: &str, values: Vec<FunctionValueType>, target: Vec<FunctionValueType>| {
        let arguments = values.iter().cloned().map(arg).collect::<Vec<_>>();
        let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
        let bound = call.bind(&control).unwrap();
        let exact = CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        };
        let raw_exact = CallCase::scalar(name, &catalogue, exact, &arguments).bind(&control);
        let raw = call.prepare_fresh(&bound, &control);
        let compatible = values.iter().zip(&target).all(|(input, parameter)| {
            input
                .fits_physical_binding_observed(parameter, || Ok::<_, ()>(()))
                .unwrap()
        });
        if compatible {
            assert_eq!(raw_exact.unwrap().selected, bound.selected);
            assert!(raw.is_ok());
        } else {
            assert!(matches!(
                raw_exact,
                Err(novarocks_functions::FunctionBindingError::InvalidBinding(_))
            ));
            assert!(raw.is_err());
        }
        let list = |ty| TypeSpec::List(Box::new(ty));
        let sparse = matches!(values[0].data_type(), DataType::Map(..));
        let (signature, expected_result) = match name {
            "split" => {
                let x = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x"));
                let y = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("y"));
                let mut inputs = vec![x.clone(), y];
                if values.len() == 3 {
                    inputs.push(TypeSpec::Int64);
                }
                (
                    Signature::new(inputs, list(x)),
                    FunctionValueType::new(
                        DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true))),
                        true,
                    ),
                )
            }
            "reverse" => {
                let ty = list(TypeSpec::Any("T"));
                (
                    Signature::new(vec![ty.clone()], ty),
                    target[0].with_nullable(true).unwrap(),
                )
            }
            "cosine_distance" if sparse => {
                let map = TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(TypeSpec::Float64));
                let mut signature = Signature::new(vec![map; 2], TypeSpec::Float64);
                for arg in 0..2 {
                    let key = TypePath::new(arg, &[TypeStep::Key]);
                    signature = signature
                        .with_operation(key, NestedOperation::MapHash)
                        .with_operation(key, NestedOperation::MapIdentical);
                }
                (signature, FunctionValueType::new(DataType::Float64, true))
            }
            "euclidean_distance" | "cosine_similarity" | "cosine_distance" | "dot_product" => (
                Signature::new(vec![list(TypeSpec::Float64); 2], TypeSpec::Float64),
                FunctionValueType::new(
                    DataType::Float64,
                    name.starts_with("cosine_") || values.iter().any(FunctionValueType::nullable),
                ),
            ),
            _ => unreachable!(),
        };
        assert_eq!(
            bound.selected.overload.as_str(),
            format!("builtin.scalar/{name}/{}", signature.canonical())
        );
        assert_eq!(
            bound.selected.argument_types.as_ref(),
            target
                .iter()
                .cloned()
                .map(FunctionArgumentType::Value)
                .collect::<Vec<_>>()
                .as_slice()
        );
        let args = target.into_iter().map(arg).collect::<Vec<_>>();
        let selected = CallCase::scalar(name, &catalogue, exact, &args);
        let rebound = selected.bind(&control).unwrap();
        assert_eq!(bound.selected, rebound.selected);
        let fresh = selected.prepare_fresh(&rebound, &control).unwrap();
        let frozen = selected
            .prepare_frozen(&rebound, fresh.call_contract().effects(), &control)
            .unwrap();
        let installed = catalogue
            .installed_overload_observed(
                &bound.function_id,
                FunctionKind::Scalar,
                &bound.selected.overload,
                &control,
            )
            .unwrap();
        let installation = installed.checked_installation().unwrap();
        assert_eq!(
            installation.support(),
            novarocks_functions::InstallationSupport::RegisteredScalar
        );
        let kernel = installation.identity();
        assert_eq!(kernel.implementation.abi, PureKernelAbi::ScalarV1);
        for prepared in [fresh, frozen] {
            let PreparedPureKernel::Scalar(k) = prepared.prepared() else {
                panic!("expected scalar")
            };
            let is_array_reverse = name == "reverse";
            let suffix = if !is_array_reverse {
                "selected-v1"
            } else {
                "array-selected-v1"
            };
            assert_eq!(
                kernel.implementation.implementation.as_str(),
                format!("builtin.scalar/{name}/{suffix}")
            );
            assert_eq!(k.contract().result_type(), &expected_result);
            let effects = k.contract().effects();
            assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
            assert_eq!(
                effects.own_row_error,
                if !is_array_reverse && !sparse {
                    FunctionIntrinsicRowError::MayRaise
                } else {
                    FunctionIntrinsicRowError::NoRowError
                }
            );
            assert_eq!(effects.failure_behavior, FunctionFailureBehavior::Propagate);
            assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            assert_eq!(effects.instance_state, FunctionInstanceState::None);
            assert!(effects.observable_effects.is_empty() && effects.environment.is_empty());
            assert!(k.permits_selected_row_reuse());
            for ordinal in 0..args.len() {
                assert!(k.supports_scalar_broadcast(ordinal));
            }
        }
    };
    for nullable in [true, false] {
        for input in [DataType::Float64, DataType::Int32, DataType::Float32] {
            let ty = FunctionValueType::new(
                DataType::List(Arc::new(Field::new("coord", input.clone(), false))),
                nullable,
            );
            assert_eq!(
                ty.data_type(),
                &DataType::List(Arc::new(Field::new_list_field(input.clone(), false)))
            );
            let target = FunctionValueType::new(
                DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true))),
                nullable,
            );
            for name in [
                "euclidean_distance",
                "cosine_similarity",
                "cosine_distance",
                "dot_product",
            ] {
                check(name, vec![ty.clone(); 2], vec![target.clone(); 2]);
            }
            if input == DataType::Float64 {
                check("reverse", vec![ty.clone()], vec![ty]);
            }
        }
    }
    use super::collection_binding::declared_map;
    use novarocks_scalar_types::{
        CharacterType, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let storage = ValueTypeStorageLifetime::pure();
    let bounded = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 3).unwrap()),
            false,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&DataType::Utf8View, storage).unwrap(),
    )
    .unwrap();
    for nullable in [false, true] {
        let map = declared_map(
            &FunctionValueType::new(DataType::Utf8View, false),
            &FunctionValueType::new(DataType::Float64, true),
            nullable,
        )
        .unwrap();
        let narrow = declared_map(
            &bounded,
            &FunctionValueType::new(DataType::Int32, true),
            nullable,
        )
        .unwrap();
        check(
            "cosine_distance",
            vec![narrow, map.clone()],
            vec![map.clone(); 2],
        );
        check(
            "cosine_distance",
            vec![map.clone(); 2],
            vec![map.clone(); 2],
        );
        let args = [arg(map.clone()), arg(map)];
        assert!(
            CallCase::scalar(
                "dot_product",
                &catalogue,
                CallBinding::User("dot_product"),
                &args
            )
            .bind(&control)
            .is_err()
        );
    }
    for input in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        for limited in [false, true] {
            let mut values = vec![
                FunctionValueType::new(input.clone(), true),
                FunctionValueType::new(DataType::Utf8, true),
            ];
            if limited {
                values.push(FunctionValueType::new(DataType::Int64, true));
            }
            let mut target = values.clone();
            if input == DataType::LargeUtf8 {
                target[0] = FunctionValueType::new(DataType::Utf8View, true);
            }
            check("split", values, target);
        }
    }
}

#[test]
fn anonymous_map_roles_are_normalized_at_the_binding_boundary() {
    let map = |entry, key, value| {
        DataType::Map(
            Arc::new(Field::new(
                entry,
                DataType::Struct(
                    vec![
                        Field::new(key, DataType::Int64, false),
                        Field::new(value, DataType::Float64, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    };
    assert_eq!(
        FunctionValueType::new(map("pairs", "k", "v"), true).data_type(),
        &map("entries", "key", "value")
    );
}

#[test]
fn hidden_conversions_install_each_exact_purpose_once() {
    use novarocks_functions::{
        authoring::ExactPattern,
        value_conversion::{Conversion::*, SketchDomain, VALUE_CONVERSION_NAME},
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let mut purposes = vec![
        OpaqueBinary,
        SignedLargeInt,
        BooleanLargeInt,
        Decimal128LargeInt,
        Decimal256LargeInt,
        Float32LargeInt,
        Float64LargeInt,
        LargeIntSigned,
        LargeIntDecimal,
        LargeIntFloat,
        LargeIntText,
        TextLargeInt,
        TextJsonPath,
        TryTextJsonPath,
        NullLift,
        Temporal,
        TemporalWiden,
        TemporalZone,
        TemporalClock,
        TryTemporal,
        TryTemporalZone,
        TryTemporalClock,
        ArrayCommon,
        TemporalWriteAssignment,
        OperatorDecimalFloat,
        SetDigestToHll,
        TrySetDigestToHll,
    ];
    for domain in [
        SketchDomain::HyperLogLog,
        SketchDomain::QDigestBigint,
        SketchDomain::QDigestReal,
        SketchDomain::QDigestDouble,
        SketchDomain::TDigest,
        SketchDomain::SetDigest,
    ] {
        purposes.extend([
            BinaryToSketch(domain),
            TryBinaryToSketch(domain),
            SketchToBinary(domain),
            TrySketchToBinary(domain),
        ]);
    }
    assert!(
        !catalogue
            .public_function_overloads()
            .any(|row| row.name == VALUE_CONVERSION_NAME)
    );
    let function = ExactPattern::Conversion(Temporal).function_id().unwrap();
    assert_eq!(
        catalogue
            .metadata()
            .checked_pure_installations()
            .filter(|entry| entry.identity().function == function)
            .count(),
        purposes.len()
    );
    for purpose in purposes {
        let overload = ExactPattern::Conversion(purpose).identity().unwrap();
        let installed = catalogue
            .installed_overload_observed(&function, FunctionKind::Scalar, &overload, &control)
            .unwrap();
        let installation = installed.checked_installation().unwrap();
        assert_eq!(
            installation.support(),
            novarocks_functions::InstallationSupport::RegisteredScalar
        );
        let kernel = installation.identity();
        assert_eq!(
            kernel.implementation.implementation.as_str(),
            "builtin.scalar/__value_domain_conversion/selected-v2"
        );
    }
}

#[test]
fn timezone_offsets_select_and_replay_distinct_public_and_syntax_formals() {
    use novarocks_functions::{
        FunctionArgumentType, FunctionResultType,
        authoring::{ExactPattern, TemporalSyntax},
        testkit::PreparedCallPair,
    };
    use novarocks_scalar_types::{
        IntervalField::{Day, Hour, Second},
        IntervalQualifier, TemporalPrecision as P, TemporalType as T,
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let zoned = temporal_type(T::TimestampWithTimeZone(P::DEFAULT));
    let hour = temporal_type(T::Interval(
        IntervalQualifier::new(Hour, Hour, 1, P::WHOLE_SECONDS).unwrap(),
    ));
    let range = temporal_type(T::Interval(
        IntervalQualifier::new(Day, Second, 1, P::WHOLE_SECONDS).unwrap(),
    ));
    let arg = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    let actual = [arg(zoned.clone()), arg(hour.clone())];
    let syntax = ExactPattern::Syntax(TemporalSyntax::AtTimestampInterval);
    let id = syntax.function_id().unwrap();
    let overload = syntax.identity().unwrap();
    let explicit = CallBinding::Exact {
        function: &id,
        overload: &overload,
    };
    let mut syntax_call = CallCase::scalar("AT TIME ZONE", &catalogue, explicit, &actual);
    syntax_call.request.expected_result_type = Some(&zoned);
    let public = CallCase::scalar(
        "at_timezone",
        &catalogue,
        CallBinding::User("at_timezone"),
        &actual,
    );
    for (call, formal) in [(public, range), (syntax_call, hour)] {
        let bound = call.bind(&control).unwrap();
        if bound.function_id == id {
            assert_eq!(bound.selected.overload, overload);
        } else {
            assert_eq!(bound.function_id.as_str(), "builtin.scalar/at_timezone/v1");
            assert!(
                bound
                    .selected
                    .overload
                    .as_str()
                    .contains("interval-day-second<q>")
            );
        }
        assert_eq!(
            *bound.selected.argument_types,
            [zoned.clone(), formal.clone()].map(FunctionArgumentType::Value)
        );
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(zoned.clone())
        );
        let args = [arg(zoned.clone()), arg(formal)];
        let mut exact = CallCase::scalar(
            "converted offset",
            &catalogue,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            },
            &args,
        );
        exact.request.expected_result_type = Some(&zoned);
        let replay = exact.bind(&control).unwrap();
        assert_eq!(replay.selected, bound.selected);
        let fresh = exact.prepare_fresh(&replay, &control).unwrap();
        let frozen = exact
            .prepare_frozen(&replay, fresh.call_contract().effects(), &control)
            .unwrap();
        PreparedCallPair::try_new(replay, fresh, frozen).unwrap();
    }
}
#[test]
fn public_array_constructor_uses_original_row_fields_and_accepts_empty_input() {
    use novarocks_functions::{FunctionBindingError, FunctionResultType};
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let name = "__array_literal";
    let bind = |args: &[FunctionArgument]| {
        CallCase::scalar(name, &catalogue, CallBinding::User(name), args).bind(&control)
    };
    let empty = bind(&[]).unwrap();
    let FunctionResultType::Scalar(result) = &empty.selected.result_type else {
        panic!("array")
    };
    assert!(!result.nullable());
    assert_eq!(
        result.data_type(),
        &DataType::List(Arc::new(Field::new_list_field(DataType::Null, true)))
    );
    let row = |name| FunctionArgument::Value {
        value_type: FunctionValueType::new(
            DataType::Struct(vec![Field::new(name, DataType::Int32, false)].into()),
            false,
        ),
        constant: None,
    };
    let same = bind(&[row("QuotedField"), row("QuotedField")]).unwrap();
    let FunctionResultType::Scalar(result) = &same.selected.result_type else {
        panic!("array")
    };
    assert_eq!(
        result.child_at(0).unwrap().data_type(),
        &DataType::Struct(vec![Field::new("QuotedField", DataType::Int32, false)].into())
    );
    assert!(
        matches!(bind(&[row("QuotedField"),row("other")]),Err(FunctionBindingError::UnavailableImplementation(id)) if id==same.selected.overload)
    );
}

#[test]
fn collection_signatures_expose_user_helpers_and_keep_strict_subscripts_hidden() {
    use novarocks_functions::{FunctionBindingError, FunctionBindingRequest};
    use novarocks_scalar_types::OperatorFunction;
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let signatures = |name: &str| {
        catalogue
            .public_function_overloads()
            .filter(|row| row.name == name)
            .map(|row| (row.argument_types, row.return_type))
            .collect::<Vec<_>>()
    };
    assert_eq!(signatures("__array_literal"), [("T...", "array(T)")]);
    let sequence = signatures("sequence");
    assert_eq!(sequence.len(), 7);
    for (first, result) in [
        ("date", "array(date)"),
        ("timestamp(p)", "array(timestamp(p))"),
    ] {
        for (step, expected) in [
            ("interval year(q) to month", result),
            (
                "interval day(q) to second(r)",
                if first == "date" {
                    result
                } else {
                    "array(timestamp(max(p,r)))"
                },
            ),
        ] {
            assert!(sequence.contains(&(format!("{first}, {first}, {step}").as_str(), expected)));
        }
    }
    let first = signatures("array_first");
    assert_eq!(first.len(), 2);
    assert!(first.contains(&("array(E)", "E")));
    assert!(first.contains(&("array(E), function(E,boolean)", "E")));
    assert_eq!(
        signatures("none_match"),
        [("array(T), function(T,boolean)", "boolean")]
    );
    assert_eq!(
        signatures("zip_with"),
        [("array(T), array(U), function(T,U,R)", "array(R)")]
    );
    assert_eq!(
        signatures("map_zip_with"),
        [("map(K,V1), map(K,V2), function(K,V1,V2,V3)", "map(K,V3)")]
    );
    assert_eq!(signatures("array_sort").len(), 2);
    assert_eq!(
        signatures("map_from_entries"),
        [("array(row(K,V))", "map(K,V)")]
    );
    assert_eq!(
        signatures("multimap_from_entries"),
        [("array(row(K,V))", "map(K,array(V))")]
    );
    let zip = signatures("zip");
    assert_eq!(zip.len(), 4);
    for arity in 2..=5 {
        assert!(
            zip.iter()
                .any(|(args, _)| args.matches("array(").count() == arity)
        );
    }
    let list = DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true)));
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    for (name, source, index, hidden) in [
        ("__array_element_at", list.clone(), DataType::Int32, false),
        ("__array_element_at", list.clone(), DataType::Int64, false),
        ("__map_element_at", map.clone(), DataType::Int32, false),
        (
            OperatorFunction::ArraySubscript.catalog_name(),
            list,
            DataType::Int64,
            true,
        ),
        ("__map_subscript", map, DataType::Int32, true),
    ] {
        let args = [source, index].map(|ty| FunctionArgument::Value {
            value_type: FunctionValueType::new(ty, true),
            constant: None,
        });
        let request = FunctionBindingRequest {
            arguments: &args,
            expected_result_type: None,
            logical_argument_count: args.len(),
        };
        let bound =
            catalogue
                .metadata()
                .resolve_bound_user(name, FunctionKind::Scalar, request, &control);
        if hidden {
            assert!(matches!(bound, Err(FunctionBindingError::HiddenFunction)));
            assert!(signatures(name).is_empty());
            catalogue
                .metadata()
                .resolve_bound_trusted(name, FunctionKind::Scalar, request, &control)
                .unwrap();
        } else {
            let bound = bound.unwrap();
            assert!(
                catalogue
                    .public_function_overloads()
                    .any(|row| row.name == name && *row.overload_id == bound.selected.overload)
            );
        }
    }
}

#[test]
fn prepared_comparisons_respect_json_reuse_restrictions() {
    use novarocks_functions::PreparedPureKernel;
    use novarocks_scalar_types::{
        ValueLogicalType, ValueTypeStorageLifetime, list_value_type_with_construction,
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let list = |ty: &FunctionValueType| {
        list_value_type_with_construction::<std::convert::Infallible>(
            ty,
            true,
            ValueTypeStorageLifetime::pure(),
            None,
        )
        .unwrap()
    };
    let row = {
        use novarocks_scalar_types::{ValueField, ValueKind, ValueLayout, ValueTypeRef};
        let storage = ValueTypeStorageLifetime::pure();
        let kind = ValueKind::Struct(Box::new([ValueField::new(
            "j",
            json.value_type().clone(),
            storage.clone(),
        )]));
        let layout = DataType::Struct(vec![Field::new("j", DataType::LargeBinary, true)].into());
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
            ValueLayout::try_new(&layout, storage).unwrap(),
        )
        .unwrap()
    };
    for (item, reuse) in [
        (json, false),
        (row, false),
        (FunctionValueType::new(DataType::Int64, true), true),
    ] {
        for name in ["contains", "array_position", "arrays_overlap"] {
            let left = list(&item);
            let right = if name == "arrays_overlap" {
                left.clone()
            } else {
                item.clone()
            };
            let args = [left, right].map(|value_type| FunctionArgument::Value {
                value_type,
                constant: None,
            });
            let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
            let bound = call.bind(&control).unwrap();
            let fresh = call.prepare_fresh(&bound, &control).unwrap();
            let frozen = call
                .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
                .unwrap();
            for prepared in [fresh, frozen] {
                let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
                    panic!("scalar relation")
                };
                assert_eq!(kernel.permits_selected_row_reuse(), reuse, "{name}");
                for pos in 0..2 {
                    assert_eq!(kernel.supports_scalar_broadcast(pos), reuse, "{name}");
                }
            }
        }
    }
}

fn check_collection_rows(name: &str, inputs: &[ArrayRef], output: ArrayRef, nullable: bool) {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let arguments = inputs
        .iter()
        .map(|array| FunctionArgument::Value {
            value_type: FunctionValueType::new(array.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let runtime = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
    let ty = FunctionValueType::new(output.data_type().clone(), nullable);
    let rows = (0..output.len())
        .map(|i| {
            if output.is_null(i) {
                ExpectedRow::SqlNull
            } else {
                ExpectedRow::Value
            }
        })
        .collect::<Vec<_>>();
    check_scalar(&ScalarCase::new(
        call,
        output.len(),
        &runtime,
        &ty,
        Some(&output),
        &rows,
    ))
    .unwrap();
}

fn numbered_rows(items: &[i64]) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, true)),
        OffsetBuffer::from_lengths([items.len(); 4]),
        Arc::new(Int64Array::from(items.repeat(4))),
        None,
    ))
}

#[test]
fn array_relations_and_order_replay_on_selected_rows() {
    let input = numbered_rows(&[3, 1, 3, 2]);
    let two = numbered_rows(&[1, 3]);
    let one = Arc::new(Int64Array::from(vec![1; 4])) as ArrayRef;
    let three = Arc::new(Int64Array::from(vec![3; 4])) as ArrayRef;
    let yes = Arc::new(arrow_array::BooleanArray::from(vec![true; 4])) as ArrayRef;
    for (name, right, expected) in [
        ("contains", one.clone(), yes.clone()),
        (
            "array_position",
            one.clone(),
            Arc::new(Int64Array::from(vec![2; 4])),
        ),
        ("array_remove", three.clone(), numbered_rows(&[1, 2])),
        ("contains_sequence", two.clone(), yes.clone()),
        ("arrays_overlap", two.clone(), yes),
        ("array_union", two.clone(), numbered_rows(&[3, 1, 2])),
        ("array_except", two.clone(), numbered_rows(&[2])),
        ("trim_array", one.clone(), numbered_rows(&[3, 1, 3])),
        ("array_intersect", two, numbered_rows(&[3, 1])),
    ] {
        check_collection_rows(name, &[input.clone(), right], expected, true);
    }
    for (name, expected) in [
        ("array_first", three.clone()),
        (
            "array_last",
            Arc::new(Int64Array::from(vec![2; 4])) as ArrayRef,
        ),
        ("array_min", one),
        ("array_max", three),
        ("array_distinct", numbered_rows(&[3, 1, 2])),
        ("array_sort", numbered_rows(&[1, 2, 3, 3])),
    ] {
        check_collection_rows(name, std::slice::from_ref(&input), expected, true);
    }
}

#[test]
fn array_generation_and_structure_replay_on_selected_rows() {
    let int = |n| Arc::new(Int64Array::from(vec![n; 4])) as ArrayRef;
    let series = |items: &[i64]| {
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int64, false)),
            OffsetBuffer::from_lengths([items.len(); 4]),
            Arc::new(Int64Array::from(items.repeat(4))),
            None,
        )) as ArrayRef
    };
    check_collection_rows("sequence", &[int(3), int(1)], series(&[3, 2, 1]), true);
    check_collection_rows(
        "sequence",
        &[int(1), int(5), int(2)],
        series(&[1, 3, 5]),
        true,
    );
    check_collection_rows("repeat", &[int(9), int(2)], numbered_rows(&[9, 9]), true);
    check_collection_rows(
        "__array_literal",
        &[int(9), int(2)],
        numbered_rows(&[9, 2]),
        false,
    );
    check_collection_rows(
        "slice",
        &[numbered_rows(&[9, 2, 7]), int(-2), int(i64::MAX)],
        numbered_rows(&[2, 7]),
        true,
    );
    let inner = numbered_rows(&[3, 4]);
    let outer = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
        OffsetBuffer::from_lengths([1; 4]),
        inner.clone(),
        None,
    ));
    for name in ["combinations", "ngrams"] {
        check_collection_rows(
            name,
            &[
                inner.clone(),
                Arc::new(arrow_array::Int32Array::from(vec![2; 4])),
            ],
            outer.clone(),
            true,
        );
    }
    check_collection_rows("flatten", &[outer], inner.clone(), true);
    check_collection_rows("element_at", &[inner, int(-1)], int(4), true);
}

#[test]
fn text_array_calls_replay_on_selected_rows() {
    let text = |value: &str| Arc::new(StringViewArray::from(vec![value; 4])) as ArrayRef;
    let item = Arc::new(Field::new_list_field(DataType::Utf8View, true));
    let input = Arc::new(ListArray::new(
        item,
        OffsetBuffer::from_lengths([3; 4]),
        Arc::new(StringViewArray::from(
            [Some("a"), None, Some("b")].repeat(4),
        )),
        None,
    )) as ArrayRef;
    check_collection_rows("array_join", &[input.clone(), text(",")], text("a,b"), true);
    check_collection_rows(
        "array_join",
        &[input.clone(), text(","), text("?")],
        text("a,?,b"),
        true,
    );
    check_collection_rows("concat_ws", &[text(","), input], text("a,b"), true);
}

#[test]
fn array_concat_forms_preserve_argument_order_on_selected_rows() {
    let scalar = Arc::new(Int64Array::from(vec![5; 4])) as ArrayRef;
    let array = numbered_rows(&[4, 3]);
    for (inputs, output) in [
        (
            [array.clone(), numbered_rows(&[2, 1])],
            numbered_rows(&[4, 3, 2, 1]),
        ),
        ([scalar.clone(), array.clone()], numbered_rows(&[5, 4, 3])),
        ([array, scalar], numbered_rows(&[4, 3, 5])),
    ] {
        check_collection_rows("concat", &inputs, output, true);
    }
}

#[test]
fn temporal_sequences_preserve_the_declared_interval_and_required_elements() {
    use arrow_array::{Date32Array, Int32Array, TimestampMicrosecondArray};
    use novarocks_functions::{FunctionArgumentType, FunctionResultType};
    use novarocks_scalar_types::{
        IntervalField, IntervalQualifier, TemporalPrecision as P, TemporalType,
        ValueTypeStorageLifetime, list_value_type_with_construction,
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let date = FunctionValueType::new(DataType::Date32, false);
    let stamp = temporal_type(TemporalType::Timestamp(P::MICROSECONDS));
    let midnight: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0; 4]));
    let epoch: ArrayRef = Arc::new(Date32Array::from(vec![0; 4]));
    for (endpoint, input) in [(date, epoch), (stamp, midnight)] {
        let result = list_value_type_with_construction::<std::convert::Infallible>(
            &endpoint,
            false,
            ValueTypeStorageLifetime::pure(),
            None,
        )
        .unwrap();
        let expected: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(input.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1; 4]),
            input.clone(),
            None,
        ));
        for field in [None, Some(IntervalField::Month), Some(IntervalField::Day)] {
            if field.is_none() && endpoint.data_type() != &DataType::Date32 {
                continue;
            }
            let mut types = vec![endpoint.clone(); 2];
            let mut columns = vec![input.clone(); 2];
            if let Some(field) = field {
                let qualifier = IntervalQualifier::new(
                    field,
                    field,
                    field.max_leading_precision(),
                    P::WHOLE_SECONDS,
                )
                .unwrap();
                types.push(temporal_type(TemporalType::Interval(qualifier)));
                columns.push(if field == IntervalField::Day {
                    Arc::new(Int64Array::from(vec![86_400_000_000_i64; 4]))
                } else {
                    Arc::new(Int32Array::from(vec![1; 4]))
                });
            }
            let args = types
                .iter()
                .cloned()
                .map(|value_type| FunctionArgument::Value {
                    value_type,
                    constant: None,
                })
                .collect::<Vec<_>>();
            let call =
                CallCase::scalar("sequence", &catalogue, CallBinding::User("sequence"), &args);
            let bound = call.bind(&control).unwrap();
            assert_eq!(
                bound.selected.argument_types.as_ref(),
                types
                    .into_iter()
                    .map(FunctionArgumentType::Value)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                bound.selected.result_type,
                FunctionResultType::Scalar(result.clone())
            );
            let actual = columns
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            check_scalar(&ScalarCase::new(
                call,
                4,
                &actual,
                &result,
                Some(&expected),
                &[const { ExpectedRow::Value }; 4],
            ))
            .unwrap();
        }
    }
}

#[test]
fn zip_preserves_anonymous_field_order_and_pads_short_inputs() {
    use arrow_array::{Array, BooleanArray, Float64Array, Int32Array, StructArray};
    let pair = |column: ArrayRef, n| {
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(column.data_type().clone(), true)),
            OffsetBuffer::from_lengths([n; 4]),
            column,
            None,
        )) as ArrayRef
    };
    let full = Arc::new(Int64Array::from([1, 2].repeat(4))) as ArrayRef;
    let inputs = [
        pair(full.clone(), 2),
        pair(Arc::new(Int32Array::from(vec![42; 4])), 1),
        pair(Arc::new(BooleanArray::from(vec![true; 4])), 1),
        pair(Arc::new(StringViewArray::from(vec!["x"; 4])), 1),
        pair(Arc::new(Float64Array::from(vec![0.5; 4])), 1),
    ];
    let expected = [
        full,
        Arc::new(Int32Array::from([Some(42), None].repeat(4))),
        Arc::new(BooleanArray::from([Some(true), None].repeat(4))),
        Arc::new(StringViewArray::from([Some("x"), None].repeat(4))),
        Arc::new(Float64Array::from([Some(0.5), None].repeat(4))),
    ];
    for arity in 2..=5 {
        let fields = expected[..arity]
            .iter()
            .map(|child| Field::new("", child.data_type().clone(), true))
            .collect::<Vec<_>>();
        let rows = StructArray::new(fields.into(), expected[..arity].to_vec(), None);
        let out = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(rows.data_type().clone(), false)),
            OffsetBuffer::from_lengths([2; 4]),
            Arc::new(rows),
            None,
        ));
        check_collection_rows("zip", &inputs[..arity], out, true);
    }
}

#[test]
fn map_lookup_merge_and_projection_replay_on_selected_rows() {
    use arrow_array::{Array, MapArray, StructArray};
    let maps = |keys: ArrayRef, values: ArrayRef, width: usize| -> ArrayRef {
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("key", keys.data_type().clone(), false)),
                keys,
            ),
            (
                Arc::new(Field::new("value", values.data_type().clone(), true)),
                values,
            ),
        ]);
        Arc::new(MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths([width; 4]),
            entries,
            None,
            false,
        ))
    };
    let ints = |items: &[i64]| Arc::new(Int64Array::from(items.repeat(4))) as ArrayRef;
    check_collection_rows(
        "array_histogram",
        &[numbered_rows(&[2, 1, 2])],
        maps(ints(&[2, 1]), ints(&[2, 1]), 2),
        true,
    );
    let rows = |keys: &[i64]| {
        let pairs = StructArray::new(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("payload", DataType::Int64, true),
            ]
            .into(),
            vec![ints(keys), ints(&[8, 9])],
            None,
        );
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(pairs.data_type().clone(), true)),
            OffsetBuffer::from_lengths([2; 4]),
            Arc::new(pairs),
            None,
        )) as ArrayRef
    };
    check_collection_rows(
        "multimap_from_entries",
        &[rows(&[2, 2])],
        maps(ints(&[2]), numbered_rows(&[8, 9]), 1),
        true,
    );
    let input = maps(ints(&[2, 1]), ints(&[8, 9]), 2);
    check_collection_rows("map_from_entries", &[rows(&[2, 1])], input.clone(), true);
    check_collection_rows(
        "map",
        &[numbered_rows(&[2, 1]), numbered_rows(&[8, 9])],
        input.clone(),
        true,
    );
    check_collection_rows(
        "map_keys",
        std::slice::from_ref(&input),
        numbered_rows(&[1, 2]),
        true,
    );
    check_collection_rows(
        "map_values",
        std::slice::from_ref(&input),
        numbered_rows(&[9, 8]),
        true,
    );
    for name in ["element_at", "__map_element_at"] {
        check_collection_rows(name, &[input.clone(), ints(&[1])], ints(&[9]), true);
    }
    check_collection_rows(
        "map_concat",
        &[input, maps(ints(&[1, 3]), ints(&[5, 6]), 2)],
        maps(ints(&[2, 1, 3]), ints(&[8, 5, 6]), 3),
        true,
    );
    let text = |items: &[&str]| Arc::new(StringViewArray::from(items.repeat(4))) as ArrayRef;
    check_collection_rows(
        "split_to_map",
        &[text(&["x=1;y=2"]), text(&[";"]), text(&["="])],
        maps(text(&["x", "y"]), text(&["1", "2"]), 2),
        true,
    );
}

#[test]
fn slice_and_map_lookup_replay_the_original_source_and_coerced_probe() {
    use novarocks_functions::FunctionArgumentType;
    let catalog = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let value = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    let typed = |ty, nullable| FunctionValueType::new(ty, nullable);
    let map = |key, item| {
        super::collection_binding::declared_map(&typed(key, false), &typed(item, true), true)
            .unwrap()
    };
    for (name, source, nullable) in [
        (
            "slice",
            FunctionValueType::new(
                DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
                true,
            ),
            false,
        ),
        (
            "__map_element_at",
            map(DataType::Int64, DataType::Utf8View),
            true,
        ),
    ] {
        let mut args = vec![
            value(source.clone()),
            value(typed(DataType::Int32, nullable)),
        ];
        let mut expected = vec![
            FunctionArgumentType::Value(source),
            FunctionArgumentType::Value(typed(DataType::Int64, nullable)),
        ];
        if name == "slice" {
            let length = typed(DataType::Int64, true);
            args.push(value(length.clone()));
            expected.push(FunctionArgumentType::Value(length));
        }
        let bound = CallCase::scalar(name, &catalog, CallBinding::User(name), &args)
            .bind(&control)
            .unwrap();
        assert_eq!(bound.selected.argument_types, expected.into());
        args[1] = value(typed(DataType::Int64, nullable));
        let exact = CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        };
        assert_eq!(
            CallCase::scalar(name, &catalog, exact, &args)
                .bind(&control)
                .unwrap()
                .selected,
            bound.selected
        );
    }
    let name = "__map_element_at";
    let args = [
        value(map(DataType::Int32, DataType::Utf8)),
        value(typed(DataType::Int64, false)),
    ];
    assert!(
        CallCase::scalar(name, &catalog, CallBinding::User(name), &args)
            .bind(&control)
            .is_err()
    );
}

#[test]
fn unlisted_numeric_specializations_have_checked_scalar_installations() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    for name in ["is_nan", "is_finite", "is_infinite"] {
        for ty in [
            DataType::Int64,
            DataType::Decimal128(10, 2),
            DataType::Decimal128(38, 2),
        ] {
            let args = [FunctionArgument::Value {
                value_type: FunctionValueType::new(ty, false),
                constant: None,
            }];
            let case = CallCase::scalar(name, &catalog, CallBinding::User(name), &args);
            let bound = case.bind(&control).unwrap();
            let installed = catalog
                .installed_overload_observed(
                    &bound.function_id,
                    FunctionKind::Scalar,
                    &bound.selected.overload,
                    &control,
                )
                .unwrap();
            assert_eq!(
                installed
                    .checked_installation()
                    .unwrap()
                    .identity()
                    .implementation
                    .abi,
                PureKernelAbi::ScalarV1
            );
            assert!(
                !catalog
                    .public_function_overloads()
                    .any(|row| row.overload_id == &bound.selected.overload)
            );
        }
    }
}

mod binding {
    use arrow_schema::DataType;
    use novarocks_builtin_functions::build_builtin_engine_function_catalog;
    use novarocks_functions::*;
    fn value_argument(
        data_type: DataType,
        nullable: bool,
        constant: Option<novarocks_functions::ConstantValue>,
    ) -> FunctionArgument {
        FunctionArgument::Value {
            value_type: FunctionValueType::from_legacy_declared_projection(data_type, nullable),
            constant,
        }
    }

    fn resolve_exact_scalar(
        catalog: &EngineFunctionCatalog,
        name: &str,
        arguments: &[FunctionArgument],
    ) -> ResolvedFunctionBinding {
        catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments,
                    logical_argument_count: arguments.len(),
                },
                novarocks_functions::binding_test_control(),
            )
            .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
    }

    fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            panic!("scalar binding must have a scalar result")
        };
        result
    }

    #[test]
    fn builtin_bundle_is_canonical_and_reproducible() {
        let first = build_builtin_engine_function_catalog().expect("first catalog");
        let second = build_builtin_engine_function_catalog().expect("second catalog");
        assert_eq!(first.digest(), second.digest());
        assert!(!first.definitions().is_empty());
        assert!(first.definitions().windows(2).all(|pair| {
            (pair[0].canonical_name(), pair[0].kind()) < (pair[1].canonical_name(), pair[1].kind())
        }));
    }

    #[test]
    fn exact_scalar_nullability_is_owned_by_the_binding() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let nonnull = [value_argument(DataType::Int64, false, None)];
        let coalesce = [
            value_argument(DataType::Int64, true, None),
            value_argument(DataType::Int64, false, None),
        ];
        assert!(!scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &coalesce)).nullable());
        let all_nullable = [
            value_argument(DataType::Int64, true, None),
            value_argument(DataType::Int64, true, None),
        ];
        assert!(
            scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &all_nullable)).nullable()
        );

        let count = catalog
            .resolve_bound_user(
                "count",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &nonnull,
                    logical_argument_count: 1,
                },
                novarocks_functions::binding_test_control(),
            )
            .expect("count binding");
        let sum = catalog
            .resolve_bound_user(
                "sum",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &nonnull,
                    logical_argument_count: 1,
                },
                novarocks_functions::binding_test_control(),
            )
            .expect("sum binding");
        assert!(!scalar_result(&count).nullable());
        assert!(scalar_result(&sum).nullable());
    }

    #[test]
    fn selected_builtin_row_effects_follow_exact_implementation_contract() {
        use novarocks_scalar_types::FunctionIntrinsicRowError as Own;
        let catalog = build_builtin_engine_function_catalog().unwrap();
        {
            let name = "count_state_visible";
            let arguments = [value_argument(DataType::Binary, false, None)];
            let expected = Own::MayRaise;
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            assert_eq!(bound.semantics.intrinsic_row_error, expected, "{name}");
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    novarocks_functions::binding_test_control(),
                )
                .unwrap();
        }
    }
}
#[test]
fn retired_dround_does_not_install_a_public_binding() {
    let mut builder = novarocks_functions::EngineFunctionCatalogBuilder::new();
    novarocks_builtin_functions::contribute_builtin_functions(&mut builder).unwrap();
    assert!(
        builder
            .definition("dround", novarocks_functions::FunctionKind::Scalar)
            .is_none()
    );
}

#[test]
fn calendar_and_duration_overloads_replay_with_only_the_selected_environment() {
    use novarocks_functions::{
        FunctionArgumentType, FunctionResultType, testkit::PreparedCallPair,
    };
    use novarocks_scalar_types::{
        IntervalField::{Day, Second},
        IntervalQualifier, SemanticParameterRef as Ref, SemanticParameterValue, SemanticParameters,
        TemporalPrecision as P, TemporalType as T, TimeZoneKey,
    };
    use std::borrow::Cow;
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    let text = FunctionValueType::new(DataType::Utf8View, false);
    let stamp = temporal_type(T::Timestamp(P::PICOSECONDS));
    let zoned = temporal_type(T::TimestampWithTimeZone(P::DEFAULT));
    let offset = temporal_type(T::TimeWithTimeZone(P::NANOSECONDS));
    let interval = temporal_type(T::Interval(
        IntervalQualifier::new(Day, Second, 9, P::MICROSECONDS).unwrap(),
    ));
    let mut cases = vec![
        ("current_timezone", None, &text),
        (
            "human_readable_seconds",
            Some(FunctionValueType::new(DataType::Float64, false)),
            &text,
        ),
        ("parse_duration", Some(text.clone()), &interval),
        ("to_milliseconds", Some(interval.clone()), &bigint),
    ];
    for input in [
        FunctionValueType::new(DataType::Date32, false),
        stamp.clone(),
        zoned.clone(),
    ] {
        for name in ["year_of_week", "yow"] {
            cases.push((name, Some(input.clone()), &bigint));
        }
    }
    for input in [offset.clone(), zoned.clone()] {
        cases.push(("timezone", Some(input.clone()), &text));
        for name in ["timezone_hour", "timezone_minute"] {
            cases.push((name, Some(input.clone()), &bigint));
        }
    }
    for input in [
        temporal_type(T::Time(P::DEFAULT)),
        offset,
        stamp,
        zoned,
        interval.clone(),
    ] {
        cases.push(("millisecond", Some(input), &bigint));
    }
    let zone = Ref::STATEMENT_TIME_ZONE;
    let parameters = SemanticParameters::try_new([(
        zone.id,
        SemanticParameterValue::TimeZone(TimeZoneKey::UTC),
    )])
    .unwrap();
    for (name, input, expected) in cases {
        let arguments = input
            .iter()
            .map(|ty| FunctionArgument::Value {
                value_type: ty.clone(),
                constant: None,
            })
            .collect::<Vec<_>>();
        let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
        let bound = call.bind(&control).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(expected.clone()),
            "{name}"
        );
        assert_eq!(
            bound.selected.argument_types.as_ref(),
            input
                .into_iter()
                .map(FunctionArgumentType::Value)
                .collect::<Vec<_>>(),
            "{name}"
        );
        let mut exact = CallCase::scalar(
            name,
            &catalogue,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            },
            &arguments,
        );
        exact.request.expected_result_type = Some(expected);
        if name == "current_timezone" {
            exact.environment = std::slice::from_ref(&zone);
            exact.parameters = Cow::Borrowed(&parameters);
        }
        let replay = exact.bind(&control).unwrap();
        assert_eq!(replay.selected, bound.selected, "{name}");
        let fresh = exact.prepare_fresh(&replay, &control).unwrap();
        let frozen = exact
            .prepare_frozen(&replay, fresh.call_contract().effects(), &control)
            .unwrap();
        let pair = PreparedCallPair::try_new(replay, fresh, frozen).unwrap();
        assert_eq!(
            pair.call_effects().environment.as_ref(),
            exact.environment,
            "{name}"
        );
    }
}

#[test]
fn temporal_text_overloads_replay_exact_widths_and_environment_references() {
    use novarocks_functions::{FunctionResultType, testkit::PreparedCallPair};
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, SemanticParameterRef as Ref, SemanticParameterValue as Param,
        SemanticParameters, StatementStartUtc, TemporalLocale, TemporalPrecision as P,
        TemporalType as T, TimeZoneKey, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    use std::borrow::Cow;

    let bounded = |n| {
        let storage = ValueTypeStorageLifetime::pure();
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, n).unwrap()),
                false,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&DataType::Utf8View, storage).unwrap(),
        )
        .unwrap()
    };
    let catalogue = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let start = Ref::STATEMENT_START;
    let zone = Ref::STATEMENT_TIME_ZONE;
    let locale = Ref::STATEMENT_LOCALE;
    let parameters = SemanticParameters::try_new([
        (
            start.id,
            Param::StatementStartUtc(StatementStartUtc::try_new(0, 0).unwrap()),
        ),
        (zone.id, Param::TimeZone(TimeZoneKey::UTC)),
        (locale.id, Param::Locale(TemporalLocale::Chinese)),
    ])
    .unwrap();
    let zoned = temporal_type(T::TimestampWithTimeZone(P::DEFAULT));
    let nanos = temporal_type(T::TimestampWithTimeZone(P::NANOSECONDS));
    let local = temporal_type(T::Timestamp(P::PICOSECONDS));
    let date = FunctionValueType::new(DataType::Date32, false);
    let text = FunctionValueType::new(DataType::Utf8View, false);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    let decimal = FunctionValueType::new(DataType::Decimal128(38, 2), false);

    for (name, inputs, result, environment) in [
        ("from_iso8601_date", vec![bounded(10)], date.clone(), vec![]),
        (
            "from_iso8601_timestamp",
            vec![bounded(20)],
            zoned.clone(),
            vec![zone],
        ),
        (
            "from_iso8601_timestamp_nanos",
            vec![bounded(30)],
            nanos.clone(),
            vec![zone],
        ),
        (
            "from_unixtime_nanos",
            vec![bigint],
            nanos.clone(),
            vec![zone],
        ),
        (
            "from_unixtime_nanos",
            vec![decimal],
            nanos.clone(),
            vec![zone],
        ),
        ("to_iso8601", vec![date], bounded(16), vec![]),
        ("to_iso8601", vec![local.clone()], bounded(35), vec![]),
        ("to_iso8601", vec![nanos], bounded(38), vec![]),
        (
            "parse_datetime",
            vec![bounded(12), bounded(10)],
            zoned.clone(),
            vec![start, zone, locale],
        ),
        (
            "format_datetime",
            vec![local, bounded(4)],
            text.clone(),
            vec![locale],
        ),
        (
            "format_datetime",
            vec![zoned, bounded(4)],
            text,
            vec![locale],
        ),
    ] {
        let arguments = inputs
            .into_iter()
            .map(|value_type| FunctionArgument::Value {
                value_type,
                constant: None,
            })
            .collect::<Vec<_>>();
        let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
        let bound = call.bind(&control).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(result.clone()),
            "{name}"
        );
        let mut exact = CallCase::scalar(
            name,
            &catalogue,
            CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            },
            &arguments,
        );
        exact.request.expected_result_type = Some(&result);
        exact.environment = &environment;
        exact.parameters = Cow::Borrowed(&parameters);
        let replay = exact.bind(&control).unwrap();
        assert_eq!(replay.selected, bound.selected, "{name}");
        let fresh = exact.prepare_fresh(&replay, &control).unwrap();
        let frozen = exact
            .prepare_frozen(&replay, fresh.call_contract().effects(), &control)
            .unwrap();
        let pair = PreparedCallPair::try_new(replay, fresh, frozen).unwrap();
        assert_eq!(
            pair.call_effects().environment.as_ref(),
            environment,
            "{name}"
        );
    }
}

#[test]
fn legacy_json_is_installed_with_nominal_paths_and_distinct_widths() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let names = [
        "is_json_scalar",
        "json_array_length",
        "json_array_get",
        "json_array_contains",
        "json_extract_scalar",
        "json_size",
    ];
    let control = CompileRecorder::new(None);
    let mut counts = [0; 6];
    for row in catalogue.public_function_overloads() {
        let Some(i) = names.iter().position(|&n| n == row.name) else {
            continue;
        };
        counts[i] += 1;
        let installed = catalogue
            .installed_overload_observed(
                row.function_id,
                FunctionKind::Scalar,
                row.overload_id,
                &control,
            )
            .unwrap();
        assert!(installed.checked_installation().is_some());
        if i >= 4 {
            assert!(row.argument_types.ends_with(", jsonpath"));
        }
        if i == 4 && row.argument_types.starts_with("varchar(x)") {
            assert_eq!(row.return_type, "varchar(x)");
        }
        if i == 3 && row.argument_types.starts_with("varchar(x), varchar") {
            assert_eq!(row.argument_types, "varchar(x), varchar(y)");
        }
    }
    assert_eq!(counts, [2, 2, 2, 8, 2, 2]);
}

#[test]
fn color_family_publishes_eight_overloads_and_replays_nominal_values() {
    use arrow_array::Int32Array;
    use novarocks_scalar_types::ValueLogicalType;

    let catalogue = shared_installed_builtin_owner_catalogue();
    let rows: Vec<_> = catalogue
        .public_function_overloads()
        .filter(|row| matches!(row.name, "color" | "render" | "rgb"))
        .collect();
    let expected = [
        ("color", "varchar(x)", "color"),
        ("color", "double, color, color", "color"),
        ("color", "double, double, double, color, color", "color"),
        ("rgb", "bigint, bigint, bigint", "color"),
        ("render", "varchar(x), color", "varchar(x+15)"),
        ("render", "bigint, color", "varchar(35)"),
        ("render", "double, color", "varchar(41)"),
        ("render", "boolean", "varchar(16)"),
    ];
    assert_eq!(rows.len(), expected.len());
    for (name, arguments, result) in expected {
        let public = rows
            .iter()
            .find(|row| row.name == name && row.argument_types == arguments)
            .unwrap_or_else(|| panic!("missing {name}({arguments})"));
        assert_eq!(public.return_type, result);
        assert!(public.deterministic);
    }

    let public = rows
        .iter()
        .find(|row| row.name == "color" && row.argument_types == "varchar(x)")
        .unwrap();
    let input: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("red"),
        None,
        Some("#f00"),
        Some("blue"),
    ]));
    let output: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(-2),
        None,
        Some(0xff0000),
        Some(-5),
    ]));
    let result =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::from_legacy_declared_projection(DataType::Utf8View, true),
        constant: None,
    }];
    let runtime = [EvaluatedArgument::Column(&input)];
    let expected = [
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::Value,
    ];
    for binding in [
        CallBinding::User("color"),
        CallBinding::Exact {
            function: public.function_id,
            overload: public.overload_id,
        },
    ] {
        let call = CallCase::scalar("color", &catalogue, binding, &arguments);
        let mut case = ScalarCase::new(
            call,
            expected.len(),
            &runtime,
            &result,
            Some(&output),
            &expected,
        );
        case.additional_selection = Some(&[0, 2]);
        check_scalar(&case).unwrap();
    }
}
