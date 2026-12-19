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

//! Exercise SQL binding adapters with analyzer-only inputs and original selected identities.

use super::*;

struct ShadowBindingResolver(FunctionBindingSelection);
impl FunctionBindingResolver for ShadowBindingResolver {
    fn resolve(
        &self,
        _: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        Ok(self.0.clone())
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        _: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if selected == &self.0 {
            Ok(())
        } else {
            Err(FunctionBindingError::NoMatchingOverload)
        }
    }
}

fn value_argument(
    data_type: DataType,
    nullable: bool,
    constant: Option<novarocks_functions::ConstantValue>,
) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(data_type, nullable),
        constant,
    }
}

fn test_i32_constant(value: i32) -> novarocks_functions::ConstantValue {
    let ty = FunctionValueType::new(DataType::Int32, false);
    novarocks_functions::ConstantValue::from_i32(
        Arc::new(ty.try_to_field("literal").unwrap()),
        ty,
        value,
        crate::constant::test_constant_policy(),
        novarocks_scalar_types::CompilePhase::Validate,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
}

fn resolve_exact_scalar(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    catalog
        .resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            &crate::compiler::SqlCompileControl::unbounded(),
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
fn json_output_domain_uses_bound_result_not_shadowed_function_spelling() {
    let builtin = test_metadata![Json].clone();
    let args = [value_argument(DataType::Utf8, false, None)];
    let bound = resolve_exact_scalar(&builtin, "json_parse", &args);
    assert_eq!(
        scalar_output_logical_type(&bound),
        Some(novarocks_catalog_types::schema::SqlType::Json)
    );

    let overload = FunctionOverloadId::try_new("test.shadow.json_parse/0/v1").unwrap();
    let mut selection = bound.selected.clone();
    selection.overload = overload.clone();
    selection.result_type =
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8, false));
    let declaration = FunctionBindingDeclaration::try_new(
        FunctionId::try_new("test.shadow/json_parse/v1").unwrap(),
        FunctionKind::Scalar,
        [FunctionOverloadDeclaration {
            effects: None,
            semantics: bound.semantics,
            identity: overload,
            argument_pattern: "(varchar...)->varchar".into(),
            result_pattern: "varchar".into(),
            aggregate: None,
        }],
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            FunctionDefinition::try_new_bound(
                "json_parse",
                FunctionVisibility::Public,
                declaration,
                Arc::new(ShadowBindingResolver(selection)),
            )
            .unwrap(),
        )
        .unwrap();
    let shadow = builder.seal().unwrap();
    let bound = resolve_exact_scalar(&shadow, "json_parse", &args);
    assert_eq!(scalar_result(&bound).data_type().clone(), DataType::Utf8);
    assert_eq!(scalar_output_logical_type(&bound), None);
}

#[test]
fn json_output_domain_uses_bound_identity_not_shadowed_function_spelling() {
    let builtin = test_metadata![Json].clone();
    let args = [value_argument(DataType::Utf8, false, None)];
    let bound = resolve_exact_scalar(&builtin, "json_parse", &args);
    assert_eq!(
        scalar_output_logical_type(&bound),
        Some(novarocks_catalog_types::schema::SqlType::Json)
    );

    let signatures = builtin
        .definition("json_parse", FunctionKind::Scalar)
        .unwrap()
        .binding_declaration()
        .unwrap()
        .overloads();
    let overloads = (0..signatures.len())
        .map(|index| {
            FunctionOverloadId::try_new(format!("test.shadow.json_parse/{index}/v1")).unwrap()
        })
        .collect::<Vec<_>>();
    let mut selection = bound.selected.clone();
    selection.overload = overloads[0].clone();
    selection.result_type =
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8, false));
    let declaration = FunctionBindingDeclaration::try_new(
        FunctionId::try_new("test.shadow/json_parse/v1").unwrap(),
        FunctionKind::Scalar,
        overloads
            .iter()
            .cloned()
            .zip(signatures)
            .map(|(identity, signature)| FunctionOverloadDeclaration {
                effects: None,
                semantics: bound.semantics,
                identity,
                argument_pattern: signature.argument_pattern.clone(),
                result_pattern: signature.result_pattern.clone(),
                aggregate: None,
            }),
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            FunctionDefinition::try_new_bound(
                "json_parse",
                FunctionVisibility::Public,
                declaration,
                Arc::new(ShadowBindingResolver(selection)),
            )
            .unwrap(),
        )
        .unwrap();
    let shadow = builder.seal().unwrap();
    let bound = resolve_exact_scalar(&shadow, "json_parse", &args);
    assert_eq!(scalar_result(&bound).data_type().clone(), DataType::Utf8);
    assert_eq!(scalar_output_logical_type(&bound), None);
}

#[test]
fn exact_scalar_nullability_is_owned_by_the_binding() {
    let catalog = test_metadata![Numeric, Value, Aggregate].clone();
    let nonnull = [value_argument(DataType::Int64, false, None)];
    let nullable = [value_argument(DataType::Int64, true, None)];
    assert!(!scalar_result(&resolve_exact_scalar(&catalog, "abs", &nonnull)).nullable());
    assert!(scalar_result(&resolve_exact_scalar(&catalog, "abs", &nullable)).nullable());

    let coalesce = [
        value_argument(DataType::Int64, true, None),
        value_argument(DataType::Int64, false, None),
    ];
    assert!(!scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &coalesce)).nullable());
    let all_nullable = [
        value_argument(DataType::Int64, true, None),
        value_argument(DataType::Int64, true, None),
    ];
    assert!(scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &all_nullable)).nullable());

    let count = catalog
        .resolve_bound_user(
            "count",
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments: &nonnull,
                logical_argument_count: 1,
            },
            &crate::compiler::SqlCompileControl::unbounded(),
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
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("sum binding");
    assert!(!aggregate_result_type(&count).nullable());
    assert!(aggregate_result_type(&sum).nullable());
}

#[test]
fn literal_dependent_dynamic_scalars_freeze_exact_result_shapes() {
    let catalog = test_metadata![Numeric].clone();
    let rounded = resolve_exact_scalar(
        &catalog,
        "round",
        &[
            value_argument(DataType::Decimal128(18, 6), false, None),
            value_argument(DataType::Int32, false, Some(test_i32_constant(2))),
        ],
    );
    assert_eq!(
        scalar_result(&rounded).data_type().clone(),
        DataType::Decimal128(19, 6)
    );
}

#[test]
fn distinct_selection_preserves_logical_arity_and_ordered_channels() {
    use novarocks_functions::AggregateSemantics::*;
    let catalog = sql_catalog![Aggregate];
    let control = crate::compiler::SqlCompileControl::unbounded();
    let args = [
        value_argument(DataType::Int64, true, None),
        value_argument(DataType::Int64, true, None),
    ];
    let select = |name, arity| {
        select_sql_aggregate(
            catalog,
            name,
            true,
            false,
            FunctionBindingRequest {
                arguments: &args[..arity],
                logical_argument_count: arity,
                expected_result_type: None,
            },
            &control,
        )
    };
    let one = select("count", 1).unwrap();
    let ordered = finish_sql_aggregate(catalog, one, true, false, &args, &control).unwrap();
    assert_eq!(ordered.aggregate_semantics(), Some(DistinctCount));
    assert_eq!(ordered.logical_argument_count, 1);
    assert_eq!(ordered.selected.argument_types.len(), 2);
    assert!(ordered.selected.aggregate.is_none());
    let pair = finish_sql_aggregate(
        catalog,
        select("count", 2).unwrap(),
        true,
        false,
        &args,
        &control,
    )
    .unwrap();
    assert_eq!(pair.logical_argument_count, 2);
    assert_eq!(pair.selected.argument_types.len(), 2);
    assert!(pair.selected.aggregate.is_some());
    assert_eq!(ordered.function_id, pair.function_id);
    assert_eq!(ordered.selected.overload, pair.selected.overload);
    assert_eq!(
        select("sum", 1).unwrap().aggregate_semantics(),
        Some(DistinctSum)
    );
    assert_eq!(
        select("avg", 1).unwrap().aggregate_semantics(),
        Some(DistinctAverage)
    );
    assert!(matches!(
        select("sum", 2),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

#[test]
fn aggregate_resolution_is_catalog_backed_and_exact() {
    let catalog = test_metadata![Aggregate].clone();
    let resolved = resolve_bound_aggregate(
        &catalog,
        "count",
        &[],
        &[],
        false,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("count star resolves");
    assert_eq!(
        resolved.overload.as_str(),
        "builtin.aggregate/count/()->i64 | (any)->i64"
    );
    assert!(resolved.argument_types.is_empty());
    assert_eq!(resolved.intermediate_type, DataType::Int64);
    assert_eq!(resolved.output_type, DataType::Int64);
    assert_eq!(resolved.state_format.as_str(), "novarocks/count/state-v1");
    assert!(matches!(
        resolve_bound_aggregate(
            &catalog,
            "map_agg",
            &[DataType::Int64],
            &[DataType::Int64],
            false,
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(FunctionResolutionError::NoMatchingSignature { .. })
    ));
    assert_eq!(
        resolve_bound_aggregate(
            &catalog,
            "not_an_aggregate",
            &[],
            &[],
            false,
            &crate::compiler::SqlCompileControl::unbounded()
        ),
        Err(FunctionResolutionError::UnknownFunction)
    );

    let std_user = resolve_bound_aggregate(
        &catalog,
        "std",
        &[DataType::Int64],
        &[DataType::Int64],
        false,
        &crate::compiler::SqlCompileControl::unbounded(),
    );
    assert_eq!(std_user, Err(FunctionResolutionError::HiddenFunction));
    let std_trusted = resolve_bound_aggregate(
        &catalog,
        "std",
        &[DataType::Int64],
        &[DataType::Int64],
        true,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("std alias resolves for trusted planning");
    assert_eq!(
        std_trusted.overload.as_str(),
        "builtin.aggregate/std/(any)->derived"
    );
    assert_eq!(std_trusted.intermediate_type, DataType::Binary);
    assert_eq!(std_trusted.output_type, DataType::Float64);
    assert_eq!(std_trusted.state_format.as_str(), "novarocks/std/state-v1");
}

#[test]
fn ordered_update_resolution_does_not_widen_logical_overloads() {
    let catalog = test_metadata![Aggregate].clone();
    assert!(matches!(
        resolve_bound_aggregate(
            &catalog,
            "array_agg",
            &[DataType::Utf8, DataType::Int64],
            &[DataType::Utf8, DataType::Int64],
            false,
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(FunctionResolutionError::NoMatchingSignature { .. })
    ));

    let arguments = [DataType::Utf8, DataType::Int64].map(|data_type| FunctionArgument::Value {
        value_type: FunctionValueType::new(data_type, true),
        constant: None,
    });
    let resolved = catalog
        .resolve_bound_user(
            "array_agg",
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                logical_argument_count: 1,
                arguments: &arguments,
                expected_result_type: None,
            },
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("selected array_agg overload accepts one physical ORDER BY channel");
    assert_eq!(
        resolved.selected.overload.as_str(),
        "builtin.aggregate/array_agg/(any)->derived"
    );
    assert_eq!(resolved.selected.argument_types.len(), 2);
    assert!(resolved.selected.aggregate.is_none());

    assert!(matches!(
        resolve_bound_aggregate(
            &catalog,
            "sum",
            &[DataType::Int64],
            &[DataType::Int64, DataType::Utf8],
            false,
            &crate::compiler::SqlCompileControl::unbounded(),
        ),
        Err(FunctionResolutionError::NoMatchingSignature { .. })
            | Err(FunctionResolutionError::BadSignature(_))
    ));
}

#[test]
fn abs_exact_bindings_freeze_same_input_and_output_widths() {
    let catalog = test_metadata![Numeric].clone();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let negate = novarocks_scalar_types::OperatorFunction::Negation.function_id();
    for input in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal128(18, 3),
    ] {
        for nullable in [false, true] {
            let input_type = FunctionValueType::new(input.clone(), nullable);
            let arguments = [FunctionArgument::Value {
                value_type: input_type.clone(),
                constant: None,
            }];
            let request = FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: 1,
            };
            let binding = resolve_exact_scalar(&catalog, "abs", &arguments);
            assert_eq!(scalar_result(&binding), &input_type);
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                &[FunctionArgumentType::Value(input_type.clone())]
            );
            catalog
                .validate_bound(&binding, request, &control)
                .expect("the frozen ABS profile must validate without changing the input type");

            let negation = catalog
                .resolve_bound_trusted_by_id(&negate, FunctionKind::Scalar, request, &control)
                .expect("the exact negation overload for this input");
            assert_eq!(scalar_result(&negation), &input_type);
        }
    }
}

#[test]
fn abs_exact_binding_rejects_a_stale_promoted_integer_result() {
    let catalog = test_metadata![Numeric].clone();
    for (input, retired_result) in [
        (
            DataType::Int8,
            FunctionValueType::new(DataType::Int16, true),
        ),
        (
            DataType::Int16,
            FunctionValueType::new(DataType::Int32, true),
        ),
        (
            DataType::Int32,
            FunctionValueType::new(DataType::Int64, true),
        ),
        (
            DataType::Int64,
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                novarocks_scalar_types::ValueLogicalType::LargeInt,
            )
            .unwrap(),
        ),
    ] {
        let arguments = [value_argument(input, true, None)];
        let mut binding = resolve_exact_scalar(&catalog, "abs", &arguments);
        binding.selected.result_type = FunctionResultType::Scalar(retired_result);
        assert!(
            catalog
                .validate_bound(
                    &binding,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .is_err(),
            "a stale promoted result must fail exact catalog validation before encoding"
        );
    }
}

#[test]
fn selected_builtin_row_effects_follow_exact_implementation_contract() {
    use novarocks_scalar_types::FunctionIntrinsicRowError as Own;
    let catalog = test_metadata![Text, Json, System, Mv].clone();
    for (name, arguments, expected) in [
        (
            "lower",
            vec![value_argument(DataType::Utf8, true, None)],
            Own::NoRowError,
        ),
        (
            "json_parse",
            vec![value_argument(DataType::Utf8, true, None)],
            Own::MayRaise,
        ),
        (
            "assert_true",
            vec![value_argument(DataType::Boolean, true, None)],
            Own::MayRaise,
        ),
        (
            "count_state_visible",
            vec![value_argument(DataType::Binary, false, None)],
            Own::MayRaise,
        ),
    ] {
        let bound = if name == "assert_true" {
            bind_assert_true(
                &catalog,
                &arguments,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap()
        } else {
            resolve_exact_scalar(&catalog, name, &arguments)
        };
        assert_eq!(bound.semantics.intrinsic_row_error, expected, "{name}");
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
    }
}

#[test]
fn array_ordering_binding_closes_comparator_domain() {
    use arrow::datatypes::Field;
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };

    let catalog = test_metadata![Collection].clone();
    let control = &crate::compiler::SqlCompileControl::unbounded();
    let list = |ty| DataType::List(Arc::new(Field::new_list_field(ty, true)));
    let row = |ty| DataType::Struct(vec![Field::new("x", ty, true)].into());
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int64, false),
                    Field::new("value", DataType::Int64, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    for item in [map.clone(), row(list(map))] {
        let arguments = [value_argument(list(item), true, None)];
        let request = FunctionBindingRequest {
            expected_result_type: None,
            arguments: &arguments,
            logical_argument_count: 1,
        };
        for name in ["array_sort", "array_min", "array_max"] {
            assert!(
                matches!(
                    catalog.resolve_bound_user(name, FunctionKind::Scalar, request, control),
                    Err(FunctionBindingError::NoMatchingOverload)
                ),
                "{name}"
            );
        }
    }

    let mut admitted = [
        DataType::Null,
        DataType::Int8,
        DataType::Date32,
        DataType::Decimal128(38, 2),
        DataType::Decimal256(60, 2),
        DataType::FixedSizeBinary(16),
        list(row(DataType::Int64)),
        row(list(DataType::Int64)),
    ]
    .map(|item| FunctionValueType::from_legacy_declared_projection(item, true))
    .to_vec();
    let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let storage = ValueTypeStorageLifetime::pure();
    admitted.push(
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone()).unwrap(),
            ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
        )
        .unwrap(),
    );
    for item in admitted {
        let storage = ValueTypeStorageLifetime::pure();
        let array = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::List(item.value_type().clone()),
                true,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&list(item.data_type().clone()), storage).unwrap(),
        )
        .unwrap();
        let arguments = [FunctionArgument::Value {
            value_type: array.clone(),
            constant: None,
        }];
        for name in ["array_sort", "array_min", "array_max"] {
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 1,
                    },
                    control,
                )
                .unwrap();
            let expected = if name == "array_sort" { &array } else { &item };
            assert_eq!(scalar_result(&bound), expected, "{name}");
        }
    }
}

#[test]
fn selected_collection_shapes_preserve_recursive_equality() {
    let catalog = test_metadata![Collection].clone();
    let list = |ty| DataType::List(Arc::new(arrow::datatypes::Field::new("item", ty, true)));
    for name in [
        "contains",
        "array_position",
        "array_remove",
        "array_distinct",
    ] {
        let mut arguments = vec![value_argument(
            list(DataType::Decimal256(60, 2)),
            true,
            None,
        )];
        if name != "array_distinct" {
            arguments.push(value_argument(DataType::Decimal256(60, 2), true, None));
        }
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
    }
    for name in ["contains", "array_position", "array_remove"] {
        let item = list(DataType::FixedSizeBinary(16));
        let arguments = [
            value_argument(list(item.clone()), true, None),
            value_argument(item, true, None),
        ];
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 2,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
    }
    for (name, types) in [
        ("flatten", vec![list(DataType::Int64)]),
        ("repeat", vec![DataType::Int64]),
        ("zip", vec![]),
        ("zip", vec![DataType::Int64]),
        ("map_entries", vec![DataType::Int64]),
    ] {
        let arguments = types
            .into_iter()
            .map(|ty| value_argument(ty, true, None))
            .collect::<Vec<_>>();
        assert!(
            catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len()
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .is_err(),
            "{name}"
        );
    }
    let arguments = [
        value_argument(list(DataType::Date32), true, None),
        value_argument(list(DataType::Date32), true, None),
    ];
    let bound = resolve_exact_scalar(&catalog, "arrays_overlap", &arguments);
    assert_eq!(
        bound.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
    );
}

mod selected_preparation;
