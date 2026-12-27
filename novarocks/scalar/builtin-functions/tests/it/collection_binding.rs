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

use arrow_schema::{DataType, Field};
use novarocks_builtin_functions::{
    build_builtin_engine_function_catalog, builtin_engine_function_catalog,
};
use novarocks_functions::*;
use novarocks_scalar_types::{PureCompileControl, ValueLogicalType};
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        units: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}

pub(super) fn declared_list(
    item: &FunctionValueType,
    nullable: bool,
) -> Result<FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    let ty = novarocks_scalar_types::list_value_type_with_construction::<std::convert::Infallible>(
        &item.with_nullable(true)?,
        nullable,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        None,
    )
    .unwrap();
    Ok(ty)
}
pub(super) fn declared_map(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
) -> Result<FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    let storage = ValueTypeStorageLifetime::pure();
    let fields = vec![
        Field::new("key", key.data_type().clone(), false),
        Field::new("value", value.data_type().clone(), true),
    ];
    let layout = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.into()),
            false,
        )),
        false,
    );
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::Map {
                key: key.with_nullable(false)?.value_type().clone(),
                value: value.with_nullable(true)?.value_type().clone(),
            },
            nullable,
            storage.clone(),
        )?,
        ValueLayout::try_new(&layout, storage)?,
    )
}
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
            &Control,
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
fn two_stage_collection_selection_keeps_all_eight_installed_overloads() {
    let catalog = builtin_engine_function_catalog();
    let integer = FunctionValueType::new(DataType::Int32, false);
    let list = FunctionValueType::new(
        DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Int32,
            true,
        ))),
        false,
    );
    let map = FunctionValueType::new(
        DataType::Map(
            Arc::new(arrow_schema::Field::new(
                "entries",
                DataType::Struct(
                    [
                        Arc::new(arrow_schema::Field::new("key", DataType::Int32, false)),
                        Arc::new(arrow_schema::Field::new("value", DataType::Int32, true)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
        false,
    );
    let boolean = FunctionValueType::new(DataType::Boolean, false);
    let control = &Control;
    for (name, value, arity, body) in [
        ("any_match", &list, 1, &boolean),
        ("all_match", &list, 1, &boolean),
        ("filter", &list, 1, &boolean),
        ("transform", &list, 1, &integer),
        ("array_sort", &list, 2, &integer),
        ("map_filter", &map, 2, &boolean),
        ("transform_keys", &map, 2, &integer),
        ("transform_values", &map, 2, &integer),
    ] {
        let argument = FunctionArgument::Value {
            value_type: value.clone(),
            constant: None,
        };
        let candidate = catalog
            .begin_higher_order_binding(name, std::slice::from_ref(&argument), 1, &[arity], control)
            .unwrap();
        assert_eq!(candidate.parameter_types().len(), arity);
        let arguments = [
            FunctionArgument::Value {
                value_type: candidate.collection_targets()[0].clone(),
                constant: None,
            },
            FunctionArgument::Lambda {
                parameter_types: candidate.parameter_types().clone(),
                result_type: body.clone(),
            },
        ];
        let selected = catalog
            .finish_higher_order_binding(
                &candidate,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 2,
                    expected_result_type: None,
                },
                control,
            )
            .unwrap();
        assert_eq!(&selected.selected.overload, candidate.overload());
        assert_eq!(
            selected.admitted_execution_abi,
            Some(novarocks_functions::PureKernelAbi::HigherOrderV1)
        );
    }
}
#[test]
fn array_ordering_binding_closes_comparator_domain() {
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };

    let catalog = build_builtin_engine_function_catalog().unwrap();
    let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
    let row = |ty| DataType::Struct(vec![arrow_schema::Field::new("x", ty, true)].into());
    let map = DataType::Map(
        Arc::new(arrow_schema::Field::new(
            "entries",
            DataType::Struct(
                vec![
                    arrow_schema::Field::new("key", DataType::Int64, false),
                    arrow_schema::Field::new("value", DataType::Int64, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    for ty in [map.clone(), row(list(map))] {
        for name in ["array_sort", "array_min", "array_max"] {
            let arguments = [value_argument(list(ty.clone()), true, None)];
            assert!(
                matches!(
                    catalog.resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: arguments.len(),
                        },
                        &Control,
                    ),
                    Err(FunctionBindingError::NoMatchingOverload)
                ),
                "{name}"
            );
        }
    }
    let mut supported = [
        DataType::Null,
        DataType::Int8,
        DataType::Date32,
        DataType::Decimal128(38, 2),
        DataType::FixedSizeBinary(16),
        list(row(DataType::Int64)),
        row(list(DataType::Int64)),
    ]
    .into_iter()
    .map(|item| FunctionValueType::from_legacy_declared_projection(item, true))
    .collect::<Vec<_>>();
    for temporal in [
        TemporalType::TimeWithTimeZone(TemporalPrecision::PICOSECONDS),
        TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS),
    ] {
        let storage = ValueTypeStorageLifetime::pure();
        supported.push(
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone())
                    .unwrap(),
                ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
            )
            .unwrap(),
        );
    }
    for item in supported {
        let array = declared_list(&item, true).unwrap();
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
                    &Control,
                )
                .unwrap();
            let expected = if name == "array_sort" { &array } else { &item };
            assert_eq!(scalar_result(&bound), expected, "{name}");
        }
    }
}

#[test]
fn selected_collection_shapes_preserve_recursive_equality() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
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
                &Control,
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
                &Control,
            )
            .unwrap();
    }
    for (name, types) in [
        ("flatten", vec![list(DataType::Int64)]),
        ("repeat", vec![DataType::Int64]),
        ("zip", vec![]),
        ("zip", vec![DataType::Int64]),
        ("zip", vec![list(DataType::Int64)]),
        ("zip", vec![list(DataType::Int64); 6]),
        ("array_intersect", vec![list(DataType::Int64)]),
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
                    &Control
                )
                .is_err(),
            "{name}"
        );
    }
    for name in ["contains_sequence", "arrays_overlap"] {
        let arguments = [
            value_argument(list(DataType::Int32), true, None),
            value_argument(list(DataType::Int64), true, None),
        ];
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        for arg in bound.selected.argument_types.iter() {
            let FunctionArgumentType::Value(arg) = arg else {
                panic!("array predicate argument")
            };
            assert_eq!(arg.data_type(), &list(DataType::Int64));
        }
        let incompatible = [
            value_argument(list(DataType::Date32), true, None),
            value_argument(list(DataType::Utf8), true, None),
        ];
        assert!(matches!(
            catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &incompatible,
                    logical_argument_count: 2
                },
                &Control,
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}
#[test]
fn selected_array_domain_is_checked_after_argument_widening() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
    for name in ["contains", "array_position", "array_remove"] {
        let arguments = [
            value_argument(list(DataType::Int64), true, None),
            value_argument(DataType::Decimal256(60, 2), true, None),
        ];
        assert!(
            catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 2
                    },
                    &Control
                )
                .is_err(),
            "{name}"
        );
    }
}
#[test]
fn selected_array_ordering_retains_null_only_and_empty_profiles() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
    for name in ["array_sort", "array_min", "array_max"] {
        let arguments = vec![value_argument(list(DataType::Null), true, None)];
        let bound = resolve_exact_scalar(&catalog, name, &arguments);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                },
                &Control,
            )
            .unwrap();
        assert_eq!(
            bound.semantics.intrinsic_row_error,
            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
        );
    }
}
fn value(ty: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }
}
fn physical(carrier: DataType) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(carrier, true)
}
fn logical(carrier: DataType, domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap()
}
fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}
fn resolve(
    name: &str,
    kind: FunctionKind,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    let catalog = builtin_engine_function_catalog();
    let binding = catalog
        .resolve_bound_user(name, kind, request(arguments), &Control)
        .unwrap();
    catalog
        .validate_bound(&binding, request(arguments), &Control)
        .unwrap();
    binding
}
fn output(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(output) = &binding.selected.result_type else {
        panic!("scalar result");
    };
    output
}
fn json() -> FunctionValueType {
    logical(DataType::LargeBinary, ValueLogicalType::Json)
}

#[test]
fn sealed_map_key_profile_retains_the_original_comparable_domain() {
    let key = physical(DataType::Utf8);
    let item = physical(DataType::Int64);
    let arguments = [
        value(declared_list(&key, true).unwrap()),
        value(declared_list(&item, true).unwrap()),
    ];
    let binding = resolve_with_materialized_assignments("map", &arguments);
    let control = &Control;
    let catalog = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let entry = catalog
        .installed_overload_observed(
            &binding.function_id,
            binding.kind,
            &binding.selected.overload,
            control,
        )
        .unwrap();
    let installed = entry.checked_installation().unwrap().identity();
    assert_eq!(
        installed.implementation.abi,
        novarocks_functions::PureKernelAbi::ScalarV1
    );
    let admit = |selected| {
        entry.admit_selected_lifecycle_observed(
            selected,
            arguments.len(),
            novarocks_functions::PureCallLifecycle::Scalar,
            control,
        )
    };
    admit(&binding.selected).unwrap();
    let mut unsupported = binding.selected.clone();
    unsupported.result_type =
        FunctionResultType::Scalar(declared_map(&json(), &item, true).unwrap());
    assert!(matches!(
        admit(&unsupported),
        Err(FunctionBindingError::UnavailableImplementation(overload))
            if overload == unsupported.overload
    ));
}

fn json_item(nullable: bool) -> Arc<Field> {
    Arc::new(
        Field::new("item", DataType::LargeBinary, nullable).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_string(),
                "json".to_string(),
            )]),
        ),
    )
}

fn resolve_with_materialized_assignments(
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    use novarocks_functions::PreparedCastRecipe;
    use novarocks_scalar_types::TrinoCastMode;

    let catalog = builtin_engine_function_catalog();
    let binding = catalog
        .resolve_bound_user(name, FunctionKind::Scalar, request(arguments), &Control)
        .unwrap();
    let mut materialized = Vec::new();
    let mut conversions = 0;
    for (source, target) in arguments.iter().zip(&binding.selected.argument_types) {
        let (
            FunctionArgument::Value {
                value_type: source, ..
            },
            FunctionArgumentType::Value(target),
        ) = (source, target)
        else {
            panic!("value arguments");
        };
        if source != target {
            let recipe = PreparedCastRecipe::try_new_trino(
                source,
                target,
                TrinoCastMode::Implicit,
                &Control,
            )
            .unwrap();
            assert_eq!(recipe.cast_mode(), Some(TrinoCastMode::Implicit));
            conversions += 1;
        }
        materialized.push(value(target.clone()));
    }
    assert!(conversions > 0);
    catalog
        .validate_bound(&binding, request(&materialized), &Control)
        .unwrap();
    binding
}

#[test]
fn array_literal_and_sortby_preserve_complete_json_child_identity() {
    let arguments = [value(json()), value(json())];
    let literal = resolve("__array_literal", FunctionKind::Scalar, &arguments);
    assert_eq!(
        output(&literal),
        &physical(DataType::List(json_item(true)))
            .with_nullable(false)
            .unwrap()
    );
    assert!(!output(&literal).nullable());
    let mixed = [value(json()), value(physical(DataType::LargeBinary))];
    let catalog = builtin_engine_function_catalog();
    for arguments in [mixed.clone(), [mixed[1].clone(), mixed[0].clone()]] {
        assert!(matches!(
            catalog.resolve_bound_user(
                "__array_literal",
                FunctionKind::Scalar,
                request(&arguments),
                &Control
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
    let strings = [
        value(physical(DataType::Utf8)),
        value(physical(DataType::Utf8)),
    ];
    let text_literal = resolve_with_materialized_assignments("__array_literal", &strings);
    assert_eq!(
        output(&text_literal).data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true)))
    );
    assert_eq!(
        output(&text_literal).child_at(0).unwrap().logical_type(),
        ValueLogicalType::Physical
    );
    assert!(!output(&text_literal).nullable());
    assert!(
        text_literal
            .selected
            .argument_types
            .iter()
            .all(|argument| argument == &FunctionArgumentType::Value(physical(DataType::Utf8View)))
    );
    assert!(
        catalog
            .validate_bound(&text_literal, request(&mixed), &Control)
            .is_err()
    );
}

#[test]
fn array_constructor_infers_independently_of_outer_expected_type_and_rejects_forged_selection() {
    let catalog = builtin_engine_function_catalog();
    let default = resolve("__array_literal", FunctionKind::Scalar, &[]);
    assert_eq!(
        output(&default).data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Null, true)))
    );
    assert!(!output(&default).nullable());
    let expected =
        FunctionValueType::from_legacy_declared_projection(DataType::List(json_item(false)), false);
    let conflicting = FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
        false,
    );
    for outer in [
        expected.clone(),
        conflicting,
        physical(DataType::Utf8),
        json(),
    ] {
        let context = FunctionBindingRequest {
            expected_result_type: Some(&outer),
            ..request(&[])
        };
        let binding = catalog
            .resolve_bound_user("__array_literal", FunctionKind::Scalar, context, &Control)
            .unwrap();
        assert_eq!(output(&binding), output(&default));
        catalog.validate_bound(&binding, context, &Control).unwrap();
        catalog
            .validate_bound(&binding, request(&[]), &Control)
            .unwrap();
        let mut forged = binding;
        forged.selected.result_type = FunctionResultType::Scalar(outer);
        for expected_result_type in [None, Some(&expected)] {
            assert!(matches!(
                catalog.validate_bound(
                    &forged,
                    FunctionBindingRequest {
                        expected_result_type,
                        ..request(&[])
                    },
                    &Control
                ),
                Err(novarocks_functions::FunctionBindingError::InvalidBinding(_))
            ));
        }
    }
    assert!(
        FunctionValueType::try_from_legacy_declared_projection(
            DataType::List(Arc::new(
                Field::new("item", DataType::Utf8, true).with_metadata(
                    std::collections::HashMap::<String, String>::from([(
                        novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_string(),
                        "variant".to_string(),
                    )]),
                ),
            )),
            false,
            ValueLogicalType::Physical,
        )
        .is_err()
    );
    let arguments = [value(physical(DataType::Int64))];
    let binding = catalog
        .resolve_bound_user(
            "__array_literal",
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: Some(&expected),
                ..request(&arguments)
            },
            &Control,
        )
        .unwrap();
    let DataType::List(item) = output(&binding).data_type() else {
        panic!("list result");
    };
    assert_eq!(item.data_type(), &DataType::Int64);
    assert_eq!(
        novarocks_scalar_types::field_logical_type(item).unwrap(),
        ValueLogicalType::Physical
    );
}
#[test]
fn higher_order_binding_closes_fixed_body_types_and_keeps_exact_overload() {
    let catalog = builtin_engine_function_catalog();
    let control = &Control;
    let source = physical(DataType::List(json_item(true)));
    let ordinary = value(source.clone());
    for (name, arity, body_type) in [
        ("filter", 1, DataType::Boolean),
        ("any_match", 1, DataType::Boolean),
        ("none_match", 1, DataType::Boolean),
        ("array_first", 1, DataType::Boolean),
        ("all_match", 1, DataType::Boolean),
        ("array_sort", 2, DataType::Int32),
    ] {
        let candidate = catalog
            .begin_higher_order_binding(name, std::slice::from_ref(&ordinary), 1, &[arity], control)
            .unwrap();
        assert_eq!(
            candidate.collection_targets(),
            std::slice::from_ref(&source)
        );
        assert_eq!(candidate.parameter_types().len(), arity);
        for child in candidate.parameter_types() {
            assert_eq!(Some(child.clone()), source.child_at(0));
        }
        let arguments = |carrier| {
            [
                ordinary.clone(),
                FunctionArgument::Lambda {
                    parameter_types: candidate.parameter_types().clone(),
                    result_type: FunctionValueType::new(carrier, true),
                },
            ]
        };
        for wrong in [DataType::Null, DataType::Int64] {
            assert_eq!(
                catalog.finish_higher_order_binding(
                    &candidate,
                    request(&arguments(wrong)),
                    control
                ),
                Err(FunctionBindingError::NoMatchingOverload),
                "{name}",
            );
        }
        let args = arguments(body_type);
        let selected = catalog
            .finish_higher_order_binding(&candidate, request(&args), control)
            .unwrap();
        assert_eq!(&selected.function_id, candidate.function_id());
        assert_eq!(&selected.selected.overload, candidate.overload());
        catalog
            .validate_frozen_selection(
                &selected.function_id,
                selected.kind,
                &selected.selected,
                request(&args),
                control,
            )
            .unwrap();
        assert!(matches!(
            catalog.begin_higher_order_binding(
                name,
                std::slice::from_ref(&ordinary),
                0,
                &[arity],
                control
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn actual_scalar_catalog_replay_refuses_child_null_drift_in_both_directions() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    for nullable in [false, true] {
        let list = |item_null| {
            FunctionValueType::new(
                DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    DataType::Int64,
                    item_null,
                ))),
                false,
            )
        };
        let args = [FunctionArgument::Value {
            value_type: list(nullable),
            constant: None,
        }];
        let bound = resolve("cardinality", FunctionKind::Scalar, &args);
        catalog
            .validate_bound(
                &bound,
                FunctionBindingRequest {
                    arguments: &args,
                    logical_argument_count: 1,
                    expected_result_type: None,
                },
                &Control,
            )
            .unwrap();
        let mut changed = bound.clone();
        let mut declarations = changed.selected.argument_types.as_slice().to_vec();
        declarations[0] = FunctionArgumentType::Value(list(!nullable));
        changed.selected.argument_types =
            novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                declarations.into_boxed_slice(),
            );
        assert_eq!(bound.selected.result_type, changed.selected.result_type);
        assert!(
            catalog
                .validate_bound(
                    &changed,
                    FunctionBindingRequest {
                        arguments: &args,
                        logical_argument_count: 1,
                        expected_result_type: None
                    },
                    &Control
                )
                .is_err(),
            "nullable={nullable}"
        );
    }
}

#[test]
fn higher_order_binding_rechecks_both_zip_targets_and_the_original_body_position() {
    let catalog = builtin_engine_function_catalog();
    let left = value(physical(DataType::List(json_item(true))));
    let right = value(physical(DataType::List(std::sync::Arc::new(
        arrow_schema::Field::new("item", DataType::Int64, false),
    ))));
    let inputs = [left.clone(), right.clone()];
    let candidate = catalog
        .begin_higher_order_binding("zip_with", &inputs, 2, &[2], &Control)
        .unwrap();
    assert_eq!(
        candidate.parameter_types()[0].logical_type(),
        ValueLogicalType::Json
    );
    assert!(candidate.parameter_types()[1].nullable());
    let body = FunctionArgument::Lambda {
        parameter_types: candidate.parameter_types().clone(),
        result_type: FunctionValueType::new(DataType::Int64, true),
    };
    let mut args = [left.clone(), right, body];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&args), &Control)
        .unwrap();
    catalog
        .validate_frozen_selection(
            &bound.function_id,
            bound.kind,
            &bound.selected,
            request(&args),
            &Control,
        )
        .unwrap();
    args[1] = left;
    assert!(
        catalog
            .finish_higher_order_binding(&candidate, request(&args), &Control)
            .is_err()
    );
    assert!(
        catalog
            .validate_frozen_selection(
                &bound.function_id,
                bound.kind,
                &bound.selected,
                request(&args),
                &Control
            )
            .is_err()
    );
    args.swap(1, 2);
    assert!(
        catalog
            .finish_higher_order_binding(&candidate, request(&args), &Control)
            .is_err()
    );
}

#[test]
fn reduce_higher_order_binding_rechecks_the_two_original_callbacks() {
    let catalog = builtin_engine_function_catalog();
    let inputs = [
        value(physical(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int64,
            true,
        ))))),
        value(physical(DataType::Int32)),
    ];
    for shape in [&[2][..], &[1, 2], &[2, 2]] {
        assert!(matches!(
            catalog.begin_higher_order_binding("reduce", &inputs, 2, shape, &Control),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
    let mut candidate = catalog
        .begin_higher_order_binding("reduce", &inputs, 2, &[2, 1], &Control)
        .unwrap();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &Control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let state = physical(DataType::Int64);
    assert!(candidate.refine_lambda_state(&state, &mut work).unwrap());
    assert!(!candidate.refine_lambda_state(&state, &mut work).unwrap());
    assert_eq!(candidate.collection_targets()[1], state);
    assert_eq!(candidate.result_parameters().unwrap()[0], state);
    work.finish().unwrap();
    let mut args = [
        inputs[0].clone(),
        value(state.clone()),
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: state.clone(),
        },
        FunctionArgument::Lambda {
            parameter_types: candidate.result_parameters().unwrap().clone(),
            result_type: physical(DataType::Boolean),
        },
    ];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&args), &Control)
        .unwrap();
    assert_eq!(scalar_result(&bound).data_type(), &DataType::Boolean);
    catalog
        .validate_frozen_selection(
            &bound.function_id,
            bound.kind,
            &bound.selected,
            request(&args),
            &Control,
        )
        .unwrap();
    args.swap(2, 3);
    assert!(
        catalog
            .validate_frozen_selection(
                &bound.function_id,
                bound.kind,
                &bound.selected,
                request(&args),
                &Control
            )
            .is_err()
    );
    assert!(
        catalog
            .finish_higher_order_binding(&candidate, request(&args), &Control)
            .is_err()
    );
}
