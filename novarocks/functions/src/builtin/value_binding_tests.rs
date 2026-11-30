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

//! Independent full-value-domain expectations for the actual builtin owner.

use super::*;
use arrow_schema::Field;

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
        .resolve_bound_user(
            name,
            kind,
            request(arguments),
            crate::binding_test_control(),
        )
        .unwrap();
    catalog
        .validate_bound(&binding, request(arguments), crate::binding_test_control())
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
        value(super::super::signature::declared_list(&key, true).unwrap()),
        value(super::super::signature::declared_list(&item, true).unwrap()),
    ];
    let binding = resolve("map", FunctionKind::Scalar, &arguments);
    let control = crate::binding_test_control();
    let catalog = crate::testkit::shared_installed_builtin_owner_catalogue();
    let entry = catalog
        .installed_overload_observed(
            &binding.function_id,
            binding.kind,
            &binding.selected.overload,
            control,
        )
        .unwrap();
    let (installed, _) = entry.checked_installation().unwrap();
    assert_eq!(installed.implementation.abi, crate::PureKernelAbi::ScalarV1);
    let admit = |selected| {
        entry.admit_selected_lifecycle_observed(
            selected,
            arguments.len(),
            crate::PureCallLifecycle::Scalar,
            control,
        )
    };
    admit(&binding.selected).unwrap();
    let mut unsupported = binding.selected.clone();
    unsupported.result_type = FunctionResultType::Scalar(
        super::super::signature::declared_map(&json(), &item, true).unwrap(),
    );
    assert!(matches!(
        admit(&unsupported),
        Err(FunctionBindingError::UnavailableImplementation(overload))
            if overload == unsupported.overload
    ));
}

#[test]
fn variant_typeof_keeps_exact_json_and_variant_domains_for_fresh_and_frozen_binding() {
    for nullable in [false, true] {
        for (carrier, domain) in [
            (DataType::LargeBinary, ValueLogicalType::Json),
            (DataType::LargeBinary, ValueLogicalType::Variant),
        ] {
            let ty = FunctionValueType::try_with_logical_type(carrier, nullable, domain).unwrap();
            let arguments = [value(ty.clone())];
            let binding = resolve("variant_typeof", FunctionKind::Scalar, &arguments);
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                &[FunctionArgumentType::Value(ty)]
            );
            assert_eq!(output(&binding), &physical(DataType::Utf8View));
        }
    }
}

#[test]
fn variant_typeof_rejects_plain_carriers_and_cannot_thaw_json_as_text() {
    let catalog = builtin_engine_function_catalog();
    let original = [value(json())];
    let binding = resolve("variant_typeof", FunctionKind::Scalar, &original);
    for carrier in [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::Null,
        DataType::Int64,
    ] {
        let arguments = [value(physical(carrier))];
        assert!(
            catalog
                .resolve_bound_user(
                    "variant_typeof",
                    FunctionKind::Scalar,
                    request(&arguments),
                    crate::binding_test_control()
                )
                .is_err()
        );
        assert!(
            catalog
                .validate_bound(&binding, request(&arguments), crate::binding_test_control())
                .is_err()
        );
    }
}
fn json_item(nullable: bool) -> Arc<Field> {
    Arc::new(
        Field::new("item", DataType::LargeBinary, nullable).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                novarocks_type_contract::NR_LOGICAL_TYPE_KEY.to_string(),
                "json".to_string(),
            )]),
        ),
    )
}

#[test]
fn repeated_variables_select_owner_authorized_common_domains() {
    let catalog = builtin_engine_function_catalog();
    let arguments = [
        value(physical(DataType::Int32)),
        value(physical(DataType::Int64)),
    ];
    for name in ["coalesce", "ifnull"] {
        let binding = resolve_with_materialized_assignments(name, &arguments);
        assert_eq!(output(&binding).data_type(), &DataType::Int64);
        assert!(
            catalog
                .validate_bound(&binding, request(&arguments), crate::binding_test_control())
                .is_err(),
            "the frozen consumer must see the converted full argument domains"
        );
    }
    let arguments = [value(json()), value(json())];
    let binding = resolve("coalesce", FunctionKind::Scalar, &arguments);
    assert_eq!(output(&binding).logical_type(), ValueLogicalType::Json);
    let mut forged = binding;
    forged.selected.result_type = FunctionResultType::Scalar(physical(DataType::LargeBinary));
    assert!(
        catalog
            .validate_bound(&forged, request(&arguments), crate::binding_test_control())
            .is_err()
    );
}

fn resolve_with_materialized_assignments(
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    use crate::PreparedCastRecipe;
    use novarocks_type_contract::TrinoCastMode;

    let catalog = builtin_engine_function_catalog();
    let binding = catalog
        .resolve_bound_user(
            name,
            FunctionKind::Scalar,
            request(arguments),
            crate::binding_test_control(),
        )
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
                crate::binding_test_control(),
            )
            .unwrap();
            assert_eq!(recipe.cast_mode(), Some(TrinoCastMode::Implicit));
            conversions += 1;
        }
        materialized.push(value(target.clone()));
    }
    assert!(conversions > 0);
    catalog
        .validate_bound(
            &binding,
            request(&materialized),
            crate::binding_test_control(),
        )
        .unwrap();
    binding
}

#[test]
fn user_binding_refuses_retired_nominal_family_conversions() {
    let catalog = builtin_engine_function_catalog();
    let largeint = || logical(DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt);
    let cases = [
        ("upper", vec![value(json())]),
        (
            "coalesce",
            vec![value(json()), value(physical(DataType::Utf8))],
        ),
        (
            "ifnull",
            vec![value(largeint()), value(physical(DataType::Int32))],
        ),
        (
            "bitwise_and",
            vec![value(largeint()), value(physical(DataType::Int64))],
        ),
        (
            "coalesce",
            vec![
                value(physical(DataType::List(json_item(true)))),
                value(physical(DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Utf8,
                    true,
                ))))),
            ],
        ),
    ];
    for (name, arguments) in cases {
        assert!(
            catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    request(&arguments),
                    crate::binding_test_control()
                )
                .is_err(),
            "{name}"
        );
    }
}

#[test]
fn undeclared_domains_do_not_gain_conversion_authority_from_carriers() {
    let catalog = builtin_engine_function_catalog();
    for other in [
        physical(DataType::FixedSizeBinary(16)),
        logical(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
    ] {
        let arguments = [
            value(logical(
                DataType::FixedSizeBinary(16),
                ValueLogicalType::LargeInt,
            )),
            value(other),
        ];
        for name in ["coalesce", "ifnull", "bitwise_and"] {
            assert!(
                catalog
                    .resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        request(&arguments),
                        crate::binding_test_control()
                    )
                    .is_err()
            );
        }
    }
    let arguments = [
        value(logical(DataType::LargeBinary, ValueLogicalType::Variant)),
        value(physical(DataType::LargeBinary)),
    ];
    assert!(
        catalog
            .resolve_bound_user(
                "coalesce",
                FunctionKind::Scalar,
                request(&arguments),
                crate::binding_test_control()
            )
            .is_err()
    );
}

#[test]
fn nested_common_domain_and_null_variable_targets_keep_exact_conversion_recipes() {
    let inputs = [
        value(physical(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int16,
            false,
        ))))),
        value(physical(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Int64,
            true,
        ))))),
    ];
    let binding = resolve_with_materialized_assignments("coalesce", &inputs);
    let DataType::List(child) = output(&binding).data_type() else {
        panic!("list result");
    };
    assert_eq!(child.data_type(), &DataType::Int64);
    assert!(child.is_nullable());
    assert_eq!(child.name(), "item");
    let nullable_json = json();
    let null = physical(DataType::Null);
    let binding =
        resolve_with_materialized_assignments("coalesce", &[value(null), value(nullable_json)]);
    assert_eq!(output(&binding).logical_type(), ValueLogicalType::Json);
    assert!(binding.selected.argument_types.iter().all(|argument| matches!(argument, FunctionArgumentType::Value(value) if value.logical_type() == ValueLogicalType::Json)));
}

#[test]
fn actual_ordinary_integer_widening_keeps_physical_targets() {
    let arguments = [
        value(physical(DataType::Utf8)),
        value(physical(DataType::Int16)),
    ];
    let binding = builtin_engine_function_catalog()
        .resolve_bound_user(
            "substring",
            FunctionKind::Scalar,
            request(&arguments),
            crate::binding_test_control(),
        )
        .unwrap();
    assert_eq!(
        binding.selected.argument_types[1],
        FunctionArgumentType::Value(physical(DataType::Int64))
    );
    let materialized = [arguments[0].clone(), value(physical(DataType::Int64))];
    builtin_engine_function_catalog()
        .validate_bound(
            &binding,
            request(&materialized),
            crate::binding_test_control(),
        )
        .unwrap();
}

#[test]
fn largeint_anchor_has_exact_domain_and_numeric_results_are_owner_declared() {
    let catalog = builtin_engine_function_catalog();
    for source in [
        physical(DataType::FixedSizeBinary(16)),
        logical(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
    ] {
        let arguments = [value(source)];
        assert!(
            catalog
                .resolve_bound_user(
                    "abs",
                    FunctionKind::Scalar,
                    request(&arguments),
                    crate::binding_test_control()
                )
                .is_err()
        );
        assert!(
            catalog
                .resolve_bound_user(
                    "sum",
                    FunctionKind::Aggregate,
                    request(&arguments),
                    crate::binding_test_control()
                )
                .is_err()
        );
    }
    let arguments = [value(logical(
        DataType::FixedSizeBinary(16),
        ValueLogicalType::LargeInt,
    ))];
    assert_eq!(
        catalog
            .resolve_bound_user(
                "abs",
                FunctionKind::Scalar,
                request(&arguments),
                crate::binding_test_control(),
            )
            .unwrap_err(),
        FunctionBindingError::NoMatchingOverload,
    );
    for (name, kind) in [
        ("sum", FunctionKind::Aggregate),
        ("multi_distinct_sum", FunctionKind::Aggregate),
    ] {
        let binding = if name == "multi_distinct_sum" {
            catalog
                .resolve_distinct_aggregate(
                    crate::aggregate_types::DistinctAggregate::Sum,
                    request(&arguments),
                    crate::binding_test_control(),
                )
                .unwrap()
        } else {
            resolve(name, kind, &arguments)
        };
        assert_eq!(output(&binding).logical_type(), ValueLogicalType::LargeInt);
        if name == "sum" {
            // The exact LARGEINT SUM state is a physical 76-digit decimal.
            assert_eq!(
                binding.selected.aggregate.unwrap().intermediate_type,
                FunctionValueType::new(DataType::Decimal256(76, 0), true)
            );
        } else if name == "multi_distinct_sum" {
            assert_eq!(
                binding.selected.aggregate.unwrap().intermediate_type,
                physical(DataType::Binary)
            );
        }
    }
    let abs_integer = resolve(
        "abs",
        FunctionKind::Scalar,
        &[value(physical(DataType::Int64))],
    );
    assert_eq!(output(&abs_integer), &physical(DataType::Int64));
}

#[test]
fn legacy_json_text_bindings_keep_their_original_overloads_and_unavailable_implementations() {
    let catalog = builtin_engine_function_catalog();
    let control = crate::binding_test_control();
    for (name, arity) in [
        ("get_json_bool", 2),
        ("get_variant_bool", 2),
        ("get_json_int", 2),
        ("get_variant_int", 2),
        ("get_json_double", 2),
        ("get_variant_double", 2),
        ("get_json_string", 2),
        ("get_variant_string", 2),
        ("get_json_object", 2),
        ("json_query", 2),
        ("json_exists", 2),
        ("json_length", 2),
        ("json_keys", 1),
    ] {
        let offsets = [
            value(physical(DataType::Utf8)),
            value(physical(DataType::Utf8)),
        ];
        let views = [
            value(physical(DataType::Utf8View)),
            value(physical(DataType::Utf8View)),
        ];
        let original = resolve(name, FunctionKind::Scalar, &offsets[..arity]);
        let canonical = resolve(name, FunctionKind::Scalar, &views[..arity]);
        assert_eq!(canonical.function_id, original.function_id, "{name}");
        assert_eq!(
            canonical.selected.overload, original.selected.overload,
            "{name}"
        );
        assert_eq!(
            &canonical.selected.argument_types[0],
            &FunctionArgumentType::Value(physical(DataType::Utf8View)),
            "{name}"
        );
        for selected in [&original, &canonical] {
            assert!(
                matches!(
                    catalog.pure_overload_declaration_observed(
                        &selected.function_id,
                        selected.kind,
                        &selected.selected.overload,
                        control,
                    ),
                    Err(crate::FunctionSpecializationFailure::MissingPureImplementation(overload))
                        if overload == selected.selected.overload
                ),
                "{name}"
            );
        }
    }

    let args = [
        value(physical(DataType::Utf8View)),
        value(physical(DataType::Utf8View)),
    ];
    assert!(matches!(
        catalog.resolve_bound_user(
            "json_extract",
            FunctionKind::Scalar,
            request(&args),
            control
        ),
        Err(FunctionBindingError::UnknownFunction)
    ));
    let invalid_document = [
        value(physical(DataType::BinaryView)),
        value(physical(DataType::Utf8View)),
    ];
    assert!(matches!(
        catalog.resolve_bound_user(
            "json_query",
            FunctionKind::Scalar,
            request(&invalid_document),
            control,
        ),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

#[test]
fn json_producer_domains_follow_exact_registered_owners() {
    let catalog = builtin_engine_function_catalog();
    for (name, arguments) in [
        ("json_parse", vec![value(physical(DataType::Utf8))]),
        ("json_scalar", vec![value(physical(DataType::Int64))]),
        (
            "json_query",
            vec![value(json()), value(physical(DataType::Utf8))],
        ),
    ] {
        let binding = resolve(name, FunctionKind::Scalar, &arguments);
        assert_eq!(
            output(&binding).logical_type(),
            ValueLogicalType::Json,
            "{name}"
        );
        assert_eq!(output(&binding).data_type(), &DataType::LargeBinary);
        let definition = catalog.definition_by_id(&binding.function_id).unwrap();
        assert!(
            definition
                .binding_declaration()
                .unwrap()
                .overloads()
                .iter()
                .any(|overload| overload.identity == binding.selected.overload
                    && overload.result_pattern.ends_with(";root=json"))
        );
        let mut forged = binding;
        forged.selected.result_type = FunctionResultType::Scalar(physical(DataType::LargeBinary));
        assert!(
            catalog
                .validate_bound(&forged, request(&arguments), crate::binding_test_control())
                .is_err(),
            "{name}"
        );
    }
    assert_eq!(
        super::builtin_disposition("to_json"),
        Some(super::BuiltinDisposition::Unavailable)
    );
    for name in ["parse_json", "json_array", "json_object", "to_json"] {
        assert!(catalog.definition(name, FunctionKind::Scalar).is_none());
        let arguments = [value(json())];
        assert!(matches!(
            catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                request(&arguments),
                crate::binding_test_control()
            ),
            Err(FunctionBindingError::UnknownFunction)
        ));
    }
}

#[test]
fn one_accessor_overload_preserves_document_text_json_and_variant_domains() {
    let mut overload = None;
    for source in [
        physical(DataType::Utf8),
        json(),
        logical(DataType::LargeBinary, ValueLogicalType::Variant),
    ] {
        let arguments = [value(source.clone()), value(physical(DataType::Utf8))];
        let binding = resolve("get_json_int", FunctionKind::Scalar, &arguments);
        assert_eq!(
            binding.selected.argument_types[0],
            FunctionArgumentType::Value(source)
        );
        assert_eq!(output(&binding), &physical(DataType::Int64));
        if let Some(expected) = &overload {
            assert_eq!(&binding.selected.overload, expected);
        } else {
            overload = Some(binding.selected.overload);
        }
    }
    let arguments = [
        value(physical(DataType::LargeBinary)),
        value(physical(DataType::Utf8)),
    ];
    assert!(
        builtin_engine_function_catalog()
            .resolve_bound_user(
                "get_json_int",
                FunctionKind::Scalar,
                request(&arguments),
                crate::binding_test_control()
            )
            .is_err()
    );
}

#[test]
fn ordered_array_aggregate_has_no_merge_state_and_preserves_final_json() {
    let catalog = builtin_engine_function_catalog();
    for ordered in [false, true] {
        let mut arguments = vec![value(json())];
        if ordered {
            arguments.push(value(physical(DataType::Int64)));
        }
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: 1,
            expected_result_type: None,
        };
        let binding = catalog
            .resolve_bound_user(
                "array_agg",
                FunctionKind::Aggregate,
                request,
                crate::binding_test_control(),
            )
            .unwrap();
        catalog
            .validate_bound(&binding, request, crate::binding_test_control())
            .unwrap();
        assert_eq!(output(&binding), &physical(DataType::List(json_item(true))));
        if ordered {
            assert!(binding.selected.aggregate.is_none());
        } else {
            let state = &binding
                .selected
                .aggregate
                .as_ref()
                .unwrap()
                .intermediate_type;
            assert_eq!(state.logical_type(), ValueLogicalType::Physical);
            let DataType::List(item) = state.data_type() else {
                panic!("state list");
            };
            assert_eq!(item.data_type(), &DataType::LargeBinary);
            assert_eq!(
                novarocks_type_contract::field_logical_type(item).unwrap(),
                ValueLogicalType::Physical
            );
        }
        let mut forged = binding;
        forged.selected.result_type = FunctionResultType::Scalar(physical(DataType::List(
            Arc::new(Field::new("item", DataType::LargeBinary, true)),
        )));
        assert!(
            catalog
                .validate_bound(&forged, request, crate::binding_test_control())
                .is_err()
        );
    }
}

#[test]
fn value_domain_aggregate_states_preserve_complete_source_identity() {
    for source in [
        json(),
        logical(DataType::LargeBinary, ValueLogicalType::Variant),
        physical(DataType::List(json_item(false))),
    ] {
        let arguments = [value(source.clone())];
        for name in ["min", "max", "any_value"] {
            if source.logical_type() == ValueLogicalType::Json && name != "any_value" {
                assert!(matches!(
                    builtin_engine_function_catalog().resolve_bound_user(
                        name,
                        FunctionKind::Aggregate,
                        request(&arguments),
                        crate::binding_test_control(),
                    ),
                    Err(FunctionBindingError::NoMatchingOverload)
                ));
                continue;
            }
            let binding = resolve(name, FunctionKind::Aggregate, &arguments);
            let mut expected = source.clone();
            expected = expected
                .with_nullable(true)
                .expect("valid function nullability declaration");
            assert_eq!(output(&binding), &expected);
            assert_eq!(
                binding
                    .selected
                    .aggregate
                    .as_ref()
                    .unwrap()
                    .intermediate_type,
                expected
            );
            let mut forged = binding;
            forged
                .selected
                .aggregate
                .as_mut()
                .unwrap()
                .intermediate_type = physical(source.data_type().clone());
            if source.logical_type() != ValueLogicalType::Physical {
                assert!(
                    builtin_engine_function_catalog()
                        .validate_bound(&forged, request(&arguments), crate::binding_test_control())
                        .is_err()
                );
            }
        }
    }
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
                crate::binding_test_control()
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
    let strings = [
        value(physical(DataType::Utf8)),
        value(physical(DataType::Utf8)),
    ];
    let text_literal = resolve("__array_literal", FunctionKind::Scalar, &strings);
    assert_eq!(
        output(&text_literal).data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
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
            .all(|argument| argument == &FunctionArgumentType::Value(physical(DataType::Utf8)))
    );
    assert!(
        catalog
            .validate_bound(
                &text_literal,
                request(&mixed),
                crate::binding_test_control()
            )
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
            .resolve_bound_user(
                "__array_literal",
                FunctionKind::Scalar,
                context,
                crate::binding_test_control(),
            )
            .unwrap();
        assert_eq!(output(&binding), output(&default));
        catalog
            .validate_bound(&binding, context, crate::binding_test_control())
            .unwrap();
        catalog
            .validate_bound(&binding, request(&[]), crate::binding_test_control())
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
                    crate::binding_test_control()
                ),
                Err(crate::FunctionBindingError::InvalidBinding(_))
            ));
        }
    }
    assert!(
        FunctionValueType::try_from_legacy_declared_projection(
            DataType::List(Arc::new(
                Field::new("item", DataType::Utf8, true).with_metadata(
                    std::collections::HashMap::<String, String>::from([(
                        novarocks_type_contract::NR_LOGICAL_TYPE_KEY.to_string(),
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
            crate::binding_test_control(),
        )
        .unwrap();
    let DataType::List(item) = output(&binding).data_type() else {
        panic!("list result");
    };
    assert_eq!(item.data_type(), &DataType::Int64);
    assert_eq!(
        novarocks_type_contract::field_logical_type(item).unwrap(),
        ValueLogicalType::Physical
    );
}

#[test]
fn transform_keeps_the_installed_lambda_and_arity_refusals_distinct() {
    let catalog = builtin_engine_function_catalog();
    let source = value(physical(DataType::List(json_item(true))));
    let lambda = |parameters: Vec<FunctionValueType>| FunctionArgument::Lambda {
        parameter_types: novarocks_type_contract::FunctionParameterTypes::from_pure_boxed(
            parameters.into_boxed_slice(),
        ),
        result_type: json(),
    };
    let arguments = [source.clone(), lambda(vec![json()])];
    let control = crate::binding_test_control();
    let binding = catalog
        .resolve_bound_user(
            "transform",
            FunctionKind::Scalar,
            request(&arguments),
            control,
        )
        .unwrap();
    assert_eq!(
        binding.selected.overload.as_str(),
        "builtin.scalar/transform/lambda-v1"
    );
    let installed = catalog
        .pure_overload_declaration_observed(
            &binding.function_id,
            FunctionKind::Scalar,
            &binding.selected.overload,
            control,
        )
        .unwrap();
    assert_eq!(
        installed.implementation().abi,
        crate::PureKernelAbi::HigherOrderV1
    );
    assert!(matches!(
        catalog.resolve_bound_user(
            "array_map",
            FunctionKind::Scalar,
            request(&arguments),
            control
        ),
        Err(FunctionBindingError::UnknownFunction)
    ));
    let wrong_arity = [source, lambda(vec![json(), json()])];
    assert!(matches!(
        catalog.resolve_bound_user(
            "transform",
            FunctionKind::Scalar,
            request(&wrong_arity),
            control
        ),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

fn variant_get_arguments(source: FunctionValueType, typed: bool) -> Vec<FunctionArgument> {
    let text = |raw| {
        let constant = super::constant_binding_tests::utf8(raw, false);
        FunctionArgument::Value {
            value_type: constant.value_type().clone(),
            constant: Some(constant),
        }
    };
    let mut args = vec![value(source), text("$.a")];
    if typed {
        args.push(text("bigint"));
    }
    args
}

#[test]
fn variant_get_json_text_and_nominal_inputs_keep_complete_fresh_and_frozen_domains() {
    let catalog = builtin_engine_function_catalog();
    for name in ["variant_get", "try_variant_get"] {
        for source in [
            physical(DataType::Utf8),
            physical(DataType::Utf8View),
            json(),
            logical(DataType::LargeBinary, ValueLogicalType::Variant),
        ] {
            for typed in [false, true] {
                let args = variant_get_arguments(source.clone(), typed);
                let binding = resolve(name, FunctionKind::Scalar, &args);
                assert_eq!(
                    binding.selected.argument_types[0],
                    FunctionArgumentType::Value(source.clone())
                );
                catalog
                    .validate_frozen_selection(
                        &binding.function_id,
                        binding.kind,
                        &binding.selected,
                        request(&args),
                        crate::binding_test_control(),
                    )
                    .unwrap();
                let expected = if typed {
                    physical(DataType::Int64)
                } else {
                    logical(DataType::LargeBinary, ValueLogicalType::Variant)
                };
                assert_eq!(output(&binding), &expected);
                // A binding for validated Json and a binding for ordinary text
                // must never be replayed against one another's original fact.
                if matches!(
                    source.logical_type(),
                    ValueLogicalType::Physical | ValueLogicalType::Json
                ) {
                    let other = if source.logical_type() == ValueLogicalType::Physical {
                        json()
                    } else {
                        physical(DataType::Utf8)
                    };
                    let foreign = variant_get_arguments(other, typed);
                    assert!(
                        catalog
                            .validate_frozen_selection(
                                &binding.function_id,
                                binding.kind,
                                &binding.selected,
                                request(&foreign),
                                crate::binding_test_control()
                            )
                            .is_err()
                    );
                }
            }
        }
    }
}

#[test]
fn variant_get_text_mode_does_not_admit_raw_bytes_wide_text_or_foreign_nominal_domains() {
    let catalog = builtin_engine_function_catalog();
    let rejected = [
        physical(DataType::Binary),
        physical(DataType::LargeBinary),
        physical(DataType::LargeUtf8),
        logical(DataType::Binary, ValueLogicalType::Hll),
        logical(DataType::Binary, ValueLogicalType::Bitmap),
        logical(DataType::Binary, ValueLogicalType::Percentile),
        logical(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
    ];
    for name in ["variant_get", "try_variant_get"] {
        for source in &rejected {
            for typed in [false, true] {
                let args = variant_get_arguments(source.clone(), typed);
                assert!(
                    catalog
                        .resolve_bound_user(
                            name,
                            FunctionKind::Scalar,
                            request(&args),
                            crate::binding_test_control()
                        )
                        .is_err(),
                    "{name}: {source:?}"
                );
            }
        }
    }
}

#[test]
fn higher_order_binding_closes_fixed_body_types_and_keeps_exact_overload() {
    let catalog = builtin_engine_function_catalog();
    let control = crate::binding_test_control();
    let source = physical(DataType::List(json_item(true)));
    let ordinary = value(source.clone());
    for (name, arity, body_type) in [
        ("filter", 1, DataType::Boolean),
        ("any_match", 1, DataType::Boolean),
        ("all_match", 1, DataType::Boolean),
        ("array_sort", 2, DataType::Int32),
    ] {
        let candidate = catalog
            .begin_higher_order_binding(name, 0, &ordinary, 1, arity, control)
            .unwrap();
        assert_eq!(candidate.collection_target(), &source);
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
            catalog.begin_higher_order_binding(name, 0, &ordinary, 0, arity, control),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn higher_order_binding_retains_generic_body_and_collection_members_at_finish() {
    let catalog = builtin_engine_function_catalog();
    let control = crate::binding_test_control();
    let input = physical(DataType::List(Arc::new(Field::new(
        "input-item",
        DataType::Int32,
        false,
    ))));
    let ordinary = value(input.clone());
    let candidate = catalog
        .begin_higher_order_binding("transform", 0, &ordinary, 1, 1, control)
        .unwrap();
    assert!(!candidate.parameter_types()[0].nullable());
    let body_type = json();
    let arguments = [
        ordinary,
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: body_type.clone(),
        },
    ];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&arguments), control)
        .unwrap();
    assert_eq!(output(&bound).child_at(0), Some(body_type));
    assert_eq!(output(&bound).nullable(), input.nullable());
    let other = build_builtin_engine_function_catalog().unwrap();
    assert!(matches!(
        other.finish_higher_order_binding(&candidate, request(&arguments), control),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    let forged = [
        arguments[0].clone(),
        FunctionArgument::Lambda {
            parameter_types: [FunctionValueType::new(DataType::Int32, true)].into(),
            result_type: json(),
        },
    ];
    assert_eq!(
        catalog.finish_higher_order_binding(&candidate, request(&forged), control),
        Err(FunctionBindingError::NoMatchingOverload),
    );
}

#[test]
fn higher_order_binding_retains_map_children_and_unknown_transformed_key() {
    let catalog = builtin_engine_function_catalog();
    let control = crate::binding_test_control();
    let input = FunctionValueType::from_legacy_declared_projection(
        DataType::Map(
            Arc::new(Field::new(
                "preserved-entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("preserved-key", DataType::Int32, false)),
                        json_item(true),
                    ]
                    .into(),
                ),
                false,
            )),
            true,
        ),
        false,
    );
    let ordinary = value(input.clone());
    let candidate = catalog
        .begin_higher_order_binding("transform_keys", 0, &ordinary, 1, 2, control)
        .unwrap();
    assert_eq!(candidate.parameter_types()[0], input.child_at(0).unwrap());
    assert_eq!(candidate.parameter_types()[1], input.child_at(1).unwrap());
    let arguments = [
        ordinary,
        FunctionArgument::Lambda {
            parameter_types: candidate.parameter_types().clone(),
            result_type: FunctionValueType::new(DataType::Null, true),
        },
    ];
    let bound = catalog
        .finish_higher_order_binding(&candidate, request(&arguments), control)
        .unwrap();
    let output = output(&bound);
    assert!(crate::builtin::map_lookup_core::has_uninhabited_map_key(
        output
    ));
    assert_eq!(output.child_at(1), input.child_at(1));
    let (DataType::Map(input_entries, _), DataType::Map(entries, sorted)) =
        (input.data_type(), output.data_type())
    else {
        panic!("Map result")
    };
    assert_eq!(entries.name(), input_entries.name());
    assert!(!sorted);
}
