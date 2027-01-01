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

use arrow_schema::DataType;
use arrow_schema::Field;
use novarocks_builtin_functions::builtin_engine_function_catalog;
use novarocks_functions::*;
use novarocks_scalar_types::ValueLogicalType;
use std::sync::Arc;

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
            novarocks_functions::binding_test_control(),
        )
        .unwrap();
    catalog
        .validate_bound(
            &binding,
            request(arguments),
            novarocks_functions::binding_test_control(),
        )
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

#[test]
fn repeated_variables_select_owner_authorized_common_domains() {
    let catalog = builtin_engine_function_catalog();
    let arguments = [
        value(physical(DataType::Int32)),
        value(physical(DataType::Int64)),
    ];
    let binding = resolve_with_materialized_assignments("coalesce", &arguments);
    assert_eq!(output(&binding).data_type(), &DataType::Int64);
    assert!(
        catalog
            .validate_bound(
                &binding,
                request(&arguments),
                novarocks_functions::binding_test_control()
            )
            .is_err(),
        "the frozen consumer must see the converted full argument domains"
    );
    let arguments = [value(json()), value(json())];
    let binding = resolve("coalesce", FunctionKind::Scalar, &arguments);
    assert_eq!(output(&binding).logical_type(), ValueLogicalType::Json);
    let mut forged = binding;
    forged.selected.result_type = FunctionResultType::Scalar(physical(DataType::LargeBinary));
    assert!(
        catalog
            .validate_bound(
                &forged,
                request(&arguments),
                novarocks_functions::binding_test_control()
            )
            .is_err()
    );
}

fn resolve_with_materialized_assignments(
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    use novarocks_functions::PreparedCastRecipe;
    use novarocks_scalar_types::TrinoCastMode;

    let catalog = builtin_engine_function_catalog();
    let binding = catalog
        .resolve_bound_user(
            name,
            FunctionKind::Scalar,
            request(arguments),
            novarocks_functions::binding_test_control(),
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
                novarocks_functions::binding_test_control(),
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
            novarocks_functions::binding_test_control(),
        )
        .unwrap();
    binding
}

#[test]
fn user_binding_refuses_retired_nominal_family_conversions() {
    let catalog = builtin_engine_function_catalog();
    let largeint = || logical(DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt);
    let cases = [
        (
            "coalesce",
            vec![value(json()), value(physical(DataType::Utf8))],
        ),
        (
            "coalesce",
            vec![value(largeint()), value(physical(DataType::Int32))],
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
                    novarocks_functions::binding_test_control()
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
        assert!(
            catalog
                .resolve_bound_user(
                    "coalesce",
                    FunctionKind::Scalar,
                    request(&arguments),
                    novarocks_functions::binding_test_control()
                )
                .is_err()
        );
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
                novarocks_functions::binding_test_control()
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
                    "sum",
                    FunctionKind::Aggregate,
                    request(&arguments),
                    novarocks_functions::binding_test_control()
                )
                .is_err()
        );
    }
    let arguments = [value(logical(
        DataType::FixedSizeBinary(16),
        ValueLogicalType::LargeInt,
    ))];
    for (name, kind) in [
        ("sum", FunctionKind::Aggregate),
        ("multi_distinct_sum", FunctionKind::Aggregate),
    ] {
        let binding = if name == "multi_distinct_sum" {
            catalog
                .resolve_distinct_aggregate(
                    "sum",
                    request(&arguments),
                    novarocks_functions::binding_test_control(),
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
}

#[test]
fn legacy_json_text_bindings_keep_their_original_overloads_and_unavailable_implementations() {
    let catalog = builtin_engine_function_catalog();
    let control = novarocks_functions::binding_test_control();
    for (name, arity) in [
        ("get_json_bool", 2),
        ("get_json_int", 2),
        ("get_json_double", 2),
        ("get_json_string", 2),
        ("get_json_object", 2),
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
                    Err(novarocks_functions::FunctionSpecializationFailure::MissingPureImplementation(overload))
                        if overload == selected.selected.overload
                ),
                "{name}"
            );
        }
    }

    let path = logical(DataType::LargeBinary, ValueLogicalType::JsonPath);
    let [text, native] = [physical(DataType::Utf8View), json()].map(|source| {
        let args = [value(source.clone()), value(path.clone())];
        let bound = resolve("json_extract", FunctionKind::Scalar, &args);
        assert_eq!(
            bound.selected.argument_types[0],
            FunctionArgumentType::Value(source)
        );
        assert_eq!(
            bound.selected.argument_types[1],
            FunctionArgumentType::Value(path.clone())
        );
        assert_eq!(output(&bound), &json());
        bound
    });
    assert_ne!(text.selected.overload, native.selected.overload);
    let invalid_document = [
        value(physical(DataType::BinaryView)),
        value(physical(DataType::Utf8View)),
    ];
    assert!(matches!(
        catalog.resolve_bound_user(
            "get_json_string",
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
    let arguments = [value(json()), value(physical(DataType::Utf8))];
    for name in ["json_exists", "json_query"] {
        // SQL reaches these only as syntax, never by calling the name.
        assert!(matches!(
            catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                request(&arguments),
                novarocks_functions::binding_test_control()
            ),
            Err(FunctionBindingError::HiddenFunction)
        ));
    }
    {
        let name = "json_query";
        let binding = catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                request(&arguments),
                novarocks_functions::binding_test_control(),
            )
            .unwrap();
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
                .validate_bound(
                    &forged,
                    request(&arguments),
                    novarocks_functions::binding_test_control()
                )
                .is_err(),
            "{name}"
        );
    }
    for name in ["json_array", "json_object"] {
        assert!(catalog.definition(name, FunctionKind::Scalar).is_none());
        let arguments = [value(json())];
        assert!(matches!(
            catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                request(&arguments),
                novarocks_functions::binding_test_control()
            ),
            Err(FunctionBindingError::UnknownFunction)
        ));
    }
}

#[test]
fn json_accessor_overload_preserves_document_text_and_json_domains() {
    let mut overload = None;
    for source in [physical(DataType::Utf8), json()] {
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
    for source in [
        physical(DataType::LargeBinary),
        logical(DataType::LargeBinary, ValueLogicalType::Variant),
    ] {
        let arguments = [value(source), value(physical(DataType::Utf8))];
        assert!(matches!(
            builtin_engine_function_catalog().resolve_bound_user(
                "get_json_int",
                FunctionKind::Scalar,
                request(&arguments),
                novarocks_functions::binding_test_control(),
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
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
                novarocks_functions::binding_test_control(),
            )
            .unwrap();
        catalog
            .validate_bound(
                &binding,
                request,
                novarocks_functions::binding_test_control(),
            )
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
                novarocks_scalar_types::field_logical_type(item).unwrap(),
                ValueLogicalType::Physical
            );
        }
        let mut forged = binding;
        forged.selected.result_type = FunctionResultType::Scalar(physical(DataType::List(
            Arc::new(Field::new("item", DataType::LargeBinary, true)),
        )));
        assert!(
            catalog
                .validate_bound(
                    &forged,
                    request,
                    novarocks_functions::binding_test_control()
                )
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
                        novarocks_functions::binding_test_control(),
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
                        .validate_bound(
                            &forged,
                            request(&arguments),
                            novarocks_functions::binding_test_control()
                        )
                        .is_err()
                );
            }
        }
    }
}

#[test]
fn format_is_hidden_and_replays_the_complete_heterogeneous_row() {
    let catalog = builtin_engine_function_catalog();
    let row = physical(DataType::Struct(
        vec![
            Field::new("n", DataType::Int16, false),
            Field::new("amount", DataType::Decimal128(18, 4), true),
            Field::new("unknown", DataType::Null, true),
        ]
        .into(),
    ));
    let inputs = [value(physical(DataType::Utf8)), value(row.clone())];
    let control = novarocks_functions::binding_test_control();
    for name in ["format", "__format"] {
        assert!(
            catalog
                .resolve_bound_user(name, FunctionKind::Scalar, request(&inputs), control)
                .is_err()
        );
    }
    let id = FunctionId::try_new("builtin.scalar/__format/v1").unwrap();
    let binding = catalog
        .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request(&inputs), control)
        .unwrap();
    assert_eq!(
        binding.selected.argument_types[1],
        FunctionArgumentType::Value(row)
    );
    assert!(matches!(
        output(&binding).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ));
    catalog
        .validate_bound(&binding, request(&inputs), control)
        .unwrap();
}
