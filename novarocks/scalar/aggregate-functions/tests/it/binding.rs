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

use arrow_schema::{DataType, Field};
use novarocks_functions::{
    AggregateOverloadIdentity, AggregateSemantics, FunctionArgument, FunctionBindingError,
    FunctionBindingRequest, FunctionBindingResolver, FunctionKind, FunctionResolutionError,
    FunctionResultType, FunctionValueType, binding_test_control, resolve_bound_aggregate,
    signature::{declared_list, declared_struct},
    testkit::aggregate_resolver,
};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
    ValueTypeStorageLifetime,
};

use crate::catalogue::{build_builtin_engine_function_catalog, builtin_engine_function_catalog};

fn value(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

#[test]
fn original_builtin_state_law_matches_signature_port_declaration_and_selection() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    for (name, expected) in [
        (
            "count",
            AggregateStateArgumentContract::ValueRootNullabilityIndependent,
        ),
        (
            "min",
            AggregateStateArgumentContract::ValueRootNullabilityIndependent,
        ),
        (
            "max",
            AggregateStateArgumentContract::ValueRootNullabilityIndependent,
        ),
        ("sum", AggregateStateArgumentContract::ExactSignature),
    ] {
        let args = [value(FunctionValueType::from_legacy_declared_projection(
            DataType::Int64,
            true,
        ))];
        let binding = catalog
            .resolve_bound_user(
                name,
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &args,
                    logical_argument_count: 1,
                },
                binding_test_control(),
            )
            .unwrap();
        let definition = catalog.definition_by_id(&binding.function_id).unwrap();
        let overload = AggregateOverloadIdentity::from(&binding.selected.overload);
        let original = aggregate_resolver(definition);
        assert_eq!(
            original.state_argument_contract(&overload).unwrap(),
            expected
        );
        assert_eq!(
            binding
                .selected
                .aggregate
                .as_ref()
                .unwrap()
                .state_argument_contract,
            expected
        );
        let declared = definition
            .binding_declaration()
            .unwrap()
            .overloads()
            .iter()
            .find(|candidate| candidate.identity == binding.selected.overload)
            .unwrap();
        assert_eq!(
            declared.aggregate.as_ref().unwrap().state_argument_contract,
            expected
        );
        let foreign = AggregateOverloadIdentity::try_new("test/foreign-state-law/v1").unwrap();
        assert!(matches!(
            original.state_argument_contract(&foreign),
            Err(FunctionResolutionError::BadSignature(_))
        ));
    }
}

#[test]
fn arbitrary_binds_its_own_name_to_the_any_value_call() {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    for value_type in [
        FunctionValueType::from_legacy_declared_projection(DataType::Int64, true),
        FunctionValueType::from_legacy_declared_projection(DataType::Utf8, true),
        declared_list(
            &FunctionValueType::from_legacy_declared_projection(DataType::Int64, true),
            true,
        )
        .unwrap(),
    ] {
        let args = [value(value_type)];
        let [any_value, arbitrary] = ["any_value", "arbitrary"].map(|name| {
            let bound = catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &args,
                        logical_argument_count: 1,
                    },
                    binding_test_control(),
                )
                .unwrap();
            assert_eq!(
                bound.function_id.as_str(),
                format!("builtin.aggregate/{name}/v1")
            );
            assert_eq!(
                bound.selected.overload.as_str(),
                format!("builtin.aggregate/{name}/(any)->derived")
            );
            assert_eq!(
                bound.aggregate_semantics(),
                Some(AggregateSemantics::AnyValue)
            );
            bound.selected
        });
        assert_eq!(arbitrary.argument_types, any_value.argument_types);
        assert_eq!(arbitrary.result_type, any_value.result_type);
        let [any_value, arbitrary] =
            [any_value, arbitrary].map(|selected| selected.aggregate.unwrap());
        assert_eq!(arbitrary.intermediate_type, any_value.intermediate_type);
    }
}

#[test]
fn aggregate_resolution_is_catalog_backed_and_exact() {
    let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
    let resolved =
        resolve_bound_aggregate(&catalog, "count", &[], &[], false, binding_test_control())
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
            binding_test_control()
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
            binding_test_control()
        ),
        Err(FunctionResolutionError::UnknownFunction)
    );

    let std_user = resolve_bound_aggregate(
        &catalog,
        "std",
        &[DataType::Int64],
        &[DataType::Int64],
        false,
        binding_test_control(),
    );
    assert_eq!(std_user, Err(FunctionResolutionError::HiddenFunction));
    let std_trusted = resolve_bound_aggregate(
        &catalog,
        "std",
        &[DataType::Int64],
        &[DataType::Int64],
        true,
        binding_test_control(),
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
    let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
    assert!(matches!(
        resolve_bound_aggregate(
            &catalog,
            "array_agg",
            &[DataType::Utf8, DataType::Int64],
            &[DataType::Utf8, DataType::Int64],
            false,
            binding_test_control()
        ),
        Err(FunctionResolutionError::NoMatchingSignature { .. })
    ));

    let arguments = [DataType::Utf8, DataType::Int64]
        .map(|data_type| value(FunctionValueType::new(data_type, true)));
    let resolved = catalog
        .resolve_bound_user(
            "array_agg",
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                logical_argument_count: 1,
                arguments: &arguments,
                expected_result_type: None,
            },
            binding_test_control(),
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
            binding_test_control()
        ),
        Err(FunctionResolutionError::NoMatchingSignature { .. })
            | Err(FunctionResolutionError::BadSignature(_))
    ));
}

#[test]
fn distinct_count_binds_only_through_its_internal_identity() {
    let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
    let row = [DataType::Int64, DataType::Utf8, DataType::Boolean]
        .into_iter()
        .enumerate()
        .map(|(index, ty)| (format!("f{index}"), FunctionValueType::new(ty, true)))
        .collect();
    let arguments = [value(declared_struct(row, true).unwrap())];
    let request = FunctionBindingRequest {
        expected_result_type: None,
        logical_argument_count: arguments.len(),
        arguments: &arguments,
    };
    let control = binding_test_control();
    let distinct = catalog
        .resolve_distinct_aggregate("count", request, control)
        .expect("DISTINCT count over one row resolves");
    assert_eq!(distinct.logical_argument_count, 1);
    let wrong_result = FunctionValueType::new(DataType::Boolean, false);
    assert!(matches!(
        catalog.resolve_distinct_aggregate(
            "count",
            FunctionBindingRequest {
                expected_result_type: Some(&wrong_result),
                ..request
            },
            control
        ),
        Err(FunctionBindingError::InvalidBinding(_))
    ));
    assert_eq!(
        distinct.function_id.as_str(),
        "builtin.aggregate/multi_distinct_count/v1"
    );
    let state = distinct.selected.aggregate.unwrap();
    assert_eq!(state.intermediate_type.data_type(), &DataType::Binary);
    assert_eq!(
        state.state_format.as_str(),
        "novarocks/multi_distinct_count/state-v1"
    );
    assert!(matches!(
        catalog.resolve_bound_user(
            "multi_distinct_count",
            FunctionKind::Aggregate,
            request,
            control
        ),
        Err(FunctionBindingError::HiddenFunction)
    ));
    let empty = FunctionBindingRequest {
        expected_result_type: None,
        logical_argument_count: 0,
        arguments: &[],
    };
    assert!(matches!(
        catalog.resolve_distinct_aggregate("count", empty, control),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

fn map_of(value: &FunctionValueType) -> FunctionValueType {
    map_with(&FunctionValueType::new(DataType::Int32, false), value)
}

fn map_with(key: &FunctionValueType, value: &FunctionValueType) -> FunctionValueType {
    let entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", key.data_type().clone(), false),
                Field::new("value", value.data_type().clone(), true),
            ]
            .into(),
        ),
        false,
    );
    let storage = ValueTypeStorageLifetime::pure();
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::Map {
                key: key.with_nullable(false).unwrap().value_type().clone(),
                value: value.with_nullable(true).unwrap().value_type().clone(),
            },
            true,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&DataType::Map(Arc::new(entries), false), storage).unwrap(),
    )
    .unwrap()
}

#[test]
fn distinct_count_selects_its_state_from_the_complete_comparable_type() {
    let nominal =
        |carrier, domain| FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap();
    let int = FunctionValueType::new(DataType::Int32, true);
    let uuid = nominal(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid);
    let json = nominal(DataType::LargeBinary, ValueLogicalType::Json);
    let variant = nominal(DataType::LargeBinary, ValueLogicalType::Variant);
    let digest = nominal(DataType::Binary, ValueLogicalType::HyperLogLog);
    let row = |field: &FunctionValueType| {
        declared_struct(vec![("a".into(), field.clone())], true).unwrap()
    };
    let catalog = builtin_engine_function_catalog();
    let bind = |source: &FunctionValueType| {
        let arguments = [value(source.clone())];
        catalog.resolve_distinct_aggregate(
            "count",
            FunctionBindingRequest {
                expected_result_type: None,
                logical_argument_count: 1,
                arguments: &arguments,
            },
            binding_test_control(),
        )
    };
    let identity = |source: &FunctionValueType| {
        let bound = bind(source).unwrap();
        (
            bound.selected.overload.as_str().to_owned(),
            bound
                .selected
                .aggregate
                .unwrap()
                .state_format
                .as_str()
                .to_owned(),
        )
    };
    for source in [
        int.clone(),
        uuid.clone(),
        json.clone(),
        map_of(&int),
        map_of(&map_of(&uuid)),
        row(&map_of(&int)),
    ] {
        assert_eq!(
            identity(&source),
            (
                "builtin.aggregate/multi_distinct_count/(any...)->i64".into(),
                "novarocks/multi_distinct_count/state-v1".into()
            )
        );
    }
    for source in [variant.clone(), map_of(&variant), row(&variant)] {
        assert_eq!(
            identity(&source),
            (
                "builtin.aggregate/multi_distinct_count/(variant-key...)->i64".into(),
                "novarocks/multi_distinct_count/variant-key-state-v1".into()
            )
        );
    }
    for source in [
        digest.clone(),
        row(&digest),
        row(&json),
        map_of(&json),
        declared_list(&json, true).unwrap(),
        map_with(&variant, &int),
    ] {
        assert!(matches!(
            bind(&source),
            Err(FunctionBindingError::UnavailableImplementation(_))
        ));
    }
    let two = [value(int.clone()), value(int)];
    assert!(matches!(
        catalog.resolve_distinct_aggregate(
            "count",
            FunctionBindingRequest {
                expected_result_type: None,
                logical_argument_count: 2,
                arguments: &two,
            },
            binding_test_control(),
        ),
        Err(FunctionBindingError::NoMatchingOverload)
    ));
}

#[test]
fn a_refused_distinct_source_leaves_a_bounded_diagnostic_and_no_type_owner() {
    let digest = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        true,
        ValueLogicalType::HyperLogLog,
    )
    .unwrap();
    let source =
        declared_struct(vec![("value resource numeric".repeat(500), digest)], true).unwrap();
    let DataType::Struct(fields) = source.data_type() else {
        panic!("declared row");
    };
    let field = Arc::downgrade(&fields[0]);
    let arguments = [value(source)];
    let error = builtin_engine_function_catalog()
        .resolve_distinct_aggregate(
            "count",
            FunctionBindingRequest {
                expected_result_type: None,
                logical_argument_count: 1,
                arguments: &arguments,
            },
            binding_test_control(),
        )
        .unwrap_err();
    assert!(error.to_string().len() <= 1024);
    drop(arguments);
    assert!(field.upgrade().is_none());
}

#[test]
fn ordered_array_result_and_topk_preserve_complete_nominal_argument_children() {
    let control = binding_test_control();
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let args = [
        value(json.clone()),
        value(FunctionValueType::new(DataType::Int64, false)),
    ];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let resolver = builtin_engine_function_catalog()
        .definition("array_agg", FunctionKind::Aggregate)
        .unwrap()
        .binding_resolver()
        .unwrap();
    let selected = resolver.resolve(request, control).unwrap();
    resolver
        .validate_selected(&selected, request, control)
        .unwrap();
    assert!(selected.aggregate.is_none());
    let FunctionResultType::Scalar(output) = &selected.result_type else {
        panic!("array_agg selects a scalar result");
    };
    let ValueKind::List(item) = output.value_type().kind() else {
        panic!("ordered array_agg selects a list");
    };
    assert_eq!(item.domain(), Some(ValueLogicalType::Json));
    assert!(item.nullable());
    let source = declared_list(&json, false).unwrap();
    let args = [value(source)];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let resolver = builtin_engine_function_catalog()
        .definition("approx_top_k", FunctionKind::Aggregate)
        .unwrap()
        .binding_resolver()
        .unwrap();
    let selected = resolver.resolve(request, control).unwrap();
    resolver
        .validate_selected(&selected, request, control)
        .unwrap();
    let FunctionResultType::Scalar(output) = &selected.result_type else {
        panic!("scalar result");
    };
    let ValueKind::List(row) = output.value_type().kind() else {
        panic!("list result");
    };
    let ValueKind::Struct(fields) = row.kind() else {
        panic!("ranked row");
    };
    let ValueKind::List(item) = fields[0].value_type().kind() else {
        panic!("complete list argument");
    };
    assert_eq!(item.domain(), Some(ValueLogicalType::Json));
}

#[test]
fn aggregate_replay_rejects_nominal_and_nested_nullability_drift() {
    let control = binding_test_control();
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let args = [
        value(json.clone()),
        value(FunctionValueType::new(DataType::Int64, false)),
    ];
    let request = FunctionBindingRequest {
        arguments: &args,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let resolver = builtin_engine_function_catalog()
        .definition("array_agg", FunctionKind::Aggregate)
        .unwrap()
        .binding_resolver()
        .unwrap();
    let mut selected = resolver.resolve(request, control).unwrap();
    resolver
        .validate_selected(&selected, request, control)
        .unwrap();
    let erased = [
        value(FunctionValueType::new(DataType::LargeBinary, true)),
        value(FunctionValueType::new(DataType::Int64, false)),
    ];
    let drift = FunctionBindingRequest {
        arguments: &erased,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let other = resolver.resolve(drift, control).unwrap();
    selected.result_type = other.result_type;
    assert!(
        resolver
            .validate_selected(&selected, request, control)
            .is_err()
    );
    let output = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::List(json.with_nullable(false).unwrap().value_type().clone()),
            true,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
        ValueLayout::try_new(
            &DataType::List(Arc::new(Field::new("item", DataType::LargeBinary, false))),
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    )
    .unwrap();
    let mut selected = resolver.resolve(request, control).unwrap();
    selected.result_type = FunctionResultType::Scalar(output);
    assert!(
        resolver
            .validate_selected(&selected, request, control)
            .is_err()
    );
}
