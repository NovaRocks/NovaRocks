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

use super::catalogue::{build_builtin_engine_function_catalog, builtin_engine_function_catalog};
use arrow_schema::DataType;
use novarocks_functions::signature::declared_list;
use novarocks_functions::*;
use novarocks_scalar_types::PureCompileControl;
use novarocks_scalar_types::ValueLogicalType;
use std::sync::Arc;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_builtin_state_law_matches_signature_port_declaration_and_selection() {
        use novarocks_scalar_types::AggregateStateArgumentContract;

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
            let args = [value_argument(DataType::Int64, true, None)];
            let binding = catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &args,
                        logical_argument_count: 1,
                    },
                    novarocks_functions::binding_test_control(),
                )
                .unwrap();
            let definition = catalog.definition_by_id(&binding.function_id).unwrap();
            let overload = AggregateOverloadIdentity::from(&binding.selected.overload);
            let original = novarocks_functions::testkit::aggregate_resolver(definition);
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

    #[test]
    fn rounding_catalogue_checks_shared_carrier_grammar_before_cast_authoring() {
        let field = |ty, nullable| Arc::new(arrow_schema::Field::new("v", ty, nullable));
        let error = arrow_schema::UnionFields::try_new(
            [7, 7],
            [field(DataType::Float64, true), field(DataType::Utf8, true)],
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid argument error: duplicate type id: 7"
        );
        // The real shared-carrier gate is still exercised below, including
        // an invalid unselected child under valid public Union identities.
        let invalid_sources = [
            DataType::Decimal128(0, 0),
            DataType::Decimal256(77, 0),
            DataType::Dictionary(Box::new(DataType::Float64), Box::new(DataType::Float64)),
            DataType::RunEndEncoded(field(DataType::Int32, true), field(DataType::Float64, true)),
            // Even an unselected child is required to be a valid carrier.
            DataType::Union(
                [
                    (7, field(DataType::Float64, true)),
                    (1, field(DataType::Decimal128(0, 0), true)),
                ]
                .into_iter()
                .collect(),
                arrow_schema::UnionMode::Dense,
            ),
        ];
        for source in invalid_sources {
            assert!(
                FunctionValueType::try_from_legacy_declared_projection(
                    source,
                    true,
                    ValueLogicalType::Physical
                )
                .is_err()
            );
        }
    }

    #[test]
    fn aggregate_resolution_is_catalog_backed_and_exact() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let resolved = resolve_bound_aggregate(
            &catalog,
            "count",
            &[],
            &[],
            false,
            novarocks_functions::binding_test_control(),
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
                novarocks_functions::binding_test_control()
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
                novarocks_functions::binding_test_control()
            ),
            Err(FunctionResolutionError::UnknownFunction)
        );

        let std_user = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            false,
            novarocks_functions::binding_test_control(),
        );
        assert_eq!(std_user, Err(FunctionResolutionError::HiddenFunction));
        let std_trusted = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            true,
            novarocks_functions::binding_test_control(),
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
                novarocks_functions::binding_test_control()
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
        ));

        let arguments =
            [DataType::Utf8, DataType::Int64].map(|data_type| FunctionArgument::Value {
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
                novarocks_functions::binding_test_control(),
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
                novarocks_functions::binding_test_control()
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
                | Err(FunctionResolutionError::BadSignature(_))
        ));
    }

    #[test]
    fn distinct_count_binds_only_through_its_internal_identity() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let types = [DataType::Int64, DataType::Utf8, DataType::Boolean];
        let arguments = types.map(|data_type| FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type, true),
            constant: None,
        });
        let request = FunctionBindingRequest {
            expected_result_type: None,
            logical_argument_count: arguments.len(),
            arguments: &arguments,
        };
        let control = novarocks_functions::binding_test_control();
        let distinct = catalog
            .resolve_distinct_aggregate("count", request, control)
            .expect("multi-column DISTINCT count resolves");
        assert_eq!(distinct.logical_argument_count, 3);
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
}

#[cfg(test)]
mod aggregate_recipe_tests {
    use super::*;
    use novarocks_scalar_types::{CompileControlError, CompilePhase, ValueKind};
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    fn value(ty: FunctionValueType) -> FunctionArgument {
        FunctionArgument::Value {
            value_type: ty,
            constant: None,
        }
    }
    #[test]
    fn ordered_array_result_and_topk_preserve_complete_nominal_argument_children() {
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
        let selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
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
        let selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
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
        let mut selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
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
        let other = resolver.resolve(drift, &Control).unwrap();
        selected.result_type = other.result_type;
        assert!(
            resolver
                .validate_selected(&selected, request, &Control)
                .is_err()
        );
        let output = FunctionValueType::try_from_value(
            novarocks_scalar_types::ValueTypeRef::try_new(
                ValueKind::List(json.with_nullable(false).unwrap().value_type().clone()),
                true,
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            novarocks_scalar_types::ValueLayout::try_new(
                &DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    DataType::LargeBinary,
                    false,
                ))),
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        )
        .unwrap();
        let mut selected = resolver.resolve(request, &Control).unwrap();
        selected.result_type = FunctionResultType::Scalar(output);
        assert!(
            resolver
                .validate_selected(&selected, request, &Control)
                .is_err()
        );
    }
}
