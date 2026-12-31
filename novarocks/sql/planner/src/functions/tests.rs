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
    let count = select("count", 1).unwrap();
    assert_eq!(count.aggregate_semantics(), Some(DistinctCount));
    assert_eq!(count.logical_argument_count, 1);
    // COUNT ignores input order, so analysis never sends it an order channel.
    let unordered =
        finish_sql_aggregate(catalog, count, true, false, &args[..1], &control).unwrap();
    assert_eq!(unordered.selected.argument_types.len(), 1);
    assert!(unordered.selected.aggregate.is_some());

    let array = select("array_agg", 1).unwrap();
    let ordered =
        finish_sql_aggregate(catalog, array.clone(), true, false, &args, &control).unwrap();
    assert_eq!(ordered.logical_argument_count, 1);
    assert_eq!(ordered.selected.argument_types.len(), 2);
    assert!(ordered.selected.aggregate.is_none());
    assert_eq!(ordered.function_id, array.function_id);
    assert_eq!(ordered.selected.overload, array.selected.overload);
    assert_eq!(
        select("sum", 1).unwrap().aggregate_semantics(),
        Some(DistinctSum)
    );
    assert_eq!(
        select("avg", 1).unwrap().aggregate_semantics(),
        Some(DistinctAverage)
    );
    for name in ["count", "sum"] {
        assert!(matches!(
            select(name, 2),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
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

mod selected_preparation;
