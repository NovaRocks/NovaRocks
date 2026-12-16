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

//! SQL catalogue integration tests for the Functions-owned dispositions.

#[cfg(test)]
mod tests {
    use novarocks_functions::{
        FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionBundleContributor,
        FunctionKind, FunctionValueType,
        builtin::{
            collection_lambda,
            intrinsic::{BuiltinDisposition, builtin_disposition, builtin_dispositions},
        },
    };
    use std::collections::BTreeSet;

    #[test]
    fn every_declared_builtin_has_one_explicit_disposition_and_unknown_has_none() {
        let catalog = novarocks_builtin_functions::build_builtin_engine_function_catalog().unwrap();
        // Only the legacy contributor owns entries in the disposition manifest.
        // A mixed definition can carry a collection lambda in the full catalogue.
        let mut builder = novarocks_functions::EngineFunctionCatalogBuilder::new();
        novarocks_functions::builtin::catalogue::LegacyBuiltinFunctions
            .contribute(&mut builder)
            .unwrap();
        let legacy = builder.seal_bound().unwrap();
        let collection_lambdas = legacy
            .definitions()
            .iter()
            .filter(|definition| definition.kind() == FunctionKind::Scalar)
            .filter_map(|definition| {
                let signature = collection_lambda::signature(definition.canonical_name())?;
                let declaration = definition.binding_declaration()?;
                declaration
                    .overloads()
                    .iter()
                    .any(|overload| overload.identity == signature.overload())
                    .then_some(definition.canonical_name().to_owned())
            });
        let mut declared = novarocks_functions::builtin::registry::builtin_scalar_declarations()
            .into_iter()
            .map(|(name, _)| name)
            .chain(
                novarocks_functions::builtin::catalogue::dynamic_scalar_names()
                    .iter()
                    .map(|name| (*name).to_owned()),
            )
            .chain(collection_lambdas)
            .collect::<BTreeSet<_>>();
        for name in [
            "current_date",
            "date",
            "date_add",
            "date_diff",
            "date_format",
            "date_trunc",
            "day",
            "day_of_month",
            "day_of_week",
            "day_of_year",
            "dow",
            "doy",
            "from_unixtime",
            "hour",
            "minute",
            "month",
            "now",
            "quarter",
            "second",
            "week",
            "week_of_year",
            "year",
            "mod",
            "atan2",
            "power",
            "pow",
            "reverse",
            "last_day_of_month",
        ] {
            let definition = catalog.definition(name, FunctionKind::Scalar).unwrap();
            assert!(definition.binding_declaration().is_some(), "{name}");
        }
        assert!(!declared.contains("array_sort"));
        let sort = catalog
            .definition("array_sort", FunctionKind::Scalar)
            .unwrap();
        let overloads = sort.binding_declaration().unwrap().overloads();
        let comparator = collection_lambda::signature("array_sort")
            .unwrap()
            .overload();
        assert_eq!(overloads.len(), 2);
        assert_eq!(
            overloads
                .iter()
                .filter(|o| o.identity == comparator)
                .count(),
            1
        );
        // The retired registry spellings retain explicit SQL diagnostics.
        for (name, expected) in [
            ("negative", BuiltinDisposition::LoweredOnly),
            ("to_unix_timestamp", BuiltinDisposition::Unavailable),
            ("none_match", BuiltinDisposition::Unavailable),
            ("reduce", BuiltinDisposition::Unavailable),
            ("zip_with", BuiltinDisposition::Unavailable),
            ("map_zip_with", BuiltinDisposition::Unavailable),
        ] {
            assert!(declared.insert(name.to_owned()), "{name}");
            assert_eq!(builtin_disposition(name), Some(expected), "{name}");
            assert!(
                catalog.definition(name, FunctionKind::Scalar).is_none(),
                "{name}"
            );
        }
        let admitted = builtin_dispositions()
            .iter()
            .map(|(name, _)| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        assert_eq!(builtin_dispositions().len(), declared.len());
        assert_eq!(admitted.len(), builtin_dispositions().len());
        assert_eq!(declared, admitted);
        assert!(
            builtin_dispositions()
                .windows(2)
                .all(|pair| pair[0].0 < pair[1].0)
        );
        assert_eq!(builtin_disposition("not_an_advertised_builtin"), None);
    }

    #[test]
    fn unavailable_and_lowered_builtins_have_no_selected_scalar_binding() {
        use arrow::datatypes::DataType;
        let catalog = novarocks_builtin_functions::build_builtin_engine_function_catalog().unwrap();
        for (name, disposition) in builtin_dispositions() {
            if matches!(
                disposition,
                BuiltinDisposition::Unavailable
                    | BuiltinDisposition::LoweredOnly
                    | BuiltinDisposition::AggregateBoundary
                    | BuiltinDisposition::WindowBoundary
            ) {
                let control = crate::compiler::SqlCompileControl::unbounded();
                let empty = catalog.resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &[],
                        logical_argument_count: 0,
                    },
                    &control,
                );
                if let Some(signature) = collection_lambda::signature(name) {
                    assert_eq!(
                        empty,
                        Err(FunctionBindingError::NoMatchingOverload),
                        "{name}"
                    );
                    let value = FunctionValueType::new(DataType::Null, true);
                    let arguments = [
                        FunctionArgument::Value {
                            value_type: value.clone(),
                            constant: None,
                        },
                        FunctionArgument::Lambda {
                            parameter_types: vec![value; signature.arity()].into(),
                            result_type: FunctionValueType::new(DataType::Boolean, true),
                        },
                    ];
                    let binding = catalog.resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: arguments.len(),
                        },
                        &control,
                    );
                    assert_eq!(
                        binding,
                        Err(FunctionBindingError::UnavailableImplementation(
                            signature.overload()
                        )),
                        "{name}"
                    );
                } else if matches!(*name, "cosh" | "sinh" | "tanh") {
                    assert_eq!(
                        empty,
                        Err(FunctionBindingError::NoMatchingOverload),
                        "{name}"
                    );
                    let arguments = [FunctionArgument::Value {
                        value_type: FunctionValueType::new(DataType::Float64, false),
                        constant: None,
                    }];
                    let result = catalog.resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: arguments.len(),
                        },
                        &control,
                    );
                    assert!(
                        matches!(
                            result,
                            Err(FunctionBindingError::UnavailableImplementation(_))
                        ),
                        "{name}: {result:?}",
                    );
                } else {
                    assert_eq!(empty, Err(FunctionBindingError::UnknownFunction), "{name}");
                }
            }
        }
        assert!(
            catalog
                .resolve_bound_user(
                    "not_an_advertised_builtin",
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &[],
                        logical_argument_count: 0
                    },
                    &crate::compiler::SqlCompileControl::unbounded()
                )
                .is_err()
        );
    }
}
