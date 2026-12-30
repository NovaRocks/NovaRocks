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

use std::collections::BTreeSet;

use arrow_schema::DataType;
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::FunctionResultType;
use novarocks_functions::FunctionValueType;
use novarocks_functions::FunctionVisibility;

use novarocks_functions::testkit::CompileRecorder;

#[test]
fn installed_public_function_metadata_borrows_each_original_overload() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let public = catalog.public_function_overloads().collect::<Vec<_>>();
    assert!(!public.is_empty());
    let observed = public
        .iter()
        .map(|row| (row.name, row.function_id, row.overload_id))
        .collect::<BTreeSet<_>>();
    let forms = public
        .iter()
        .map(|row| {
            (
                row.name,
                row.function_id,
                row.overload_id,
                row.argument_types,
            )
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        forms.len(),
        public.len(),
        "duplicate published call signatures"
    );

    let count = public
        .iter()
        .filter(|r| r.name == "count")
        .collect::<Vec<_>>();
    assert_eq!(count.len(), 2);
    assert_eq!(count[0].overload_id, count[1].overload_id);
    assert_eq!(
        count
            .iter()
            .map(|r| r.argument_types)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["", "T"])
    );

    let mut specializations = BTreeSet::new();
    for definition in catalog.metadata().definitions() {
        let declaration = definition.binding_declaration().unwrap();
        for overload in declaration.overloads() {
            let specialization = matches!(
                definition.canonical_name(),
                "is_nan" | "is_finite" | "is_infinite"
            ) && matches!(
                overload.argument_pattern.as_ref(),
                "(i64)->bool" | "(decimal(p,s))->bool"
            );
            if specialization {
                specializations.insert((definition.canonical_name(), &overload.argument_pattern));
            }
            let found = observed.contains(&(
                definition.canonical_name(),
                declaration.function_id(),
                &overload.identity,
            ));
            assert_eq!(
                found,
                definition.visibility() == FunctionVisibility::Public
                    && !specialization
                    && !definition.is_declared_only_pure_overload(&overload.identity),
                "{definition:?}"
            );
        }
    }
    assert_eq!(specializations.len(), 6);
    assert!(public.iter().all(|row| {
        !row.return_type.is_empty()
            && !row.return_type.contains("derived")
            && !row.argument_types.contains("derived")
    }));
    assert!(
        public
            .iter()
            .all(|row| row.name != "__like_with_escape" && row.name != "version")
    );
}

#[test]
fn current_groups_uses_the_installed_signature_and_the_current_statement() {
    use arrow_array::{Array, ListArray, StringViewArray};
    use novarocks_functions::ConstantValidation;

    let catalog = shared_installed_builtin_owner_catalogue();
    let scalar = catalog.metadata().session_scalar("CURRENT_GROUPS").unwrap();
    let mut rows = catalog
        .public_function_overloads()
        .filter(|row| row.name == "current_groups");
    let row = rows.next().unwrap();
    assert_eq!(scalar.bind(0).unwrap(), scalar.result());
    assert!(scalar.bind(1).is_err());
    assert!(rows.next().is_none());
    assert_eq!(row.overload_id, scalar.public_overload().overload_id);
    assert_eq!(row.kind, FunctionKind::Scalar);
    assert_eq!(row.argument_types, "");
    assert_eq!(row.return_type, "array(varchar)");
    assert!(row.deterministic);
    let control = CompileRecorder::new(None);
    for groups in [vec!["read".to_owned(), "write".to_owned()], vec![]] {
        let value = scalar
            .evaluate(&groups, ConstantValidation::INPUT_DERIVED, &control)
            .unwrap();
        assert_eq!(value.value_type(), scalar.result());
        let list = value
            .pool()
            .array()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(list.len(), 1);
        assert!(!list.is_null(0));
        let values = list.value(0);
        let strings = values.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert!(
            strings
                .iter()
                .eq(groups.iter().map(|group| Some(group.as_str())))
        );
    }
}

#[test]
fn public_aliases_resolve_to_the_overload_that_supplied_the_metadata() {
    let catalog = shared_installed_builtin_owner_catalogue();
    for alias in ["rand", "random"] {
        let binding = catalog
            .metadata()
            .resolve_bound_user(
                alias,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &[],
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
                &CompileRecorder::new(None),
            )
            .unwrap();
        let row = catalog
            .public_function_overloads()
            .find(|row| row.name == alias && row.overload_id == &binding.selected.overload)
            .unwrap();
        assert_eq!(row.function_id, &binding.function_id);
        assert_eq!((row.return_type, row.argument_types), ("double", ""));
        assert!(!row.deterministic);
    }

    assert!(catalog.public_function_overloads().any(|row| {
        row.name == "concat"
            && row.return_type == "array(T)"
            && row.argument_types == "array(T), T"
            && row.deterministic
    }));
}

#[test]
fn public_overloads_follow_the_trino_collection_string_and_aggregate_owners() {
    let catalog = shared_installed_builtin_owner_catalogue();
    for (name, arguments, result) in [
        ("map", "", "map(unknown,unknown)"),
        ("map", "array(K), array(V)", "map(K,V)"),
        ("length", "char(x)", "bigint"),
        ("length", "varchar(x)", "bigint"),
        ("min", "T", "T"),
        ("min", "T, bigint", "array(T)"),
        (
            "listagg",
            "varchar, varchar, boolean, varchar, boolean",
            "varchar",
        ),
        ("date_add", "varchar(x), bigint, date", "date"),
        ("approx_distinct", "T", "bigint"),
        ("approx_distinct", "T, double", "bigint"),
        ("approx_distinct", "boolean, double", "bigint"),
        ("approx_distinct", "unknown, double", "bigint"),
    ] {
        assert!(
            catalog
                .public_function_overloads()
                .any(|row| row.name == name
                    && row.argument_types == arguments
                    && row.return_type == result),
            "missing public signature {name}({arguments}) -> {result}",
        );
    }
}

#[test]
fn trino_hash_functions_publish_exact_varbinary_signatures() {
    let catalog = shared_installed_builtin_owner_catalogue();
    for (name, arguments) in [
        ("hmac_md5", "varbinary, varbinary"),
        ("hmac_sha1", "varbinary, varbinary"),
        ("hmac_sha256", "varbinary, varbinary"),
        ("hmac_sha512", "varbinary, varbinary"),
        ("murmur3", "varbinary"),
        ("sha1", "varbinary"),
        ("spooky_hash_v2_32", "varbinary"),
        ("spooky_hash_v2_64", "varbinary"),
        ("xxhash64", "varbinary"),
    ] {
        let rows = catalog
            .public_function_overloads()
            .filter(|row| row.name == name)
            .collect::<Vec<_>>();
        let [row] = rows.as_slice() else {
            panic!("expected one installed signature for {name}");
        };
        assert_eq!(row.kind, FunctionKind::Scalar);
        assert_eq!(
            (row.return_type, row.argument_types),
            ("varbinary", arguments)
        );
        assert!(row.deterministic);
    }
}

#[test]
fn interval_fields_publish_their_sql_signatures_from_installed_overloads() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let public = catalog.public_function_overloads().collect::<Vec<_>>();
    for (family, arguments, names) in [
        (
            "interval_year_month",
            "interval year to month",
            &["year", "month"][..],
        ),
        (
            "interval_day_time",
            "interval day to second",
            &["day", "day_of_month", "hour", "minute", "second"][..],
        ),
    ] {
        for name in names {
            let definition = catalog
                .metadata()
                .definition(name, FunctionKind::Scalar)
                .unwrap();
            let declaration = definition.binding_declaration().unwrap();
            let mut candidates = public
                .iter()
                .filter(|row| row.name == *name && row.argument_types == arguments);
            let row = candidates
                .next()
                .unwrap_or_else(|| panic!("missing {name} for {family}"));
            assert!(candidates.next().is_none());
            assert_eq!(row.function_id, declaration.function_id());
            assert!(
                declaration
                    .overloads()
                    .iter()
                    .any(|overload| &overload.identity == row.overload_id)
            );
            assert_eq!(row.name, *name);
            assert_eq!((row.return_type, row.argument_types), ("bigint", arguments));
            assert!(row.deterministic);
        }
    }
}

#[test]
fn derived_owner_publishes_distinct_real_call_shapes() {
    use DataType::{Decimal128, Float32, Float64, Int32, Int64};
    let catalog = shared_installed_builtin_owner_catalogue();
    for (name, kind, inputs, parameters, result, output) in [
        (
            "count",
            FunctionKind::Aggregate,
            vec![],
            "",
            "bigint",
            Int64,
        ),
        (
            "count",
            FunctionKind::Aggregate,
            vec![Int64],
            "T",
            "bigint",
            Int64,
        ),
        (
            "sum",
            FunctionKind::Aggregate,
            vec![Int64],
            "bigint",
            "bigint",
            Int64,
        ),
        (
            "sum",
            FunctionKind::Aggregate,
            vec![Decimal128(8, 4)],
            "decimal(p,s)",
            "decimal(38,s)",
            Decimal128(38, 4),
        ),
        (
            "sum",
            FunctionKind::Aggregate,
            vec![Float32],
            "real",
            "real",
            Float32,
        ),
        (
            "avg",
            FunctionKind::Aggregate,
            vec![Float32],
            "real",
            "real",
            Float32,
        ),
        (
            "avg",
            FunctionKind::Aggregate,
            vec![Decimal128(8, 4)],
            "decimal(p,s)",
            "decimal(p,s)",
            Decimal128(8, 4),
        ),
        (
            "avg",
            FunctionKind::Aggregate,
            vec![Float64],
            "double",
            "double",
            Float64,
        ),
        (
            "round",
            FunctionKind::Scalar,
            vec![Float64],
            "double",
            "double",
            Float64,
        ),
        (
            "round",
            FunctionKind::Scalar,
            vec![Float64, Int32],
            "double, integer",
            "double",
            Float64,
        ),
        (
            "truncate",
            FunctionKind::Scalar,
            vec![Decimal128(8, 4)],
            "decimal(p,s)",
            "decimal(rp,0)",
            Decimal128(4, 0),
        ),
    ] {
        let arguments = inputs
            .into_iter()
            .map(|value| FunctionArgument::Value {
                value_type: FunctionValueType::new(value, false),
                constant: None,
            })
            .collect::<Vec<_>>();
        let binding = catalog
            .metadata()
            .resolve_bound_user(
                name,
                kind,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                &CompileRecorder::new(None),
            )
            .unwrap();
        let FunctionResultType::Scalar(bound_result) = binding.selected.result_type else {
            panic!("expected scalar result for {name}");
        };
        assert_eq!(bound_result.data_type(), &output);
        assert!(catalog.public_function_overloads().any(|row| {
            row.name == name
                && row.function_id == &binding.function_id
                && row.overload_id == &binding.selected.overload
                && row.argument_types == parameters
                && row.return_type == result
        }));
    }
}

#[test]
fn public_binary_word_and_encoding_overloads_match_trino() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let expected = BTreeSet::from([
        ("from_base32", "varbinary", "varbinary"),
        ("from_base32", "varchar(x)", "varbinary"),
        ("from_base64url", "varbinary", "varbinary"),
        ("from_base64url", "varchar(x)", "varbinary"),
        ("from_big_endian_32", "varbinary", "integer"),
        ("from_big_endian_64", "varbinary", "bigint"),
        ("from_ieee754_32", "varbinary", "real"),
        ("from_ieee754_64", "varbinary", "double"),
        ("to_base32", "varbinary", "varchar"),
        ("to_base64url", "varbinary", "varchar"),
        ("to_big_endian_32", "integer", "varbinary"),
        ("to_ieee754_32", "real", "varbinary"),
        ("to_ieee754_64", "double", "varbinary"),
    ]);
    let names = expected
        .iter()
        .map(|(name, _, _)| *name)
        .collect::<BTreeSet<_>>();
    let mut observed = BTreeSet::new();
    for overload in catalog
        .public_function_overloads()
        .filter(|row| names.contains(row.name))
    {
        assert_eq!(overload.kind, FunctionKind::Scalar);
        assert!(overload.deterministic);
        assert!(observed.insert((overload.name, overload.argument_types, overload.return_type)));
    }
    assert_eq!(observed, expected);
}

#[test]
fn classification_and_distributions_publish_trino_signatures() {
    assert_scalar_signatures(BTreeSet::from([
        ("beta_cdf", "double, double, double", "double"),
        ("infinity", "", "double"),
        ("inverse_beta_cdf", "double, double, double", "double"),
        ("inverse_normal_cdf", "double, double, double", "double"),
        ("is_finite", "double", "boolean"),
        ("is_finite", "number", "boolean"),
        ("is_finite", "real", "boolean"),
        ("is_infinite", "double", "boolean"),
        ("is_infinite", "number", "boolean"),
        ("is_nan", "double", "boolean"),
        ("is_nan", "number", "boolean"),
        ("is_nan", "real", "boolean"),
        ("nan", "", "double"),
        ("normal_cdf", "double, double, double", "double"),
        ("t_cdf", "double, double", "double"),
        ("t_pdf", "double, double", "double"),
        ("wilson_interval_lower", "bigint, bigint, double", "double"),
        ("wilson_interval_upper", "bigint, bigint, double", "double"),
    ]));
}

#[test]
fn radix_bits_and_numeric_text_publish_exact_signatures() {
    assert_scalar_signatures(BTreeSet::from([
        ("bit_count", "bigint, bigint", "bigint"),
        ("to_base", "bigint, bigint", "varchar(64)"),
        ("from_base", "varchar(x), bigint", "bigint"),
        ("parse_data_size", "varchar(x)", "decimal(38,0)"),
        ("parse_presto_data_size", "varchar(x)", "decimal(38,0)"),
        ("format_number", "bigint", "varchar"),
        ("format_number", "double", "varchar"),
    ]));
}

#[test]
fn vector_functions_publish_only_the_supported_signatures() {
    assert_scalar_signatures(BTreeSet::from([
        ("dot_product", "array(double), array(double)", "double"),
        ("cosine_distance", "array(double), array(double)", "double"),
        (
            "cosine_distance",
            "map(varchar,double), map(varchar,double)",
            "double",
        ),
    ]));
}

#[test]
fn text_measures_and_multimap_publish_the_trino_signatures() {
    assert_scalar_signatures(BTreeSet::from([
        ("starts_with", "varchar(x), varchar(y)", "boolean"),
        ("ends_with", "varchar(x), varchar(y)", "boolean"),
        ("hamming_distance", "varchar(x), varchar(y)", "bigint"),
        ("levenshtein_distance", "varchar(x), varchar(y)", "bigint"),
        ("luhn_check", "varchar", "boolean"),
        ("soundex", "varchar", "varchar(4)"),
        (
            "split_to_multimap",
            "varchar, varchar, varchar",
            "map(varchar,array(varchar))",
        ),
    ]));
}

fn assert_scalar_signatures(expected: BTreeSet<(&str, &str, &str)>) {
    let catalog = shared_installed_builtin_owner_catalogue();
    let mut actual = BTreeSet::new();
    for row in catalog
        .public_function_overloads()
        .filter(|row| expected.iter().any(|(name, _, _)| row.name == *name))
    {
        assert_eq!(row.kind, FunctionKind::Scalar);
        assert!(row.deterministic);
        assert!(actual.insert((row.name, row.argument_types, row.return_type)));
    }
    assert_eq!(actual, expected);
}

#[test]
fn json_public_forms_and_checked_installations_share_one_declaration() {
    use novarocks_functions::{
        FunctionIntrinsicRowError, FunctionVolatility, PureKernelAbi,
        authoring::{ArgumentControl, FunctionNullBehavior},
        testkit::CompileRecorder,
    };
    let catalog = shared_installed_builtin_owner_catalogue();
    let control = CompileRecorder::new(None);
    let names = [
        "unknown",
        "boolean",
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "real",
        "double",
        "decimal(p,s)",
        "number",
        "varchar(x)",
        "char(x)",
        "date",
        "time(p)",
        "time(p) with time zone",
        "timestamp(p)",
        "timestamp(p) with time zone",
    ];
    let scalar = catalog
        .public_function_overloads()
        .filter(|row| row.name == "json_scalar")
        .collect::<Vec<_>>();
    assert_eq!(scalar.len(), names.len());
    assert_eq!(
        scalar
            .iter()
            .map(|row| row.argument_types)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(names)
    );
    assert_eq!(
        scalar
            .iter()
            .map(|row| row.overload_id)
            .collect::<BTreeSet<_>>()
            .len(),
        names.len()
    );
    for &(op, name) in novarocks_functions::json_sql::FUNCTIONS {
        let definition = catalog
            .metadata()
            .definition(name, FunctionKind::Scalar)
            .unwrap();
        let declaration = definition.binding_declaration().unwrap();
        assert_eq!(declaration.function_id(), &op.function_id());
        let public = matches!(name, "json_scalar" | "json_parse" | "json_format");
        assert_eq!(
            definition.visibility() == FunctionVisibility::Public,
            public
        );
        let count = if name == "json_scalar" { 17 } else { 1 };
        assert_eq!(declaration.overloads().len(), count);
        let published = catalog
            .public_function_overloads()
            .filter(|row| row.name == name)
            .collect::<Vec<_>>();
        assert_eq!(published.len(), if public { count } else { 0 });
        for overload in declaration.overloads() {
            if public {
                let row = published
                    .iter()
                    .find(|row| row.overload_id == &overload.identity)
                    .unwrap();
                assert_eq!(row.function_id, declaration.function_id());
                assert!(row.deterministic && row.description.is_empty());
                assert_eq!(
                    row.return_type,
                    if name == "json_format" {
                        "varchar"
                    } else {
                        "json"
                    }
                );
            }
            let effects = declaration.effect_declaration(&overload.identity).unwrap();
            assert!(effects.environment_dependencies.is_empty());
            assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            assert_eq!(
                effects.null_behavior,
                if op.constructs() {
                    FunctionNullBehavior::CalledOnNull
                } else {
                    FunctionNullBehavior::Strict
                }
            );
            if public {
                assert_eq!(
                    effects.own_row_error,
                    if name == "json_parse" {
                        FunctionIntrinsicRowError::MayRaise
                    } else {
                        FunctionIntrinsicRowError::NoRowError
                    }
                );
            }
            let installed = catalog
                .installed_overload_observed(
                    declaration.function_id(),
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
            let implementation = installation.identity();
            assert_eq!(implementation.implementation.abi, PureKernelAbi::ScalarV1);
            assert_eq!(
                implementation.implementation.implementation.as_str(),
                format!("builtin.scalar/{name}/json-value-v1")
            );
        }
    }
}

#[test]
fn json_producers_replay_the_nominal_domain_through_coalesce() {
    use novarocks_functions::testkit::CompileRecorder;
    use novarocks_scalar_types::ValueLogicalType;
    let catalog = shared_installed_builtin_owner_catalogue();
    let metadata = catalog.metadata();
    let control = CompileRecorder::new(None);
    let text = FunctionValueType::new(DataType::Utf8, false);
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let argument = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    for (name, types) in [
        ("json_parse", vec![text.clone()]),
        (
            "json_scalar",
            vec![FunctionValueType::new(DataType::Int64, false)],
        ),
        ("__json_object_null", vec![text.clone(), json.clone()]),
        ("__json_array_absent", vec![json.clone()]),
    ] {
        let arguments = types.into_iter().map(argument).collect::<Vec<_>>();
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        let bound = metadata
            .resolve_bound_trusted(name, FunctionKind::Scalar, request, &control)
            .unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(json.clone())
        );
        let replay = metadata
            .resolve_bound_trusted_at_overload(
                &bound.function_id,
                FunctionKind::Scalar,
                &bound.selected.overload,
                request,
                &control,
            )
            .unwrap();
        assert_eq!(bound.selected, replay.selected);
        let mut forged = bound;
        forged.selected.result_type =
            FunctionResultType::Scalar(FunctionValueType::new(DataType::LargeBinary, false));
        assert!(metadata.validate_bound(&forged, request, &control).is_err());
        let FunctionResultType::Scalar(document) = replay.selected.result_type else {
            panic!("expected a JSON scalar")
        };
        let arguments = [
            argument(document),
            argument(FunctionValueType::new(DataType::Null, true)),
        ];
        let combined = metadata
            .resolve_bound_user(
                "coalesce",
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 2,
                    expected_result_type: None,
                },
                &control,
            )
            .unwrap();
        let FunctionResultType::Scalar(result) = combined.selected.result_type else {
            panic!("expected a scalar")
        };
        assert_eq!(result.logical_type(), ValueLogicalType::Json);
        assert_eq!(result.data_type(), &DataType::LargeBinary);
    }
}

#[test]
fn system_bundle_and_explicit_subsets_keep_statement_only_declarations() {
    use novarocks_functions::testkit::{bundle_metadata, installed_bundles, scalar_subset};
    use novarocks_system_functions::SystemFunctions;
    let metadata = bundle_metadata(&[&SystemFunctions]);
    let installed = installed_bundles(&[&SystemFunctions]);
    let groups = scalar_subset(&metadata, &["current_groups"]);
    let sleep = scalar_subset(&metadata, &["sleep"]);
    for catalog in [&*installed, &groups] {
        assert!(
            catalog
                .metadata()
                .session_scalar("current_groups")
                .is_some()
        );
        assert_eq!(
            catalog
                .public_function_overloads()
                .filter(|row| row.name == "current_groups")
                .count(),
            1
        );
    }
    assert!(groups.metadata().definitions().is_empty());
    assert_eq!(groups.metadata().checked_pure_installations().count(), 0);
    assert!(sleep.metadata().session_scalar("current_groups").is_none());
}
