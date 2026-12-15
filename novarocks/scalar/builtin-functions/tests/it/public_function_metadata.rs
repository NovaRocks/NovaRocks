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

    for definition in catalog.metadata().definitions() {
        let declaration = definition.binding_declaration().unwrap();
        for overload in declaration.overloads() {
            let found = observed.contains(&(
                definition.canonical_name(),
                declaration.function_id(),
                &overload.identity,
            ));
            assert_eq!(
                found,
                definition.visibility() == FunctionVisibility::Public
                    && !definition.is_declared_only_pure_overload(&overload.identity),
                "{definition:?}"
            );
        }
    }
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
    use DataType::{Decimal128, Float64, Int32, Int64};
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
fn radix_bits_and_numeric_text_publish_exact_signatures() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let expected = BTreeSet::from([
        ("bit_count", "bigint, bigint", "bigint"),
        ("to_base", "bigint, bigint", "varchar(64)"),
        ("from_base", "varchar(x), bigint", "bigint"),
        ("parse_data_size", "varchar(x)", "decimal(38,0)"),
        ("parse_presto_data_size", "varchar(x)", "decimal(38,0)"),
        ("format_number", "bigint", "varchar"),
        ("format_number", "double", "varchar"),
    ]);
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
