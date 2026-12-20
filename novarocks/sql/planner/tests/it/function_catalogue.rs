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

mod overload_declaration;
mod selected_preparation;

use arrow::datatypes::DataType;
use novarocks_functions::testkit::bundle_metadata;
use novarocks_functions::{
    AggregateOverloadMetadata, FunctionBundleContributor, FunctionKind, FunctionResolutionError,
    FunctionVisibility, FunctionVolatility,
};
use novarocks_sql::compiler::{SqlCompileControl, SqlFunctionCatalog};
use novarocks_sql::testkit::test_exact_aggregate_catalog;

use crate::fixtures::authors::{Numeric, System, Temporal, Text, Value};

#[test]
fn builtin_snapshot_distinguishes_volatile_calls_and_frozen_statement_clocks() {
    use novarocks_functions::authoring::{
        ExactPattern, TEMPORAL_SYNTAX_NAME as FUNCTION_NAME, TemporalSyntax,
    };
    use novarocks_scalar_types::SemanticParameterKey as Key;

    let bundles: &[&dyn FunctionBundleContributor] = &[&Numeric, &Text, &Temporal, &Value, &System];
    let catalog: &dyn SqlFunctionCatalog = &bundle_metadata(bundles);
    for name in ["rand", "random", "uuid", "sleep"] {
        assert_eq!(
            catalog.volatility(name),
            FunctionVolatility::Volatile,
            "{name}"
        );
    }
    assert_eq!(catalog.volatility("lower"), FunctionVolatility::Immutable);

    let engine = bundle_metadata(bundles);
    for (name, clock) in [
        ("now", None),
        ("current_date", None),
        (FUNCTION_NAME, Some(TemporalSyntax::CurrentDate)),
        (FUNCTION_NAME, Some(TemporalSyntax::CurrentTime)),
        (FUNCTION_NAME, Some(TemporalSyntax::CurrentTimestamp)),
        (FUNCTION_NAME, Some(TemporalSyntax::LocalTime)),
        (FUNCTION_NAME, Some(TemporalSyntax::LocalTimestamp)),
    ] {
        let declaration = engine
            .definition(name, FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap();
        let overload = if let Some(syntax) = clock {
            ExactPattern::Syntax(syntax).identity().unwrap()
        } else {
            assert_eq!(declaration.overloads().len(), 1);
            declaration.overloads()[0].identity.clone()
        };
        let effects = declaration.effect_declaration(&overload).unwrap();
        assert_eq!(
            effects.value_stability,
            FunctionVolatility::Immutable,
            "{overload:?}"
        );
        assert_eq!(
            effects.environment_dependencies.as_ref(),
            &[Key::StatementStartUtc, Key::TimeZone],
            "{overload:?}"
        );
    }
    for retired in ["curdate", "curtime"] {
        assert!(
            engine.definition(retired, FunctionKind::Scalar).is_none(),
            "{retired}"
        );
    }
}

#[test]
fn sqlx1_function_snapshot_resolves_registered_signature() {
    let catalog: &dyn SqlFunctionCatalog = &bundle_metadata(&[&Text]);
    let resolved = catalog
        .resolve_scalar_signature("lower", &[DataType::Utf8], &SqlCompileControl::unbounded())
        .expect("registered function resolves through snapshot");
    assert_eq!(resolved.return_type, DataType::Utf8View);
}

#[test]
fn hidden_aggregate_is_rejected_by_sql_user_resolution() {
    let catalog = test_exact_aggregate_catalog(
        "$hidden_stat",
        FunctionVisibility::Hidden,
        [AggregateOverloadMetadata::try_new(
            "test/$hidden_stat/v1",
            [DataType::Int64],
            DataType::Int64,
            DataType::Int64,
            "test/$hidden_stat/state-v1",
        )
        .unwrap()],
    );
    assert!(!SqlFunctionCatalog::contains_aggregate(
        &catalog,
        "$hidden_stat"
    ));
    assert_eq!(
        SqlFunctionCatalog::resolve_aggregate_signature(
            &catalog,
            "$hidden_stat",
            &[DataType::Int64],
            &SqlCompileControl::unbounded()
        ),
        Err(FunctionResolutionError::HiddenFunction)
    );
}
