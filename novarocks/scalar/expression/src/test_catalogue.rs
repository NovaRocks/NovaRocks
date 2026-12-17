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

//! Only the function authors needed by each fixture.
use novarocks_functions::PureEngineFunctionCatalog;
use std::sync::LazyLock;

pub(crate) use novarocks_collection_functions::CollectionFunctions as Collection;
pub(crate) use novarocks_conversion_functions::ConversionFunctions as Conversion;
pub(crate) use novarocks_functions::testkit::{
    bundle_metadata, installed_bundles as installed, scalar_subset,
};
pub(crate) use novarocks_json_functions::JsonFunctions as Json;
pub(crate) use novarocks_numeric_functions::NumericFunctions as Numeric;
pub(crate) use novarocks_string_functions::StringFunctions as Text;
pub(crate) use novarocks_temporal_functions::TemporalFunctions as Temporal;
pub(crate) use novarocks_value_functions::ValueFunctions as Value;

pub(crate) fn random() -> PureEngineFunctionCatalog {
    scalar_subset(&bundle_metadata(&[&Numeric]), &["rand"])
}

pub(crate) fn numeric() -> PureEngineFunctionCatalog {
    static FUNCTIONS: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        use novarocks_scalar_types::OperatorFunction::*;
        scalar_subset(
            &bundle_metadata(&[&Numeric, &Value]),
            &[
                "round",
                "rand",
                "if",
                "coalesce",
                Add.catalog_name(),
                Subtract.catalog_name(),
                Multiply.catalog_name(),
                Divide.catalog_name(),
                Modulo.catalog_name(),
                Identical.catalog_name(),
            ],
        )
    });
    FUNCTIONS.clone()
}

pub(crate) fn guarded() -> PureEngineFunctionCatalog {
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Value]),
        &["if", "coalesce", "round", "rand"],
    )
}

pub(crate) fn comparisons() -> PureEngineFunctionCatalog {
    use novarocks_scalar_types::OperatorFunction::*;
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Value, &Json]),
        &[
            "rand",
            "round",
            "if",
            "json_parse",
            Equal.catalog_name(),
            NotEqual.catalog_name(),
            LessThan.catalog_name(),
            LessThanOrEqual.catalog_name(),
            GreaterThan.catalog_name(),
            GreaterThanOrEqual.catalog_name(),
        ],
    )
}

pub(crate) fn unary() -> PureEngineFunctionCatalog {
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Text]),
        &["round", "rand", "__operator_not"],
    )
}

pub(crate) fn array_probe() -> PureEngineFunctionCatalog {
    let numeric = scalar_subset(
        &bundle_metadata(&[&Numeric]),
        &["rand", "__operator_modulo", "__operator_divide"],
    );
    let probe = novarocks_collection_functions::array_projection_diagnostic_private_test_catalog(
        &novarocks_value_functions::ValueFunctions,
    );
    let functions = novarocks_functions::testkit::installed_functions(|builder| {
        for definition in probe
            .definitions()
            .iter()
            .chain(numeric.metadata().definitions())
        {
            builder.register(definition.clone())?;
        }
        Ok(())
    });
    functions
}

pub(crate) fn array_source() -> PureEngineFunctionCatalog {
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Collection, &Value]),
        &["__array_struct_subfield", "__operator_modulo", "if", "rand"],
    )
}

pub(crate) fn if_only() -> PureEngineFunctionCatalog {
    scalar_subset(&bundle_metadata(&[&Value]), &["if"])
}
