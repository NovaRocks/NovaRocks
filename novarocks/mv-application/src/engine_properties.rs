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

//! Application properties of the MV engine. Iceberg declares storage properties.

use std::{collections::BTreeSet, error::Error, fmt};

use novarocks_query_application::sql::property_evaluation::EvaluatedDdlProperty;
use novarocks_spi::connector::{
    DdlPropertyChange, DdlPropertyDeclaration, DdlPropertyDeclarationError, DdlPropertyType,
    DdlPropertyValue,
};

use crate::repository::InitialMvRefreshConfiguration;

const PRIMARY_KEY: &str = "primary_key";

pub fn engine_property_declarations()
-> Result<Vec<DdlPropertyDeclaration>, DdlPropertyDeclarationError> {
    Ok(vec![DdlPropertyDeclaration::new(
        PRIMARY_KEY,
        DdlPropertyType::ArrayVarchar,
        DdlPropertyValue::Null,
        false,
    )?])
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvEnginePropertyErrorKind {
    InvalidValue,
    Unsupported,
    Invariant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvEnginePropertyError {
    kind: MvEnginePropertyErrorKind,
    property: String,
    message: String,
}

impl MvEnginePropertyError {
    pub const fn kind(&self) -> MvEnginePropertyErrorKind {
        self.kind
    }

    pub fn property(&self) -> &str {
        &self.property
    }
}

impl fmt::Display for MvEnginePropertyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}
impl Error for MvEnginePropertyError {}

fn invalid(property: &str, message: impl Into<String>) -> MvEnginePropertyError {
    MvEnginePropertyError {
        kind: MvEnginePropertyErrorKind::InvalidValue,
        property: property.into(),
        message: message.into(),
    }
}

fn invalid_evaluated(property: &str) -> MvEnginePropertyError {
    MvEnginePropertyError {
        kind: MvEnginePropertyErrorKind::Invariant,
        property: property.into(),
        message: format!("Invalid evaluated MV engine property '{property}'"),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvCreateEngineProperties {
    pub refresh: InitialMvRefreshConfiguration,
    pub primary_key: Option<Vec<String>>,
}

/// Consume only the evaluated engine subset. Storage properties are projected
/// by the selected provider. Table/schema-dependent key checks remain later.
pub fn prepare_create_engine_properties(
    properties: &[EvaluatedDdlProperty],
) -> Result<MvCreateEngineProperties, MvEnginePropertyError> {
    let mut primary_key = None;
    for property in properties {
        if property.name == PRIMARY_KEY {
            if matches!(
                property.change,
                DdlPropertyChange::Reset(DdlPropertyValue::Null)
            ) {
                continue;
            }
            let DdlPropertyChange::Set(DdlPropertyValue::ArrayVarchar(columns)) = &property.change
            else {
                // CREATE preparation omitted the NULL default already.
                return Err(invalid_evaluated(PRIMARY_KEY));
            };
            validate_primary_key_names(columns.iter().map(Option::as_deref))?;
            primary_key = Some(columns.iter().flatten().cloned().collect());
        } else {
            return Err(invalid_evaluated(&property.name));
        }
    }
    Ok(MvCreateEngineProperties {
        refresh: InitialMvRefreshConfiguration::default(),
        primary_key,
    })
}

fn validate_primary_key_names<'a>(
    columns: impl IntoIterator<Item = Option<&'a str>>,
) -> Result<(), MvEnginePropertyError> {
    let mut seen = BTreeSet::new();
    for column in columns {
        let name =
            column.ok_or_else(|| invalid(PRIMARY_KEY, "MV primary_key must not contain NULL"))?;
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(invalid(
                PRIMARY_KEY,
                format!("duplicate column `{name}` in PRIMARY KEY clause"),
            ));
        }
    }
    if seen.is_empty() {
        return Err(invalid(
            PRIMARY_KEY,
            "PRIMARY KEY clause requires at least one column",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(name: &str, value: DdlPropertyValue) -> EvaluatedDdlProperty {
        EvaluatedDdlProperty {
            name: name.into(),
            change: DdlPropertyChange::Set(value),
        }
    }

    #[test]
    fn create_applies_real_defaults_and_preserves_declared_primary_key_order() {
        use DdlPropertyValue as V;
        let defaults = prepare_create_engine_properties(&[]).unwrap();
        assert_eq!(defaults.refresh, InitialMvRefreshConfiguration::default());
        assert_eq!(defaults.primary_key, None);

        let evaluated = [set(
            "primary_key",
            V::ArrayVarchar(vec![Some("Second".into()), Some("first".into())]),
        )];
        let create = prepare_create_engine_properties(&evaluated).unwrap();
        assert_eq!(
            create.primary_key,
            Some(vec!["Second".into(), "first".into()])
        );
    }

    #[test]
    fn create_rejects_retired_refresh_properties() {
        for property in [
            "refresh_policy",
            "refresh_interval",
            "refresh_paused",
            "refresh_owner",
            "refresh_deployment",
        ] {
            assert!(
                prepare_create_engine_properties(&[set(
                    property,
                    DdlPropertyValue::Boolean(false)
                )])
                .is_err()
            );
        }
    }
}
