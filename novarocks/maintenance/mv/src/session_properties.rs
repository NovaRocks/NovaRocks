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

//! Catalog session property declarations owned by MV refresh planning.

use novarocks_connector_api::connector::{ConnectorSessionDefault, ConnectorSessionDefaultValue};
use novarocks_connector_types::ConnectorProviderBindingKey;
use novarocks_query::sql::session::registry::{
    PropertyDeclaration, SessionPropertyError, SessionPropertyInputs, SessionPropertyType,
    SessionPropertyValue,
};

pub const INCREMENTAL_REFRESH_ENABLED: &str = "incremental_refresh_enabled";
const DEFAULT_INCREMENTAL_REFRESH_ENABLED: bool = true;

pub fn incremental_refresh_enabled_declaration() -> Result<PropertyDeclaration, SessionPropertyError>
{
    PropertyDeclaration::catalog(
        INCREMENTAL_REFRESH_ENABLED,
        SessionPropertyType::Boolean,
        Some(SessionPropertyValue::Boolean(
            DEFAULT_INCREMENTAL_REFRESH_ENABLED,
        )),
        "Enable incremental refresh for materialized views when possible",
        false,
        |_| Ok(()),
    )
}

/// Choose the preference for new work after any original recovery decision.
pub fn new_refresh_prefers_full(
    inputs: Option<&SessionPropertyInputs>,
    target: &novarocks_connector_api::connector::ConnectorControlBinding,
    requested_full: bool,
) -> Result<bool, &'static str> {
    if requested_full {
        return Ok(true);
    }
    let key = ConnectorProviderBindingKey {
        instance_id: target.descriptor().instance_id.clone(),
        incarnation: target.incarnation(),
    };
    match inputs.and_then(|inputs| {
        inputs.read_catalog_override_for_binding(&key, INCREMENTAL_REFRESH_ENABLED)
    }) {
        Some(SessionPropertyValue::Boolean(value)) => Ok(!value),
        Some(_) => Err("MV refresh received a non-boolean validated session property"),
        None => match target.session_defaults().get(INCREMENTAL_REFRESH_ENABLED) {
            Some(
                ConnectorSessionDefault::Public(ConnectorSessionDefaultValue::Boolean(value))
                | ConnectorSessionDefault::Private(ConnectorSessionDefaultValue::Boolean(value)),
            ) => Ok(!value),
            _ => Err("MV refresh has no bound catalog incremental refresh default"),
        },
    }
}
