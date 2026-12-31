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

//! Shared Iceberg identifiers and complete listing order.
use novarocks_catalog_types::naming::normalize_identifier;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::iceberg::{NamespaceIdent, TableIdent};

use super::{CatalogNamespaceName, CatalogTableName};

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

pub(crate) fn namespace_ident(
    name: &CatalogNamespaceName,
) -> Result<NamespaceIdent, ConnectorError> {
    let namespace = if name.exact_discovery {
        name.namespace.to_string()
    } else {
        normalize_identifier(&name.namespace).map_err(invalid)?
    };
    Ok(NamespaceIdent::new(namespace))
}

pub(crate) fn table_ident(name: &CatalogTableName) -> Result<TableIdent, ConnectorError> {
    let normalize_or_copy = |value: &str| {
        if name.exact_discovery {
            Ok(value.to_owned())
        } else {
            normalize_identifier(value).map_err(invalid)
        }
    };
    let namespace = normalize_or_copy(&name.namespace)?;
    let table = normalize_or_copy(&name.name)?;
    TableIdent::from_strs([namespace.as_str(), table.as_str()])
        .map_err(|error| invalid(format!("build Iceberg identity for {name}: {error}")))
}

/// Order a complete listing and drop duplicate names.
pub(crate) fn sorted_unique(mut names: Vec<String>) -> Vec<String> {
    names.sort();
    names.dedup();
    names
}
