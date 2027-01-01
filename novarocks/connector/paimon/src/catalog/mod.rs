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

//! Role-local filesystem discovery. Never construct an independent SDK catalog.
use crate::access::{Installation, ManagedIo};
use crate::role_binding::suspended;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{
    CatalogName, ConnectorError as Error, ConnectorErrorKind as Kind, ConnectorTableIdentity,
    LocalConnectorBindingKey,
};
use std::sync::Arc;

mod filesystem;
pub(crate) mod metadata;
pub(crate) mod view;

type Result<T> = std::result::Result<T, Error>;

pub(crate) struct Catalog {
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) installation: Option<Arc<Installation>>,
}

struct Session {
    root: String,
    registration: Option<crate::hms::discovery::Registration>,
    io: ManagedIo,
}

impl Catalog {
    fn session(&self, name: &CatalogName, request: &ConnectorRequestContext) -> Result<Session> {
        let installation = self.installation.as_ref().ok_or_else(suspended)?;
        if name != &self.key.catalog_name || request.access_identity().is_none() {
            return Err(Error::new(
                Kind::PermissionDenied,
                "unauthorized Paimon catalog request",
            ));
        }
        request.original_operation_control().check_active()?;
        Ok(Session {
            registration: installation.metastore().map(|directory| {
                crate::hms::discovery::Registration {
                    directory: directory.clone(),
                    request: request.clone(),
                    root: installation.warehouse().clone(),
                }
            }),
            root: installation.warehouse().uri().to_owned(),
            io: installation.open(request.clone(), None)?,
        })
    }
}

// Reject aliases, SDK branch/system-table syntax and encoded path separators
// before constructing a URI. Listing never turns an untrusted key into a path.
pub(crate) fn ordinary(name: &str) -> bool {
    !name.is_empty()
        && name.trim() == name
        && !name.contains(['/', '\\', '%', '?', '#', '$', '@', '.', ':'])
        && !name.chars().any(char::is_control)
}

fn component(name: &str) -> Result<&str> {
    ordinary(name)
        .then_some(name)
        .ok_or_else(|| Error::new(Kind::Unsupported, "expected an ordinary Paimon identifier"))
}

impl Session {
    fn database(&self, name: &str) -> Result<String> {
        Ok(format!("{}/{}.db", self.root, component(name)?))
    }

    async fn location(&self, table: &ConnectorTableIdentity) -> Result<String> {
        if let Some(hms) = &self.registration {
            return hms.location(&table.namespace, &table.table).await;
        }
        Ok(format!(
            "{}/{}",
            self.database(&table.namespace)?,
            component(&table.table)?
        ))
    }
}

// Reuse the same authorized capture for a directly supplied static role.
impl crate::recipe::PaimonReadView {
    pub async fn current(
        installation: Arc<Installation>,
        request: novarocks_connector_api::connector::ConnectorTableRequest,
    ) -> Result<Self> {
        let handle = installation.handle();
        let catalog = Catalog {
            key: LocalConnectorBindingKey {
                catalog_name: handle.catalog_name().clone(),
                incarnation: novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes(
                    uuid::Uuid::now_v7().into_bytes(),
                ),
            },
            installation: Some(installation.clone()),
        };
        let input = catalog.capture(request).await?;
        let fields = input.view.schema.fields().iter().map(|f| f.id()).collect();
        Self::freeze(&input.view, handle, fields)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_literal_single_components_can_name_objects() {
        for bad in [
            "", "..", "../bad", "a%2fb", "a/b", "a\\b", "x$files", "t@dev", " s", "s?", "x#y",
            "t\n",
        ] {
            assert!(component(bad).is_err());
        }
        assert_eq!(component("append_rename").unwrap(), "append_rename");
    }
}
