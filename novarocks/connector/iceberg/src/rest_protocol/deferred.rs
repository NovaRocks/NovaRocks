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

//! A frozen table-load response and its closed access delegation.
//!
//! A vended table response must not select a FileIO before its companion
//! credentials have entered the query-attempt collector. The response is
//! therefore frozen first, and materialized only with the FileIO the caller
//! chooses afterwards. The delegation is converted at once into a closed type
//! that has no serialization and no value-printing `Debug`.

use std::fmt;

use crate::iceberg::io::FileIO;
use crate::iceberg::spec::TableMetadata;
use crate::iceberg::table::Table;
use crate::iceberg::{Runtime, TableIdent};
use crate::rest_protocol::minimal_view::{RawStorageCredential, StorageCredentials};
use crate::rest_protocol::wire::LoadTableResult;

/// Response-local table defaults and ordered storage credentials.
///
/// Values leave only through [`RestDelegation::into_parts`], which the
/// one credential adapter consumes.
pub(crate) struct RestDelegation {
    file_properties: std::collections::HashMap<String, String>,
    credentials: StorageCredentials,
}

impl RestDelegation {
    pub(crate) fn new(credentials: StorageCredentials) -> Self {
        Self {
            credentials,
            file_properties: Default::default(),
        }
    }

    pub(crate) fn with_file_properties(
        mut self,
        mut properties: std::collections::HashMap<String, String>,
    ) -> Self {
        properties.retain(|key, _| {
            matches!(
                key.as_str(),
                "s3.access-key-id"
                    | "s3.secret-access-key"
                    | "s3.session-token"
                    | "s3.session-token-expires-at-ms"
                    | "client.refresh-credentials-enabled"
                    | "client.refresh-credentials-endpoint"
                    | "token"
                    | "credential"
            )
        });
        self.file_properties = properties;
        self
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.credentials.len() == 0 && self.file_properties.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.credentials.len()
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        std::collections::HashMap<String, String>,
        StorageCredentials,
    ) {
        (self.file_properties, self.credentials)
    }
}

impl fmt::Debug for RestDelegation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Key names only: config values are credentials.
        formatter
            .debug_struct("RestDelegation")
            .field("credentials", &self.credentials)
            .finish()
    }
}

/// An immutable table-load response that has not selected a FileIO yet.
pub(crate) struct FrozenLoadTable {
    ident: TableIdent,
    metadata_location: Option<String>,
    metadata: TableMetadata,
    runtime: Runtime,
}

impl FrozenLoadTable {
    /// Freeze the table metadata separately from its response-local FileIO
    /// defaults. Only the delegation path may consume those defaults.
    pub(crate) fn from_response(
        ident: TableIdent,
        response: LoadTableResult,
        runtime: Runtime,
    ) -> (Self, RestDelegation) {
        let LoadTableResult {
            metadata_location,
            metadata,
            config,
            storage_credentials,
        } = response;
        let credentials = match storage_credentials {
            None => StorageCredentials::Absent,
            Some(credentials) => StorageCredentials::Present(
                credentials
                    .into_iter()
                    .map(|credential| {
                        RawStorageCredential::from_decoded(
                            credential.prefix,
                            credential.config.into_iter().collect(),
                        )
                    })
                    .collect(),
            ),
        };
        (
            Self {
                ident,
                metadata_location,
                metadata,
                runtime,
            },
            RestDelegation::new(credentials).with_file_properties(config),
        )
    }

    pub(crate) fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub(crate) fn identifier(&self) -> &TableIdent {
        &self.ident
    }

    /// Materialize the frozen response with the caller's FileIO.
    pub(crate) fn materialize(self, file_io: FileIO) -> crate::iceberg::Result<Table> {
        let builder = Table::builder()
            .identifier(self.ident)
            .file_io(file_io)
            .metadata(self.metadata)
            .runtime(self.runtime);
        match self.metadata_location {
            Some(location) => builder.metadata_location(location).build(),
            None => builder.build(),
        }
    }
}

impl fmt::Debug for FrozenLoadTable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FrozenLoadTable")
            .field("table", &self.ident)
            .field("has_metadata_location", &self.metadata_location.is_some())
            .finish_non_exhaustive()
    }
}
