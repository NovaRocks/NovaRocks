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

//! Complete catalog metadata for maintenance without new storage authority.

use crate::iceberg::spec::TableMetadata;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use super::CatalogCommitBase;

pub(crate) fn complete_metadata(
    metadata: TableMetadata,
    location: Option<&str>,
) -> Result<CatalogCommitBase, ConnectorError> {
    let location = location
        .filter(|location| !location.is_empty())
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Complete catalog metadata has no exact metadata location",
            )
        })?;
    Ok(CatalogCommitBase {
        glue: None,
        metadata,
        metadata_location: location.to_owned(),
    })
}
