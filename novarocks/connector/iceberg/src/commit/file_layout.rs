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

//! Layout frozen by the coordinator for the data-file branch only.
use crate::iceberg::spec::{NullOrder, SortDirection, SortOrder, TableMetadata, Transform};
use crate::table_properties::layout::{BLOOM, OBJECT_LAYOUT, row_path};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

#[derive(Clone, Debug)]
pub(crate) struct FileSortKey {
    pub(crate) field_id: i32,
    pub(crate) path: Vec<u32>,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FileLayout {
    pub(crate) keys: Vec<FileSortKey>,
    pub(crate) order_id: i32,
    pub(crate) bloom_columns: Vec<String>,
    pub(crate) object_store: bool,
    pub(crate) omit_partition_paths: bool,
}

impl FileLayout {
    pub(crate) fn bind(
        metadata: &TableMetadata,
        enabled: bool,
        requested: Option<&SortOrder>,
    ) -> Result<Self, ConnectorError> {
        let properties = metadata.properties();
        let mut bloom_columns = properties
            .iter()
            .filter(|(_, v)| v.eq_ignore_ascii_case("true"))
            .filter_map(|(name, _)| name.strip_prefix(BLOOM))
            .filter(|name| {
                metadata
                    .current_schema()
                    .as_struct()
                    .fields()
                    .iter()
                    .any(|field| field.name == *name)
            })
            .map(str::to_owned)
            .collect::<Vec<_>>();
        bloom_columns.sort_unstable();
        let object_store = properties
            .get(OBJECT_LAYOUT)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let mut layout = Self {
            object_store,
            omit_partition_paths: object_store
                && properties
                    .get("write.object-storage.partitioned-paths")
                    .is_some_and(|v| v.eq_ignore_ascii_case("false")),
            bloom_columns,
            ..Self::default()
        };
        if !enabled {
            return Ok(layout);
        }
        let order = requested.unwrap_or_else(|| metadata.default_sort_order());
        for field in &order.fields {
            if field.transform != Transform::Identity {
                continue;
            }
            let Some(path) = row_path(metadata.current_schema(), field.source_id) else {
                continue;
            };
            layout.keys.push(FileSortKey {
                field_id: field.source_id,
                path: path
                    .into_iter()
                    .map(|index| {
                        u32::try_from(index)
                            .map_err(|_| invalid("Iceberg sort slot exceeds the writer protocol"))
                    })
                    .collect::<Result<_, _>>()?,
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            });
        }
        if !layout.keys.is_empty()
            && layout.keys.len() == order.fields.len()
            && let Some(known) = metadata
                .sort_orders_iter()
                .find(|known| known.fields == order.fields)
        {
            layout.order_id = i32::try_from(known.order_id)
                .map_err(|_| invalid("Iceberg sort order ID exceeds the manifest field"))?;
        }
        Ok(layout)
    }
}

fn invalid(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
