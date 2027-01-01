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
//! The per-file decision of a read that plans its files from manifests. One
//! manifest job of a scan and a complete observation decide it the same way.

use std::collections::BTreeSet;

use novarocks_connector_types::{ConnectorError, TupleDomain};

use super::file_metrics::{self, ColumnBinding, StaticColumn};
use super::{planned_data_file, validate_scalar_integer_manifest_facts};
use crate::iceberg::spec::{PartitionSpec, Schema};
use crate::manifest::scan_pruning::{SpecProjection, supports_projection};
use crate::read_model::IcebergReadFile;
use crate::typed_read::{IcebergColumnHandle, IcebergPlannedDataFile, IcebergTableHandle};

/// The offered columns whose filters can leave out files of a scan, decided
/// from the frozen schema and partition specs without reading a manifest.
pub(crate) fn prunable_columns(
    handle: &IcebergTableHandle,
    schema: &Schema,
    offered: &BTreeSet<IcebergColumnHandle>,
) -> Result<BTreeSet<IcebergColumnHandle>, ConnectorError> {
    let specs = handle
        .partition_spec_jsons()
        .keys()
        .map(|spec_id| handle.parse_partition_spec(*spec_id))
        .collect::<Result<Vec<_>, _>>()?;
    let mut columns = BTreeSet::new();
    for column in offered {
        let Some(binding) = ColumnBinding::bind(schema, handle, column)? else {
            continue;
        };
        let partitions = specs.iter().flat_map(PartitionSpec::fields).any(|field| {
            field.source_id == column.base_field_id() && supports_projection(field.transform)
        });
        if partitions || file_metrics::has_ordered_bounds(binding.primitive) {
            columns.insert(column.clone());
        }
    }
    Ok(columns)
}

pub(crate) struct FileSelector<'scan> {
    handle: &'scan IcebergTableHandle,
    /// Absent when no static predicate restricts the read.
    static_columns: Option<Vec<StaticColumn<'scan>>>,
    dynamic_columns: Vec<ColumnBinding<'scan>>,
}

impl<'scan> FileSelector<'scan> {
    pub(crate) fn try_new(
        handle: &'scan IcebergTableHandle,
        schema: &'scan Schema,
        predicate: Option<&'scan TupleDomain<IcebergColumnHandle>>,
        dynamic_filter_columns: &'scan BTreeSet<IcebergColumnHandle>,
    ) -> Result<Self, ConnectorError> {
        let predicate = predicate.filter(|predicate| !predicate.is_all());
        Ok(Self {
            handle,
            static_columns: predicate
                .map(|predicate| file_metrics::static_bindings(schema, handle, Some(predicate)))
                .transpose()?,
            dynamic_columns: dynamic_filter_columns
                .iter()
                .filter_map(|column| ColumnBinding::bind(schema, handle, column).transpose())
                .collect::<Result<_, _>>()?,
        })
    }

    /// Plan the file unless its manifest facts exclude it. `projection` holds
    /// the static predicate for the partition spec of the file.
    pub(crate) fn select(
        &self,
        file: IcebergReadFile,
        spec: Option<&PartitionSpec>,
        projection: Option<&SpecProjection>,
    ) -> Result<Option<IcebergPlannedDataFile>, ConnectorError> {
        // Validate supplied narrow-domain facts before they can prove that
        // a file is prunable. Missing bounds remain conservative.
        validate_scalar_integer_manifest_facts(
            self.handle.scalar_integer_domains(),
            file.manifest.as_ref(),
            spec,
            file.partition_values.as_ref(),
        )?;
        if let Some(columns) = &self.static_columns
            && !file_metrics::may_match(columns, &file, spec)?
        {
            // A zero-row file no longer reaches dynamic projection. Retain
            // the count checks for columns requested only by that path.
            if file.record_count == Some(0) {
                for column in &self.dynamic_columns {
                    column.facts(&file, spec)?;
                }
            }
            return Ok(None);
        }
        if let Some(projection) = projection
            && !projection
                .file_may_match(file.partition_values.as_ref(), file.manifest.file_format)?
        {
            return Ok(None);
        }
        let domain = file_metrics::dynamic_domain(&self.dynamic_columns, &file, spec)?;
        planned_data_file(file, domain).map(Some)
    }
}
