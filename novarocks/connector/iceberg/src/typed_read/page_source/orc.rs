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

use super::*;
use crate::typed_read::schema_binding::{
    IcebergMetadataColumn, admit_orc_columns, bind_orc_columns, orc_file_schema,
};
use novarocks_fs::{FileFormat, OrcRootPredicate, open_orc_footer_read, read_orc_footer_async};

pub(super) fn admit(request: &IcebergPageSourceRequest<'_>) -> Result<(), ConnectorError> {
    if request.split.file_size() == 0 {
        return Err(corrupt("empty Iceberg ORC data file".to_owned()));
    }
    admit_orc_columns(request.columns)
}

impl IcebergDataPageSource {
    pub(super) async fn open_orc(&mut self, file: BoundFile) -> Result<(), ConnectorError> {
        let checks = self.layout.predicate_checks(&self.effective_predicate)?;
        let path = self.file.path();
        let request = FileReadRequest {
            file,
            format: FileFormat::Orc,
            range: self.file.read_range()?,
            projection: FileProjection::All,
            sizing: self.budget,
            predicates: Arc::from([]),
            row_groups: None,
            options: self.reader_options,
            prepared_input: None,
            context: self.context.clone(),
        };
        let retain = checks.iter().any(|check| {
            let handle = &self.layout.handles()[check.channel];
            handle.is_base_column()
                && IcebergMetadataColumn::from_field_id(handle.base_field_id()).is_none()
                && matches!(
                    check.domain.value_type(),
                    ConnectorValueType::Boolean
                        | ConnectorValueType::Integer
                        | ConnectorValueType::BigInt
                )
        });
        let footer = read_orc_footer_async(request, retain)
            .await
            .map_err(map_file_error)?;
        if i64::try_from(footer.row_count()) != Ok(self.file.file_record_count) {
            return Err(corrupt(format!(
                "Iceberg ORC file {path} contains {} rows but its manifest declares {}",
                footer.row_count(),
                self.file.file_record_count
            )));
        }
        let schema = orc_file_schema(footer.facts())?;
        let binding = bind_orc_columns(IcebergSchemaBindingRequest {
            table_version: self.table_version,
            table_schema: &self.table_schema,
            file_schema: &schema,
            name_mapping: self.name_mapping.clone(),
            partition_spec: Some(&self.partition_spec),
            partition_values: Some(&self.partition_values),
            columns: self.layout.handles(),
        })?;
        let positions = self.positions_required(&binding);
        let projection = FileProjection::RootIndices(binding.root_projection().to_vec());
        let predicates = checks
            .iter()
            .filter_map(|check| {
                let root = binding.orc_statistics_root(check.channel)?;
                Some(OrcRootPredicate::new(root, check.domain.clone()))
            })
            .collect::<Vec<_>>();
        let reader = open_orc_footer_read(footer, projection, positions, &predicates)
            .map_err(map_file_error)?;
        self.install_scan(binding, checks, positions, Some(Box::new(reader)), None)
    }
}
