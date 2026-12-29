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
use crate::typed_read::schema_binding::{admit_orc_columns, bind_orc_columns, orc_file_schema};
use novarocks_fs::{FileFormat, open_orc_footer_read, read_orc_footer_async};

pub(super) fn admit(request: &IcebergPageSourceRequest<'_>) -> Result<(), ConnectorError> {
    if !request.relation.table_scan
        || request.relation.read_projection != IcebergReadProjection::Sql
        || request.delete_mode != DeleteEvaluationMode::ExcludeDeleted
    {
        return Err(unsupported("Iceberg ORC requires an ordinary table scan"));
    }
    if request.split.file_size() == 0 {
        return Err(corrupt("empty Iceberg ORC data file".to_owned()));
    }
    if !request.split.deletes().is_empty() {
        return Err(unsupported(
            "Iceberg ORC data files with deletes are unsupported",
        ));
    }
    admit_orc_columns(request.columns)
}

impl IcebergDataPageSource {
    pub(super) async fn open_orc(&mut self, access: &FsAccessHandle) -> Result<(), ConnectorError> {
        let checks = self.layout.predicate_checks(&self.effective_predicate)?;
        let size = self.file_size()?;
        let path = self.file.path();
        let file = access
            .bind_location(path, FileIdentity::new(path, size, None))
            .map_err(map_file_error)?;
        let request = FileReadRequest {
            file,
            format: FileFormat::Orc,
            range: self.file.read_range()?,
            projection: FileProjection::All,
            sizing: self.budget,
            predicates: Arc::from([]),
            row_groups: None,
            options: self.reader_options,
            cache: self.cache.clone(),
            prepared_input: None,
            context: self.context.clone(),
        };
        let footer = read_orc_footer_async(request)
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
            table_schema: &self.table_schema,
            file_schema: &schema,
            name_mapping: self.name_mapping.clone(),
            partition_spec: Some(&self.partition_spec),
            partition_values: Some(&self.partition_values),
            columns: self.layout.handles(),
        })?;
        let positions = self.positions_required(&binding);
        let projection = FileProjection::RootIndices(binding.root_projection().to_vec());
        let reader = open_orc_footer_read(footer, projection, positions).map_err(map_file_error)?;
        self.install_scan(binding, checks, positions, Some(Box::new(reader)), None)
    }
}
