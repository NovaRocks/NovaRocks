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

//! Per-file facts shared by root and nested field binding.

use std::collections::HashMap;

use super::{ConnectorError, FileFieldIdCoverage, Literal, PartitionSpec, Schema, Struct, corrupt};
use crate::iceberg::spec::Transform;

pub(super) struct FieldSources<'a> {
    pub(super) coverage: FileFieldIdCoverage,
    identities: HashMap<i32, &'a Option<Literal>>,
}

impl<'a> FieldSources<'a> {
    pub(super) fn new(
        coverage: FileFieldIdCoverage,
        partition_spec: Option<&PartitionSpec>,
        partition_values: Option<&'a Struct>,
        table_schema: &Schema,
    ) -> Result<Self, ConnectorError> {
        let mut identities = HashMap::new();
        if let (Some(spec), Some(values)) = (partition_spec, partition_values) {
            // The file's historical spec determines the slots, even for
            // transformed fields and sources dropped from the current schema.
            if values.fields().len() != spec.fields().len() {
                return Err(corrupt(format!(
                    "iceberg split carries {} partition values for a spec with {} fields",
                    values.fields().len(),
                    spec.fields().len()
                )));
            }
            for (field, value) in spec.fields().iter().zip(values.fields()) {
                // Iceberg builds accessors only for primitives reachable
                // through structs. List elements and map sides have none.
                if field.transform == Transform::Identity
                    && table_schema.accessor_by_field_id(field.source_id).is_some()
                {
                    identities.insert(field.source_id, value);
                }
            }
        }
        Ok(Self {
            coverage,
            identities,
        })
    }

    /// An occupied slot can hold an explicit NULL.
    pub(super) fn identity(&self, source_id: i32) -> Option<&'a Option<Literal>> {
        self.identities.get(&source_id).copied()
    }

    /// The caller looks up the resolved slot only within its physical parent.
    /// Original IDs outrank identity values except for ORC timestamps, whose
    /// stored values can differ near the epoch. Mapped IDs always rank lower.
    pub(super) fn preferred_identity(
        &self,
        source_id: i32,
        has_slot: bool,
        orc_timestamp: bool,
    ) -> Option<&'a Option<Literal>> {
        if has_slot && self.coverage == FileFieldIdCoverage::Complete && !orc_timestamp {
            return None;
        }
        self.identity(source_id)
    }
}
