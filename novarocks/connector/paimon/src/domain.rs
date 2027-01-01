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

use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;

use novarocks_connector_api::connector::implementation::TypedConnectorReadTypes;
use novarocks_connector_api::connector::read_stack::{
    ColumnHandle, ConnectorSplit, ConnectorTableHandle, SchemaTableName, SplitWeight,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::schema::PaimonDataType;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PaimonMergeEngine {
    AppendOnly,
    Deduplicate,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PaimonBucketMode {
    Unbucketed,
    Fixed,
    Dynamic,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PaimonDataCompression {
    Uncompressed,
    Snappy,
    Zstd,
    Lz4Raw,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PaimonColumn {
    field_id: i32,
    name: Arc<str>,
    data_type: PaimonDataType,
    nullable: bool,
    output_ordinal: u32,
}

impl PaimonColumn {
    pub fn try_new(
        field_id: i32,
        name: impl AsRef<str>,
        data_type: PaimonDataType,
        nullable: bool,
        output_ordinal: u32,
    ) -> Result<Self, ConnectorError> {
        let name = name.as_ref();
        if field_id < 0 || name.is_empty() {
            return Err(invalid("Paimon column identity is invalid"));
        }
        Ok(Self {
            field_id,
            name: Arc::from(name),
            data_type,
            nullable,
            output_ordinal,
        })
    }

    pub const fn field_id(&self) -> i32 {
        self.field_id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub const fn data_type(&self) -> PaimonDataType {
        self.data_type
    }
    pub const fn nullable(&self) -> bool {
        self.nullable
    }
    pub const fn output_ordinal(&self) -> u32 {
        self.output_ordinal
    }
}

impl ColumnHandle for PaimonColumn {}

#[derive(Clone, Debug)]
pub struct PaimonTable {
    name: SchemaTableName,
    location: Arc<str>,
    merge_engine: PaimonMergeEngine,
    bucket_mode: PaimonBucketMode,
    primary_key_field_ids: Arc<[i32]>,
    partition_field_ids: Arc<[i32]>,
}

impl PaimonTable {
    pub fn try_new(
        name: SchemaTableName,
        location: impl AsRef<str>,
        merge_engine: PaimonMergeEngine,
        bucket_mode: PaimonBucketMode,
        primary_key_field_ids: Vec<i32>,
        partition_field_ids: Vec<i32>,
    ) -> Result<Self, ConnectorError> {
        let location = bounded_location(location.as_ref())?;
        validate_field_ids(&primary_key_field_ids)?;
        validate_field_ids(&partition_field_ids)?;
        if merge_engine == PaimonMergeEngine::AppendOnly && !primary_key_field_ids.is_empty() {
            return Err(invalid(
                "append-only Paimon table cannot declare primary keys",
            ));
        }
        if merge_engine == PaimonMergeEngine::Deduplicate && primary_key_field_ids.is_empty() {
            return Err(invalid("deduplicate Paimon table requires primary keys"));
        }
        Ok(Self {
            name,
            location,
            merge_engine,
            bucket_mode,
            primary_key_field_ids: Arc::from(primary_key_field_ids),
            partition_field_ids: Arc::from(partition_field_ids),
        })
    }

    pub fn location(&self) -> &str {
        &self.location
    }
    pub const fn merge_engine(&self) -> PaimonMergeEngine {
        self.merge_engine
    }
    pub const fn bucket_mode(&self) -> PaimonBucketMode {
        self.bucket_mode
    }
    pub fn primary_key_field_ids(&self) -> &[i32] {
        &self.primary_key_field_ids
    }
    pub fn partition_field_ids(&self) -> &[i32] {
        &self.partition_field_ids
    }
}

impl ConnectorTableHandle for PaimonTable {
    fn schema_table_name(&self) -> &SchemaTableName {
        &self.name
    }
}

pub use crate::recipe::PaimonReadView;

#[derive(Clone)]
pub struct PaimonSplit {
    pub(crate) id: [u8; 32],
    pub(crate) unit: Arc<paimon::DataSplit>,
    pub(crate) encoded: bytes::Bytes,
    weight: SplitWeight,
    retained: u64,
}

impl std::fmt::Debug for PaimonSplit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaimonSplit")
            .field("snapshot", &self.unit.snapshot_id())
            .field("files", &self.unit.data_files().len())
            .finish_non_exhaustive()
    }
}

// The SDK intentionally skips live grants. Reject any representation needing
// one, including an unrestricted response and a grant-less authorization mark.
#[derive(serde::Deserialize)]
struct Modes {
    #[serde(default)]
    query_auth_required: bool,
    query_auth_response: Option<serde::de::IgnoredAny>,
    object_location: Option<serde::de::IgnoredAny>,
}

fn check_unit(unit: &paimon::DataSplit, raw: &[u8]) -> Result<(), ConnectorError> {
    let modes: Modes = serde_json::from_slice(raw).map_err(|_| crate::recipe::invalid())?;
    if modes.query_auth_required
        || modes.query_auth_response.is_some()
        || modes.object_location.is_some()
        || unit.is_streaming()
        || unit.has_query_auth_rules()
        || unit
            .scores()
            .is_some_and(|scores| scores.iter().any(|v| !v.is_finite()))
    {
        return Err(unsupported("Paimon split requires unsupported state"));
    }
    if unit.snapshot_id() <= 0
        || unit.bucket_path().is_empty()
        || unit.partition().arity() < 0
        || unit.data_files().is_empty()
        || unit
            .data_files()
            .iter()
            .any(|f| f.file_name.is_empty() || f.schema_id < 0 || f.file_size < 0)
        || unit.data_deletion_files().is_some_and(|list| {
            list.len() != unit.data_files().len()
                || list.iter().flatten().any(|d| {
                    d.path().is_empty()
                        || d.offset() < 0
                        || d.length() <= 0
                        || d.offset().checked_add(d.length()).is_none()
                })
        })
        || unit
            .row_ranges()
            .is_some_and(|ranges| ranges.iter().any(|r| r.from() > r.to()))
    {
        return Err(crate::recipe::invalid());
    }
    Ok(())
}

impl PaimonSplit {
    pub(crate) fn freeze(id: [u8; 32], unit: paimon::DataSplit) -> Result<Self, ConnectorError> {
        if unit
            .scores()
            .is_some_and(|v| v.iter().any(|s| !s.is_finite()))
        {
            return Err(unsupported("non-finite Paimon index score"));
        }
        let encoded = serde_json::to_vec(&unit).map_err(|_| crate::recipe::invalid())?;
        Self::new(id, unit, encoded.into())
    }

    pub(crate) fn decode(id: [u8; 32], encoded: bytes::Bytes) -> Result<Self, ConnectorError> {
        let unit = serde_json::from_slice(&encoded).map_err(|_| crate::recipe::invalid())?;
        Self::new(id, unit, encoded)
    }

    fn new(
        id: [u8; 32],
        unit: paimon::DataSplit,
        encoded: bytes::Bytes,
    ) -> Result<Self, ConnectorError> {
        check_unit(&unit, &encoded)?;
        // A standard split is 128 MiB of input. Estimate the SDK graph from
        // the serialized variable data plus the concrete inline arrays.
        let weight = SplitWeight::from_proportion(
            (unit.total_size() as f64 / 134217728.0).clamp(0.01, 1.0),
        )?;
        let retained = size_of::<Self>()
            .saturating_add(size_of::<paimon::DataSplit>())
            .saturating_add(encoded.len().saturating_mul(2))
            .saturating_add(std::mem::size_of_val(unit.data_files()))
            .saturating_add(std::mem::size_of_val(
                unit.data_deletion_files().unwrap_or_default(),
            ))
            .saturating_add(std::mem::size_of_val(unit.row_ranges().unwrap_or_default()))
            .saturating_add(std::mem::size_of_val(unit.scores().unwrap_or_default()));
        Ok(Self {
            id,
            unit: Arc::new(unit),
            encoded,
            weight,
            retained: retained as u64,
        })
    }

    pub fn recipe_id(&self) -> [u8; 32] {
        self.id
    }
    pub fn snapshot_id(&self) -> i64 {
        self.unit.snapshot_id()
    }
    /// Physical observations only. Neither a level nor a non-empty deletion
    /// list in isolation determines the SDK reader's merge strategy.
    #[cfg(feature = "testkit")]
    pub fn file_observations(&self) -> Vec<(i32, Option<i64>, bool)> {
        let deletions = self.unit.data_deletion_files().unwrap_or_default();
        self.unit
            .data_files()
            .iter()
            .enumerate()
            .map(|(i, file)| {
                (
                    file.level,
                    file.delete_row_count,
                    deletions.get(i).is_some_and(Option::is_some),
                )
            })
            .collect()
    }

    pub fn file_count(&self) -> usize {
        self.unit.data_files().len()
    }
}

impl ConnectorSplit for PaimonSplit {
    fn split_weight(&self) -> SplitWeight {
        self.weight
    }
    fn retained_size_in_bytes(&self) -> u64 {
        self.retained
    }
}

pub struct PaimonReadTypes;

impl TypedConnectorReadTypes for PaimonReadTypes {
    type Table = PaimonTable;
    type Column = PaimonColumn;
    type ReadView = PaimonReadView;
    type Split = PaimonSplit;
}

fn bounded_location(value: &str) -> Result<Arc<str>, ConnectorError> {
    if value.is_empty() {
        return Err(invalid("Paimon location must be non-empty"));
    }
    Ok(Arc::from(value))
}

fn validate_field_ids(ids: &[i32]) -> Result<(), ConnectorError> {
    if ids.iter().any(|id| *id < 0)
        || ids.iter().copied().collect::<BTreeSet<_>>().len() != ids.len()
    {
        return Err(invalid("Paimon field IDs must be unique and non-negative"));
    }
    Ok(())
}

fn invalid(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn unsupported(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unsupported, message)
}
