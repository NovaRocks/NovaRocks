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

//! Two different questions about two snapshots, kept apart on purpose.
//!
//! Trino's `table_changes` is a table function: it reports *file-level events*
//! between two snapshots and stamps each row with the snapshot that produced
//! it. NovaRocks' incremental materialized views need something else entirely
//! -- the exact net row difference between two endpoints -- and modelling that
//! as a table function would make a wrong answer look like a supported query.
//!
//! The IMV contract in this module is therefore defined as a set difference of
//! two endpoints, not as a replay of manifest entries:
//!
//! * the forward (`+1`) output is `Visible(to) - Visible(from)`;
//! * the reverse (`-1`) output is `Visible(from) - Visible(to)`;
//! * a data file that is gone at `to` contributes all of its `from`-visible
//!   rows through [`IcebergDeletedDataFileRows`];
//! * for a surviving data file, [`IcebergVisibilityDifferenceRows`] evaluates
//!   both complete endpoint closures and owns every newly invisible row once.
//!
//! Replaying manifest entries instead would double count every row a
//! file rewrite touched, because the same logical row leaves one file
//! and enters another inside a single window. Anything this module cannot
//! prove -- endpoint visibility, or the disjointness above -- fails closed:
//! either as corrupt data, or as the same typed full-rebuild signal
//! `change_planning` already produces.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::wire::dto;
use novarocks_connector_api::connector::read_stack::{
    ConnectorSplit, ConnectorTableFunctionHandle, HostAddress, SchemaTableName, SplitWeight,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_rpc_codec::connector_read::{
    MAX_DELETES_PER_SPLIT, MAX_JSON_BYTES, MAX_SCAN_ASSIGNMENTS,
};

use crate::iceberg::spec::{NestedField, PartitionSpec, PrimitiveType, Schema, Type};

use super::column_handle::{IcebergColumnHandle, corrupt, invalid, unsupported};
use super::split::{
    IcebergDeleteFile, IcebergFileFormat, IcebergSplit, ParquetFileDecryptionData,
    validate_data_file_path,
};
use super::table_handle::validate_name_mapping_carrier;

/// The exact metadata columns Trino's `table_changes` appends.
pub const TABLE_CHANGES_METADATA_COLUMNS: [&str; 4] = [
    super::TableChangesColumnRole::ALL[0].name(),
    super::TableChangesColumnRole::ALL[1].name(),
    super::TableChangesColumnRole::ALL[2].name(),
    super::TableChangesColumnRole::ALL[3].name(),
];

/// Maximum number of row IDs one added-rows split may be narrowed to.
pub const MAX_RESTRICTED_ROW_IDS: usize = 4096;

/// The name of the change window's sign column.
///
/// It is not a field of the table schema and is never read from a data file:
/// [`IcebergChangeSplit::change_op`] derives it from the split variant, so
/// every row a split produces carries the same sign by construction.
pub const ICEBERG_CHANGE_OP_COLUMN: &str = "__change_op";

/// The field ID this connector assigns to `__change_op`.
///
/// Iceberg reserves 2147483447..=2147483646 for metadata columns and assigns
/// no ID to a change sign, because the table format has no notion of one.
/// Taking an ID from inside the reserved block keeps it from colliding with a
/// real table field, which the format keeps below the block, and this
/// particular value collides with none of the reserved IDs this crate already
/// spends.
pub const ICEBERG_CHANGE_OP_FIELD_ID: i32 = i32::MAX - 300;

/// The column handle behind `__change_op`.
///
/// The declared type is Iceberg `int`: the table format has no eight-bit
/// integer, and naming one here would claim a type Iceberg cannot express. The
/// column is required because a change row without a sign has no meaning, and
/// the variant that produces it always has one.
pub fn change_op_column_handle() -> Result<IcebergColumnHandle, ConnectorError> {
    IcebergColumnHandle::base_column(&NestedField::required(
        ICEBERG_CHANGE_OP_FIELD_ID,
        ICEBERG_CHANGE_OP_COLUMN,
        Type::Primitive(PrimitiveType::Int),
    ))
}

// ---------------------------------------------------------------------------
// Trino table_changes
// ---------------------------------------------------------------------------

/// What one `table_changes` split reports.
///
/// Only whole-file events exist here. Trino's `POSITIONAL_DELETE` is not
/// produced by this stack (see [`TableChangesFileChange`]), so it is not a
/// variant: carrying a value nothing can emit would only invite a reader
/// branch that is never exercised.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum TableChangesChangeType {
    AddedFile,
    DeletedFile,
}

impl TableChangesChangeType {
    pub const fn as_column_value(self) -> &'static str {
        match self {
            Self::AddedFile => "insert",
            Self::DeletedFile => "delete",
        }
    }

    fn to_proto(self) -> dto::TableChangesChangeType {
        match self {
            Self::AddedFile => dto::TableChangesChangeType::AddedFile,
            Self::DeletedFile => dto::TableChangesChangeType::DeletedFile,
        }
    }

    fn from_proto(raw: i32) -> Result<Self, ConnectorError> {
        let value = dto::TableChangesChangeType::try_from(raw)
            .map_err(|_| invalid("unknown table changes change type"))?;
        match value {
            dto::TableChangesChangeType::Unspecified => {
                Err(invalid("table changes change type must be specified"))
            }
            dto::TableChangesChangeType::AddedFile => Ok(Self::AddedFile),
            dto::TableChangesChangeType::DeletedFile => Ok(Self::DeletedFile),
        }
    }
}

/// Every file-level change a snapshot walk can classify.
///
/// This is the *input* set, which is wider than what this stack can emit. A
/// positional delete inside the window means individual rows of a surviving
/// file changed visibility; reporting that as a whole-file event would be
/// wrong, and reporting it row by row is the IMV contract further down this
/// file, not a Trino table function. So it stops here, stably.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum TableChangesFileChange {
    AddedFile,
    DeletedFile,
    PositionalDelete,
}

impl TableChangesFileChange {
    pub fn try_into_change_type(self) -> Result<TableChangesChangeType, ConnectorError> {
        match self {
            Self::AddedFile => Ok(TableChangesChangeType::AddedFile),
            Self::DeletedFile => Ok(TableChangesChangeType::DeletedFile),
            Self::PositionalDelete => Err(unsupported(
                "iceberg table_changes does not support positional deletes in the requested window",
            )),
        }
    }
}

/// The exact facts one `table_changes` invocation is frozen from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableChangesReadIdentity {
    table_uuid: uuid::Uuid,
    metadata_digest: [u8; 32],
    start_snapshot_id: i64,
    end_snapshot_id: i64,
}

impl TableChangesReadIdentity {
    pub fn try_new(
        table_uuid: uuid::Uuid,
        metadata_digest: [u8; 32],
        start_snapshot_id: i64,
        end_snapshot_id: i64,
    ) -> Result<Self, ConnectorError> {
        if start_snapshot_id == end_snapshot_id {
            return Err(invalid(
                "iceberg table_changes requires two distinct snapshot ids",
            ));
        }
        Ok(Self {
            table_uuid,
            metadata_digest,
            start_snapshot_id,
            end_snapshot_id,
        })
    }

    pub const fn table_uuid(self) -> uuid::Uuid {
        self.table_uuid
    }

    pub const fn metadata_digest(self) -> [u8; 32] {
        self.metadata_digest
    }

    pub const fn start_snapshot_id(self) -> i64 {
        self.start_snapshot_id
    }

    pub const fn end_snapshot_id(self) -> i64 {
        self.end_snapshot_id
    }

    pub(crate) fn to_proto(self) -> dto::TableChangesReadIdentity {
        dto::TableChangesReadIdentity {
            table_uuid: self.table_uuid.as_bytes().to_vec(),
            metadata_digest: self.metadata_digest.to_vec(),
            start_snapshot_id: self.start_snapshot_id,
            end_snapshot_id: self.end_snapshot_id,
        }
    }

    pub(crate) fn from_proto(
        raw: Option<&dto::TableChangesReadIdentity>,
    ) -> Result<Self, ConnectorError> {
        let raw = raw.ok_or_else(|| invalid("iceberg table_changes requires a read identity"))?;
        Self::try_new(
            uuid::Uuid::from_slice(&raw.table_uuid)
                .map_err(|_| invalid("iceberg table_changes table UUID must contain 16 bytes"))?,
            raw.metadata_digest.as_slice().try_into().map_err(|_| {
                invalid("iceberg table_changes metadata digest must contain 32 bytes")
            })?,
            raw.start_snapshot_id,
            raw.end_snapshot_id,
        )
    }
}

#[derive(Clone, Debug)]
pub struct TableChangesFunctionHandleParams {
    pub schema_table_name: SchemaTableName,
    pub table_schema_json: String,
    pub name_mapping_json: Option<String>,
    pub read_identity: TableChangesReadIdentity,
}

/// Trino's `table_changes` table-function handle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableChangesFunctionHandle {
    schema_table_name: SchemaTableName,
    table_schema_json: Arc<str>,
    name_mapping_json: Option<Arc<str>>,
    read_identity: TableChangesReadIdentity,
    scalar_integer_domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    nominal_declarations: crate::schema_mapping::nominal_declaration::NominalSourceDeclarations,
}

impl TableChangesFunctionHandle {
    pub fn try_new(params: TableChangesFunctionHandleParams) -> Result<Self, ConnectorError> {
        let TableChangesFunctionHandleParams {
            schema_table_name,
            table_schema_json,
            name_mapping_json,
            read_identity,
        } = params;

        validate_change_schema(&table_schema_json, name_mapping_json.as_deref())?;

        Ok(Self {
            schema_table_name,
            table_schema_json: Arc::from(table_schema_json.as_str()),
            name_mapping_json: name_mapping_json.map(|value| Arc::from(value.as_str())),
            read_identity,
            scalar_integer_domains: BTreeMap::new(),
            nominal_declarations: BTreeMap::new(),
        })
    }

    pub const fn schema_table_name(&self) -> &SchemaTableName {
        &self.schema_table_name
    }

    pub fn table_schema_json(&self) -> &str {
        &self.table_schema_json
    }

    pub fn name_mapping_json(&self) -> Option<&str> {
        self.name_mapping_json.as_deref()
    }

    pub const fn start_snapshot_id(&self) -> i64 {
        self.read_identity.start_snapshot_id()
    }

    pub const fn end_snapshot_id(&self) -> i64 {
        self.read_identity.end_snapshot_id()
    }

    pub const fn read_identity(&self) -> TableChangesReadIdentity {
        self.read_identity
    }

    pub fn parse_table_schema(&self) -> Result<Schema, ConnectorError> {
        crate::metadata_json::from_str(&self.table_schema_json)
            .map_err(|error| invalid(format!("iceberg table_changes schema is invalid: {error}")))
    }

    pub(crate) fn with_scalar_integer_domains(
        mut self,
        domains: crate::scalar_integer_domain::ScalarIntegerDomains,
    ) -> Result<Self, ConnectorError> {
        if !domains.is_empty()
            && crate::scalar_integer_domain::of_schema(&self.parse_table_schema()?, &domains)?
                != domains
        {
            return Err(invalid(
                "iceberg table_changes integer domain names an absent field",
            ));
        }
        self.scalar_integer_domains = domains;
        Ok(self)
    }

    pub(crate) fn scalar_integer_domains(
        &self,
    ) -> &crate::scalar_integer_domain::ScalarIntegerDomains {
        &self.scalar_integer_domains
    }

    pub(crate) fn with_nominal_declarations(
        mut self,
        declarations: crate::schema_mapping::nominal_declaration::NominalSourceDeclarations,
    ) -> Result<Self, ConnectorError> {
        if !declarations.is_empty() {
            crate::schema_mapping::nominal_declaration::validate_frozen_schema(
                &self.parse_table_schema()?,
                &declarations,
            )?;
        }
        self.nominal_declarations = declarations;
        Ok(self)
    }

    pub(crate) fn nominal_declarations(
        &self,
    ) -> &crate::schema_mapping::nominal_declaration::NominalSourceDeclarations {
        &self.nominal_declarations
    }

    pub fn to_proto(&self) -> dto::TableChangesFunctionHandle {
        dto::TableChangesFunctionHandle {
            schema_table_name: Some(dto::SchemaTableName {
                schema_name: self.schema_table_name.schema_name().to_string(),
                table_name: self.schema_table_name.table_name().to_string(),
            }),
            table_schema_json: self.table_schema_json.to_string(),
            name_mapping_json: self
                .name_mapping_json
                .as_ref()
                .map(|value| value.to_string()),
            read_identity: Some(self.read_identity.to_proto()),
            scalar_integer_domains: self
                .scalar_integer_domains
                .iter()
                .map(|(id, domain)| (*id, domain.name().to_string()))
                .collect(),
            nominal_declarations: self
                .nominal_declarations
                .iter()
                .map(|(id, domain)| (*id, domain.name().to_string()))
                .collect(),
        }
    }

    pub fn from_proto(raw: &dto::TableChangesFunctionHandle) -> Result<Self, ConnectorError> {
        let schema_table_name = raw
            .schema_table_name
            .as_ref()
            .ok_or_else(|| invalid("iceberg table_changes handle requires a schema table name"))?;
        Self::try_new(TableChangesFunctionHandleParams {
            schema_table_name: SchemaTableName::try_new(
                &schema_table_name.schema_name,
                &schema_table_name.table_name,
            )?,
            table_schema_json: raw.table_schema_json.clone(),
            name_mapping_json: raw.name_mapping_json.clone(),
            read_identity: TableChangesReadIdentity::from_proto(raw.read_identity.as_ref())?,
        })?
        .with_scalar_integer_domains(
            raw.scalar_integer_domains
                .iter()
                .map(|(id, name)| {
                    Ok((
                        *id,
                        crate::scalar_integer_domain::ScalarIntegerDomain::parse(name)?,
                    ))
                })
                .collect::<Result<_, ConnectorError>>()?,
        )?
        .with_nominal_declarations(
            raw.nominal_declarations
                .iter()
                .map(|(id, name)| {
                    Ok((
                        *id,
                        crate::schema_mapping::nominal_declaration::NominalSourceDomain::parse(
                            name,
                        )?,
                    ))
                })
                .collect::<Result<_, ConnectorError>>()?,
        )
    }
}

impl ConnectorTableFunctionHandle for TableChangesFunctionHandle {}

/// The exact facts one `table_changes` split carries.
#[derive(Clone, Debug)]
pub struct TableChangesSplitParams {
    pub read_identity: TableChangesReadIdentity,
    pub change_type: TableChangesChangeType,
    pub snapshot_id: i64,
    pub snapshot_timestamp_millis: i64,
    /// The snapshot's zero-based position within the requested window.
    pub change_ordinal: i64,
    pub path: String,
    pub start: i64,
    pub length: i64,
    pub file_size: i64,
    pub file_record_count: i64,
    pub file_format: IcebergFileFormat,
    pub partition_spec_id: i32,
    pub partition_data_json: String,
    pub manifest_schema_json: Arc<str>,
    pub manifest_partition_spec_json: Arc<str>,
    pub decryption_data: Option<ParquetFileDecryptionData>,
    pub split_weight: SplitWeight,
}

/// One byte range of one file that entered or left the table in one snapshot.
#[derive(Clone, Debug)]
pub struct TableChangesSplit {
    read_identity: TableChangesReadIdentity,
    change_type: TableChangesChangeType,
    snapshot_id: i64,
    snapshot_timestamp_millis: i64,
    change_ordinal: i64,
    path: Arc<str>,
    start: i64,
    length: i64,
    file_size: i64,
    file_record_count: i64,
    file_format: IcebergFileFormat,
    partition_spec_id: i32,
    partition_data_json: Arc<str>,
    manifest_schema_json: Arc<str>,
    manifest_partition_spec_json: Arc<str>,
    decryption_data: Option<ParquetFileDecryptionData>,
    split_weight: SplitWeight,
    retained_size_in_bytes: u64,
    retention: Option<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>,
}

impl TableChangesSplit {
    pub fn try_new(params: TableChangesSplitParams) -> Result<Self, ConnectorError> {
        let TableChangesSplitParams {
            read_identity,
            change_type,
            snapshot_id,
            snapshot_timestamp_millis,
            change_ordinal,
            path,
            start,
            length,
            file_size,
            file_record_count,
            file_format,
            partition_spec_id,
            partition_data_json,
            manifest_schema_json,
            manifest_partition_spec_json,
            decryption_data,
            split_weight,
        } = params;

        validate_data_file_range(
            &path,
            start,
            length,
            file_size,
            file_record_count,
            file_format,
            &partition_data_json,
        )?;
        if !(0..=i64::from(i32::MAX)).contains(&change_ordinal) {
            return Err(invalid(
                "iceberg table_changes ordinal must be a nonnegative SQL INTEGER",
            ));
        }
        if snapshot_id == read_identity.start_snapshot_id() {
            return Err(invalid(
                "iceberg table_changes split belongs to the excluded start snapshot",
            ));
        }
        if manifest_schema_json.len() > MAX_JSON_BYTES
            || manifest_partition_spec_json.len() > MAX_JSON_BYTES
        {
            return Err(invalid(
                "iceberg table_changes manifest schema or spec exceeds the byte limit",
            ));
        }

        let mut split = Self {
            read_identity,
            change_type,
            snapshot_id,
            snapshot_timestamp_millis,
            change_ordinal,
            path: Arc::from(path.as_str()),
            start,
            length,
            file_size,
            file_record_count,
            file_format,
            partition_spec_id,
            partition_data_json: Arc::from(partition_data_json.as_str()),
            manifest_schema_json,
            manifest_partition_spec_json,
            decryption_data,
            split_weight,
            retained_size_in_bytes: 0,
            retention: None,
        };
        split.retained_size_in_bytes = (size_of::<Self>()
            + split.path.len()
            + split.partition_data_json.len()
            + split.manifest_schema_json.len()
            + split.manifest_partition_spec_json.len()
            + split
                .decryption_data
                .as_ref()
                .map_or(0, retained_decryption_bytes))
            as u64;
        Ok(split)
    }

    pub const fn read_identity(&self) -> TableChangesReadIdentity {
        self.read_identity
    }

    pub const fn change_type(&self) -> TableChangesChangeType {
        self.change_type
    }

    pub const fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub const fn snapshot_timestamp_millis(&self) -> i64 {
        self.snapshot_timestamp_millis
    }

    pub const fn change_ordinal(&self) -> i64 {
        self.change_ordinal
    }

    pub(super) fn path_arc(&self) -> Arc<str> {
        Arc::clone(&self.path)
    }

    pub(crate) fn with_retention(
        mut self,
        retention: novarocks_connector_api::connector::ConnectorPayloadRetentionGuard,
    ) -> Self {
        self.retention = Some(retention);
        self
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub const fn start(&self) -> i64 {
        self.start
    }

    pub const fn length(&self) -> i64 {
        self.length
    }

    pub const fn file_size(&self) -> i64 {
        self.file_size
    }

    pub const fn file_record_count(&self) -> i64 {
        self.file_record_count
    }

    pub const fn file_format(&self) -> IcebergFileFormat {
        self.file_format
    }

    pub const fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }

    pub fn partition_data_json(&self) -> &str {
        &self.partition_data_json
    }

    pub fn manifest_schema_json(&self) -> &str {
        &self.manifest_schema_json
    }

    pub fn manifest_partition_spec_json(&self) -> &str {
        &self.manifest_partition_spec_json
    }

    pub const fn decryption_data(&self) -> Option<&ParquetFileDecryptionData> {
        self.decryption_data.as_ref()
    }

    pub fn to_proto(&self) -> dto::TableChangesSplit {
        dto::TableChangesSplit {
            change_type: self.change_type.to_proto() as i32,
            snapshot_id: self.snapshot_id,
            snapshot_timestamp_millis: self.snapshot_timestamp_millis,
            change_ordinal: self.change_ordinal,
            path: self.path.to_string(),
            start: self.start,
            length: self.length,
            file_size: self.file_size,
            file_record_count: self.file_record_count,
            file_format: file_format_to_proto(self.file_format),
            partition_spec_id: self.partition_spec_id,
            partition_data_json: self.partition_data_json.to_string(),
            decryption_data: self.decryption_data.as_ref().map(decryption_to_proto),
            read_identity: Some(self.read_identity.to_proto()),
            manifest_schema_json: self.manifest_schema_json.to_string(),
            manifest_partition_spec_json: self.manifest_partition_spec_json.to_string(),
        }
    }

    pub fn from_proto(
        raw: &dto::TableChangesSplit,
        split_weight: SplitWeight,
    ) -> Result<Self, ConnectorError> {
        Self::try_new(TableChangesSplitParams {
            read_identity: TableChangesReadIdentity::from_proto(raw.read_identity.as_ref())?,
            change_type: TableChangesChangeType::from_proto(raw.change_type)?,
            snapshot_id: raw.snapshot_id,
            snapshot_timestamp_millis: raw.snapshot_timestamp_millis,
            change_ordinal: raw.change_ordinal,
            path: raw.path.clone(),
            start: raw.start,
            length: raw.length,
            file_size: raw.file_size,
            file_record_count: raw.file_record_count,
            file_format: file_format_from_proto(raw.file_format)?,
            partition_spec_id: raw.partition_spec_id,
            partition_data_json: raw.partition_data_json.clone(),
            manifest_schema_json: Arc::from(raw.manifest_schema_json.as_str()),
            manifest_partition_spec_json: Arc::from(raw.manifest_partition_spec_json.as_str()),
            decryption_data: raw
                .decryption_data
                .as_ref()
                .map(decryption_from_proto)
                .transpose()?,
            split_weight,
        })
    }
}

impl ConnectorSplit for TableChangesSplit {
    fn is_remotely_accessible(&self) -> bool {
        true
    }

    fn addresses(&self) -> &[HostAddress] {
        &[]
    }

    fn affinity_key(&self) -> Option<&str> {
        None
    }

    fn split_weight(&self) -> SplitWeight {
        self.split_weight
    }

    fn retained_size_in_bytes(&self) -> u64 {
        self.retained_size_in_bytes
    }
}

// ---------------------------------------------------------------------------
// NovaRocks IMV change window
// ---------------------------------------------------------------------------

/// The exact facts one IMV change window is frozen from.
#[derive(Clone, Debug)]
pub struct IcebergChangeWindowHandleParams {
    pub schema_table_name: SchemaTableName,
    pub table_schema_json: String,
    /// Ordered output columns of the base relation. `__change_op` is not one
    /// of them: it is derived from the split variant, not projected.
    pub columns: Vec<IcebergColumnHandle>,
    pub name_mapping_json: Option<String>,
    pub from_snapshot_id_exclusive: i64,
    pub to_snapshot_id_inclusive: i64,
    pub from_read_domain: Arc<crate::delete_semantics::ReadDomain>,
    pub to_read_domain: Arc<crate::delete_semantics::ReadDomain>,
    /// Every partition spec a split of this window may name. A window spans
    /// two snapshots, so files written under different specs appear on both
    /// sides of the difference and each must decode without resolving the
    /// relation through the catalog again.
    pub partition_spec_jsons: BTreeMap<i32, String>,
}

/// One net row difference between two pinned Iceberg snapshots.
///
/// This is deliberately *not* a table function. A table function is named in
/// SQL, invoked with user arguments, and free to define its own output shape;
/// an IMV refresh is none of those. Modelling it as one would put a refresh
/// contract behind a SQL surface that users could call with endpoints the
/// refresh never proved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergChangeWindowHandle {
    schema_table_name: SchemaTableName,
    table_schema_json: Arc<str>,
    aggregate_state_owner: Option<uuid::Uuid>,
    columns: Vec<IcebergColumnHandle>,
    name_mapping_json: Option<Arc<str>>,
    from_snapshot_id_exclusive: i64,
    to_snapshot_id_inclusive: i64,
    from_read_domain: Arc<crate::delete_semantics::ReadDomain>,
    to_read_domain: Arc<crate::delete_semantics::ReadDomain>,
    partition_spec_jsons: BTreeMap<i32, String>,
    nominal_declarations: crate::schema_mapping::nominal_declaration::NominalSourceDeclarations,
}

impl IcebergChangeWindowHandle {
    pub fn try_new(params: IcebergChangeWindowHandleParams) -> Result<Self, ConnectorError> {
        let IcebergChangeWindowHandleParams {
            schema_table_name,
            table_schema_json,
            columns,
            name_mapping_json,
            from_snapshot_id_exclusive,
            to_snapshot_id_inclusive,
            from_read_domain,
            to_read_domain,
            partition_spec_jsons,
        } = params;

        validate_change_columns(&table_schema_json, &columns, name_mapping_json.as_deref())?;
        let schema: Schema = crate::metadata_json::from_str(&table_schema_json)
            .map_err(|error| invalid(error.to_string()))?;
        for (snapshot, domain) in [
            (from_snapshot_id_exclusive, &from_read_domain),
            (to_snapshot_id_inclusive, &to_read_domain),
        ] {
            let endpoint = domain.endpoint();
            if endpoint.snapshot_id() != snapshot
                || endpoint
                    .schema()
                    .map_err(|error| invalid(error.to_string()))?
                    != schema
                || endpoint.partition_spec_jsons().len() != partition_spec_jsons.len()
            {
                return Err(invalid(
                    "iceberg change-window domain differs from its pinned endpoint",
                ));
            }
            for (spec_id, json) in &partition_spec_jsons {
                let expected = endpoint
                    .partition_spec_jsons()
                    .get(spec_id)
                    .ok_or_else(|| {
                        invalid("iceberg change-window domain omits a partition spec")
                    })?;
                let expected: serde_json::Value = crate::metadata_json::from_str(expected)
                    .map_err(|error| invalid(error.to_string()))?;
                let received: serde_json::Value = crate::metadata_json::from_str(json)
                    .map_err(|error| invalid(error.to_string()))?;
                if expected != received {
                    return Err(invalid(
                        "iceberg change-window domain partition spec differs",
                    ));
                }
            }
        }
        if from_read_domain.endpoint().table_uuid() != to_read_domain.endpoint().table_uuid() {
            return Err(invalid(
                "iceberg change-window endpoints belong to different tables",
            ));
        }
        Ok(Self {
            schema_table_name,
            table_schema_json: Arc::from(table_schema_json.as_str()),
            aggregate_state_owner: None,
            columns,
            name_mapping_json: name_mapping_json.map(|value| Arc::from(value.as_str())),
            from_snapshot_id_exclusive,
            to_snapshot_id_inclusive,
            from_read_domain,
            to_read_domain,
            partition_spec_jsons,
            nominal_declarations: BTreeMap::new(),
        })
    }

    /// The partition spec a split names, by spec id.
    pub const fn partition_spec_jsons(&self) -> &BTreeMap<i32, String> {
        &self.partition_spec_jsons
    }

    pub(crate) fn with_nominal_declarations(
        mut self,
        declarations: crate::schema_mapping::nominal_declaration::NominalSourceDeclarations,
    ) -> Result<Self, ConnectorError> {
        crate::schema_mapping::nominal_declaration::validate_frozen_schema(
            &self.parse_table_schema()?,
            &declarations,
        )?;
        self.nominal_declarations = declarations;
        Ok(self)
    }

    pub(crate) fn nominal_declarations(
        &self,
    ) -> &crate::schema_mapping::nominal_declaration::NominalSourceDeclarations {
        &self.nominal_declarations
    }

    pub const fn schema_table_name(&self) -> &SchemaTableName {
        &self.schema_table_name
    }

    pub fn table_schema_json(&self) -> &str {
        &self.table_schema_json
    }

    pub fn columns(&self) -> &[IcebergColumnHandle] {
        &self.columns
    }

    pub fn name_mapping_json(&self) -> Option<&str> {
        self.name_mapping_json.as_deref()
    }

    pub const fn from_snapshot_id_exclusive(&self) -> i64 {
        self.from_snapshot_id_exclusive
    }

    pub const fn to_snapshot_id_inclusive(&self) -> i64 {
        self.to_snapshot_id_inclusive
    }

    pub fn from_read_domain(&self) -> &Arc<crate::delete_semantics::ReadDomain> {
        &self.from_read_domain
    }

    pub fn to_read_domain(&self) -> &Arc<crate::delete_semantics::ReadDomain> {
        &self.to_read_domain
    }

    pub fn parse_table_schema(&self) -> Result<Schema, ConnectorError> {
        crate::metadata_json::from_str::<Schema>(&self.table_schema_json)
            .map_err(|error| invalid(format!("iceberg table schema json is invalid: {error}")))
    }

    /// The partition spec one of this window's splits names.
    ///
    /// A window spans two snapshots, so files written under different specs
    /// appear on both sides of the difference. Every spec travels on the
    /// handle for that reason, and a split naming one the handle does not
    /// carry is a typed rejection rather than a guess about how the relation
    /// is partitioned.
    pub fn parse_partition_spec(&self, spec_id: i32) -> Result<PartitionSpec, ConnectorError> {
        let spec_json = self.partition_spec_jsons.get(&spec_id).ok_or_else(|| {
            invalid(format!(
                "iceberg partition spec id {spec_id} is not carried by this change window"
            ))
        })?;
        if spec_json.is_empty() || spec_json.len() > MAX_JSON_BYTES {
            return Err(invalid(
                "iceberg partition spec json must be non-empty and bounded",
            ));
        }
        let spec: PartitionSpec = crate::metadata_json::from_str(spec_json)
            .map_err(|error| invalid(format!("iceberg partition spec json is invalid: {error}")))?;
        if spec.spec_id() != spec_id {
            return Err(invalid(format!(
                "iceberg partition spec json declares spec id {} under key {spec_id}",
                spec.spec_id()
            )));
        }
        Ok(spec)
    }

    pub(crate) const fn aggregate_state_owner(&self) -> Option<uuid::Uuid> {
        self.aggregate_state_owner
    }

    pub(crate) fn with_aggregate_state_owner(
        mut self,
        owner: Option<uuid::Uuid>,
    ) -> Result<Self, ConnectorError> {
        if owner == Some(self.to_read_domain.endpoint().table_uuid()) {
            return Err(invalid(
                "Iceberg aggregate state change read has invalid ownership",
            ));
        }
        self.aggregate_state_owner = owner;
        Ok(self)
    }

    pub fn to_proto(&self) -> dto::IcebergChangeWindowHandle {
        dto::IcebergChangeWindowHandle {
            aggregate_state_owner_uuid: self.aggregate_state_owner.map(|owner| owner.to_string()),
            schema_table_name: Some(dto::SchemaTableName {
                schema_name: self.schema_table_name.schema_name().to_string(),
                table_name: self.schema_table_name.table_name().to_string(),
            }),
            table_schema_json: self.table_schema_json.to_string(),
            columns: self
                .columns
                .iter()
                .map(IcebergColumnHandle::to_proto)
                .collect(),
            name_mapping_json: self
                .name_mapping_json
                .as_ref()
                .map(|value| value.to_string()),
            from_snapshot_id_exclusive: self.from_snapshot_id_exclusive,
            to_snapshot_id_inclusive: self.to_snapshot_id_inclusive,
            from_read_domain: Some(super::split::encode_read_domain(&self.from_read_domain)),
            to_read_domain: Some(super::split::encode_read_domain(&self.to_read_domain)),
            partition_spec_jsons: self.partition_spec_jsons.clone(),
            nominal_declarations: self
                .nominal_declarations
                .iter()
                .map(|(id, domain)| (*id, domain.name().to_string()))
                .collect(),
        }
    }

    pub fn from_proto(raw: &dto::IcebergChangeWindowHandle) -> Result<Self, ConnectorError> {
        let schema_table_name = raw
            .schema_table_name
            .as_ref()
            .ok_or_else(|| invalid("iceberg change window handle requires a schema table name"))?;
        Self::try_new(IcebergChangeWindowHandleParams {
            schema_table_name: SchemaTableName::try_new(
                &schema_table_name.schema_name,
                &schema_table_name.table_name,
            )?,
            table_schema_json: raw.table_schema_json.clone(),
            columns: decode_columns(&raw.columns)?,
            name_mapping_json: raw.name_mapping_json.clone(),
            from_snapshot_id_exclusive: raw.from_snapshot_id_exclusive,
            to_snapshot_id_inclusive: raw.to_snapshot_id_inclusive,
            from_read_domain: super::split::decode_read_domain(
                raw.from_read_domain.as_ref().ok_or_else(|| {
                    invalid("iceberg change-window handle requires its From domain")
                })?,
            )?,
            to_read_domain: super::split::decode_read_domain(
                raw.to_read_domain.as_ref().ok_or_else(|| {
                    invalid("iceberg change-window handle requires its To domain")
                })?,
            )?,
            partition_spec_jsons: raw.partition_spec_jsons.clone(),
        })?
        .with_aggregate_state_owner(
            raw.aggregate_state_owner_uuid
                .as_deref()
                .map(crate::document_storage::keyed::aggregate_state::parse_read_storage_owner)
                .transpose()?,
        )?
        .with_nominal_declarations(
            raw.nominal_declarations
                .iter()
                .map(|(id, value)| {
                    Ok((
                        *id,
                        crate::schema_mapping::nominal_declaration::NominalSourceDomain::parse(
                            value,
                        )?,
                    ))
                })
                .collect::<Result<_, ConnectorError>>()?,
        )
    }
}

/// Which side of the endpoint difference a split contributes to.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum IcebergChangeSide {
    /// `Visible(to) - Visible(from)`, emitted with `__change_op = +1`.
    Forward,
    /// `Visible(from) - Visible(to)`, emitted with `__change_op = -1`.
    Reverse,
}

/// Rows that are visible at the upper endpoint and were not visible at the
/// lower one.
///
/// The split's own delete closure is the *upper endpoint's* closure, so what
/// the reader emits is exactly the file's rows that survive at `to`.
#[derive(Clone, Debug)]
pub struct IcebergAddedRows {
    data: IcebergSplit,
    restricted_row_ids: Vec<i64>,
}

impl IcebergAddedRows {
    pub fn try_new(
        data: IcebergSplit,
        restricted_row_ids: Vec<i64>,
    ) -> Result<Self, ConnectorError> {
        if restricted_row_ids.len() > MAX_RESTRICTED_ROW_IDS {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "iceberg change-window restricted row id count exceeds the hard limit",
            ));
        }
        // A restriction is a set. Repeating or unordering it would let one row
        // be emitted twice, which is exactly the double counting this contract
        // exists to prevent.
        if restricted_row_ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(invalid(
                "iceberg change-window restricted row ids must be strictly increasing",
            ));
        }
        if restricted_row_ids.iter().any(|row_id| *row_id < 0) {
            return Err(invalid(
                "iceberg change-window restricted row ids must be nonnegative",
            ));
        }
        Ok(Self {
            data,
            restricted_row_ids,
        })
    }

    pub const fn data(&self) -> &IcebergSplit {
        &self.data
    }

    pub fn restricted_row_ids(&self) -> &[i64] {
        &self.restricted_row_ids
    }
}

/// The complete endpoint delete closures of a surviving immutable data file.
///
/// The reader evaluates both closures once and emits rows visible only at From.
/// Artifact replacement and overlapping delete kinds never create separate row owners.
#[derive(Clone, Debug)]
pub struct IcebergVisibilityDifferenceRows {
    data: IcebergSplit,
    from_deletes: Arc<[IcebergDeleteFile]>,
    to_deletes: Arc<[IcebergDeleteFile]>,
}

impl IcebergVisibilityDifferenceRows {
    pub fn try_new(
        data: IcebergSplit,
        from_deletes: Vec<IcebergDeleteFile>,
        to_deletes: Vec<IcebergDeleteFile>,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_shared(data, from_deletes.into(), to_deletes.into())
    }

    pub(crate) fn try_new_shared(
        data: IcebergSplit,
        from_deletes: Arc<[IcebergDeleteFile]>,
        to_deletes: Arc<[IcebergDeleteFile]>,
    ) -> Result<Self, ConnectorError> {
        bounded_deletes(&from_deletes)?;
        bounded_deletes(&to_deletes)?;
        let mut same = data.deletes().len() == to_deletes.len();
        for (actual, expected) in data.deletes().iter().zip(to_deletes.iter()) {
            same &= actual?.as_ref() == expected;
        }
        if !same {
            return Err(invalid(
                "iceberg visibility difference must carry the complete To closure in its data split",
            ));
        }
        Ok(Self {
            data,
            from_deletes,
            to_deletes,
        })
    }
    pub const fn data(&self) -> &IcebergSplit {
        &self.data
    }
    pub fn from_deletes(&self) -> &[IcebergDeleteFile] {
        &self.from_deletes
    }
    pub fn to_deletes(&self) -> &[IcebergDeleteFile] {
        &self.to_deletes
    }
    pub(super) fn shared_from_deletes(&self) -> Arc<[IcebergDeleteFile]> {
        Arc::clone(&self.from_deletes)
    }
    pub(super) fn shared_to_deletes(&self) -> Arc<[IcebergDeleteFile]> {
        Arc::clone(&self.to_deletes)
    }
}

/// A removed file reads its complete From exclusion closure.
#[derive(Clone, Debug)]
pub struct IcebergDeletedDataFileRows {
    data: IcebergSplit,
}
impl IcebergDeletedDataFileRows {
    pub fn try_new(data: IcebergSplit) -> Result<Self, ConnectorError> {
        Ok(Self { data })
    }
    pub const fn data(&self) -> &IcebergSplit {
        &self.data
    }
}

/// One unit of a change window's output. The variant, not a carried field,
/// decides the row's sign.
#[derive(Clone, Debug)]
pub enum IcebergChangeSplit {
    AddedRows(IcebergAddedRows),
    VisibilityDifference(IcebergVisibilityDifferenceRows),
    DeletedDataFileRows(IcebergDeletedDataFileRows),
}

impl IcebergChangeSplit {
    pub const fn data(&self) -> &IcebergSplit {
        match self {
            Self::AddedRows(rows) => rows.data(),
            Self::VisibilityDifference(rows) => rows.data(),
            Self::DeletedDataFileRows(rows) => rows.data(),
        }
    }
    pub const fn side(&self) -> IcebergChangeSide {
        match self {
            Self::AddedRows(_) => IcebergChangeSide::Forward,
            Self::VisibilityDifference(_) | Self::DeletedDataFileRows(_) => {
                IcebergChangeSide::Reverse
            }
        }
    }
    pub const fn change_op(&self) -> i8 {
        match self.side() {
            IcebergChangeSide::Forward => 1,
            IcebergChangeSide::Reverse => -1,
        }
    }
    pub(super) const fn variant(&self) -> ChangeVariant {
        match self {
            Self::AddedRows(_) => ChangeVariant::AddedRows,
            Self::VisibilityDifference(_) => ChangeVariant::VisibilityDifference,
            Self::DeletedDataFileRows(_) => ChangeVariant::DeletedDataFileRows,
        }
    }
    pub fn to_proto(&self) -> Result<dto::IcebergChangeSplit, ConnectorError> {
        use dto::iceberg_change_split::Rows;
        let rows = match self {
            Self::AddedRows(rows) => Rows::AddedRows(dto::IcebergAddedRows {
                data: Some(rows.data().to_proto()?),
                restricted_row_ids: rows.restricted_row_ids().to_vec(),
            }),
            Self::VisibilityDifference(rows) => {
                Rows::VisibilityDifference(dto::IcebergVisibilityDifference {
                    data: Some(rows.data().to_proto()?),
                    from_deletes: encode_deletes(rows.from_deletes()),
                    to_deletes: encode_deletes(rows.to_deletes()),
                })
            }
            Self::DeletedDataFileRows(rows) => {
                Rows::DeletedDataFileRows(dto::IcebergDeletedDataFileRows {
                    data: Some(rows.data().to_proto()?),
                })
            }
        };
        Ok(dto::IcebergChangeSplit { rows: Some(rows) })
    }
    pub fn from_proto(
        raw: &dto::IcebergChangeSplit,
        split_weight: SplitWeight,
        affinity_key: Option<String>,
    ) -> Result<Self, ConnectorError> {
        use dto::iceberg_change_split::Rows;
        match raw
            .rows
            .as_ref()
            .ok_or_else(|| invalid("iceberg change split variant must be present"))?
        {
            Rows::AddedRows(rows) => Ok(Self::AddedRows(IcebergAddedRows::try_new(
                decode_data_split(rows.data.as_ref(), split_weight, affinity_key)?,
                rows.restricted_row_ids.clone(),
            )?)),
            Rows::VisibilityDifference(rows) => Ok(Self::VisibilityDifference(
                IcebergVisibilityDifferenceRows::try_new(
                    decode_data_split(rows.data.as_ref(), split_weight, affinity_key)?,
                    decode_deletes(&rows.from_deletes)?,
                    decode_deletes(&rows.to_deletes)?,
                )?,
            )),
            Rows::DeletedDataFileRows(rows) => Ok(Self::DeletedDataFileRows(
                IcebergDeletedDataFileRows::try_new(decode_data_split(
                    rows.data.as_ref(),
                    split_weight,
                    affinity_key,
                )?)?,
            )),
        }
    }
}

impl ConnectorSplit for IcebergChangeSplit {
    fn is_remotely_accessible(&self) -> bool {
        true
    }

    fn addresses(&self) -> &[HostAddress] {
        &[]
    }

    fn affinity_key(&self) -> Option<&str> {
        ConnectorSplit::affinity_key(self.data())
    }

    fn split_weight(&self) -> SplitWeight {
        ConnectorSplit::split_weight(self.data())
    }

    fn retained_size_in_bytes(&self) -> u64 {
        let inner = ConnectorSplit::retained_size_in_bytes(self.data());
        let deletes = match self {
            Self::AddedRows(rows) => size_of_val(rows.restricted_row_ids()) as u64,
            Self::VisibilityDifference(rows) => {
                retained_deletes(rows.from_deletes()) + retained_deletes(rows.to_deletes())
            }
            Self::DeletedDataFileRows(_) => 0,
        };
        size_of::<Self>() as u64 + inner + deletes
    }
}

/// One handle plus the complete, proven-disjoint split set for its window.
#[derive(Clone, Debug)]
pub struct IcebergChangeWindowPlan {
    handle: IcebergChangeWindowHandle,
    splits: Vec<IcebergChangeSplit>,
}

impl IcebergChangeWindowPlan {
    /// Validate the split set for one exact change-window handle.
    ///
    /// The split set is checked as a whole because disjointness is a property
    /// of the set, not of any one split: per data file the byte ranges of one
    /// variant must tile the file exactly, and the variants that may coexist
    /// are exactly the ones the endpoint difference allows.
    pub fn try_plan(
        handle: IcebergChangeWindowHandle,
        splits: Vec<IcebergChangeSplit>,
    ) -> Result<Self, ConnectorError> {
        for split in &splits {
            let expected = match split {
                IcebergChangeSplit::DeletedDataFileRows(_) => handle.from_read_domain(),
                IcebergChangeSplit::AddedRows(_) | IcebergChangeSplit::VisibilityDifference(_) => {
                    handle.to_read_domain()
                }
            };
            if split.data().read_domain() != expected {
                return Err(invalid(
                    "iceberg change split is bound to the wrong endpoint read domain",
                ));
            }
        }
        validate_disjoint_splits(&splits)?;
        Ok(Self { handle, splits })
    }

    pub const fn handle(&self) -> &IcebergChangeWindowHandle {
        &self.handle
    }

    pub fn splits(&self) -> &[IcebergChangeSplit] {
        &self.splits
    }

    pub fn into_splits(self) -> Vec<IcebergChangeSplit> {
        self.splits
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum ChangeVariant {
    AddedRows,
    VisibilityDifference,
    DeletedDataFileRows,
}
impl ChangeVariant {
    const fn name(self) -> &'static str {
        match self {
            Self::AddedRows => "added rows",
            Self::VisibilityDifference => "visibility difference",
            Self::DeletedDataFileRows => "deleted data file rows",
        }
    }
}
#[derive(Default)]
struct FileVariants {
    file_size: Option<i64>,
    ranges: BTreeMap<ChangeVariant, Vec<(i64, i64)>>,
}
fn validate_disjoint_splits(splits: &[IcebergChangeSplit]) -> Result<(), ConnectorError> {
    let mut by_path: BTreeMap<&str, FileVariants> = BTreeMap::new();
    for split in splits {
        let data = split.data();
        let entry = by_path.entry(data.path()).or_default();
        if entry.file_size.is_some_and(|size| size != data.file_size()) {
            return Err(corrupt(format!(
                "iceberg change-window splits of {} disagree about the file size",
                data.path()
            )));
        }
        entry.file_size = Some(data.file_size());
        entry
            .ranges
            .entry(split.variant())
            .or_default()
            .push((data.start(), data.length()));
    }
    for (path, entry) in by_path {
        if entry.ranges.len() != 1 {
            return Err(corrupt(format!(
                "iceberg data file {path} has multiple change-window row owners"
            )));
        }
        let file_size = entry
            .file_size
            .ok_or_else(|| corrupt("iceberg change split has no file size"))?;
        for (variant, ranges) in entry.ranges {
            validate_tiling(path, variant.name(), &ranges, file_size)?;
        }
    }
    Ok(())
}

/// Byte ranges of one variant must cover the file's planned scan region
/// exactly once.
///
/// A gap silently drops rows the difference owns; an overlap emits them twice.
/// Both are indistinguishable from a correct answer downstream, so they are
/// rejected here rather than surfaced as a wrong materialized view. The first
/// range need not start at byte zero: manifest split offsets identify row-group
/// boundaries, and a Parquet file commonly starts its first row group after
/// the file header.
fn validate_tiling(
    path: &str,
    variant: &'static str,
    ranges: &[(i64, i64)],
    file_size: i64,
) -> Result<(), ConnectorError> {
    let mut sorted = ranges.to_vec();
    sorted.sort_unstable();
    let mut cursor = sorted.first().map_or(0_i64, |(start, _)| *start);
    for (start, length) in sorted {
        if start != cursor {
            return Err(corrupt(format!(
                "iceberg change-window {variant} of {path} leave a gap or overlap at byte {start}"
            )));
        }
        cursor = start.checked_add(length).ok_or_else(|| {
            corrupt(format!(
                "iceberg change-window {variant} of {path} overflow"
            ))
        })?;
    }
    if cursor != file_size {
        return Err(corrupt(format!(
            "iceberg change-window {variant} of {path} cover {cursor} of {file_size} bytes"
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Shared validation
// ---------------------------------------------------------------------------

fn validate_change_columns(
    table_schema_json: &str,
    columns: &[IcebergColumnHandle],
    name_mapping_json: Option<&str>,
) -> Result<(), ConnectorError> {
    validate_change_schema(table_schema_json, name_mapping_json)?;
    if columns.is_empty() {
        return Err(invalid(
            "an iceberg change relation requires at least one output column",
        ));
    }
    if columns.len() > MAX_SCAN_ASSIGNMENTS {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "iceberg change relation column count exceeds the hard limit",
        ));
    }
    // Ordered output columns are a sequence, but the same column twice would
    // bind one physical field to two outputs with no way to tell them apart.
    let mut seen = std::collections::BTreeSet::new();
    for column in columns {
        if column.table_changes_role().is_some() {
            return Err(invalid(
                "iceberg net change window cannot contain table_changes event columns",
            ));
        }
        if !seen.insert(column.clone()) {
            return Err(invalid(
                "iceberg change relation output columns must be unique",
            ));
        }
    }
    Ok(())
}

fn validate_change_schema(
    table_schema_json: &str,
    name_mapping_json: Option<&str>,
) -> Result<(), ConnectorError> {
    if table_schema_json.is_empty() || table_schema_json.len() > MAX_JSON_BYTES {
        return Err(invalid(
            "iceberg table schema json must be non-empty and bounded",
        ));
    }
    crate::metadata_json::from_str::<Schema>(table_schema_json)
        .map_err(|error| invalid(format!("iceberg table schema json is invalid: {error}")))?;
    if let Some(name_mapping_json) = name_mapping_json {
        validate_name_mapping_carrier(name_mapping_json)?;
    }
    Ok(())
}

fn validate_data_file_range(
    path: &str,
    start: i64,
    length: i64,
    file_size: i64,
    file_record_count: i64,
    file_format: IcebergFileFormat,
    partition_data_json: &str,
) -> Result<(), ConnectorError> {
    validate_data_file_path(path)?;
    if file_format == IcebergFileFormat::Puffin {
        return Err(invalid(
            "an iceberg data file is never in the puffin delete-artifact format",
        ));
    }
    if start < 0 || length < 0 || file_size < 0 || file_record_count < 0 {
        return Err(invalid(
            "iceberg change split offsets, lengths, and counts must be nonnegative",
        ));
    }
    let end = start
        .checked_add(length)
        .ok_or_else(|| invalid("iceberg change split byte range overflows"))?;
    if end > file_size {
        return Err(invalid(
            "iceberg change split byte range exceeds its file size",
        ));
    }
    if partition_data_json.is_empty() || partition_data_json.len() > MAX_JSON_BYTES {
        return Err(invalid(
            "iceberg change split partition data json must be non-empty and bounded",
        ));
    }
    Ok(())
}

fn bounded_deletes(deletes: &[IcebergDeleteFile]) -> Result<(), ConnectorError> {
    if deletes.len() > MAX_DELETES_PER_SPLIT {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "iceberg change split delete count exceeds the hard limit",
        ));
    }
    Ok(())
}

fn retained_deletes(deletes: &[IcebergDeleteFile]) -> u64 {
    deletes
        .iter()
        .map(|delete| {
            (size_of::<IcebergDeleteFile>()
                + delete.path().len()
                + size_of_val(delete.equality_field_ids())
                + delete
                    .decryption_data()
                    .map_or(0, retained_decryption_bytes)) as u64
        })
        .sum()
}

/// Encryption material is only ever measured, never rendered: `Debug` on
/// [`ParquetFileDecryptionData`] redacts it, and this stack rejects it anyway.
fn retained_decryption_bytes(decryption_data: &ParquetFileDecryptionData) -> usize {
    decryption_data.key_metadata().len() + decryption_data.aad_prefix().len()
}

fn decryption_to_proto(
    decryption_data: &ParquetFileDecryptionData,
) -> dto::ParquetFileDecryptionData {
    dto::ParquetFileDecryptionData {
        key_metadata: decryption_data.key_metadata().to_vec(),
        aad_prefix: decryption_data.aad_prefix().to_vec(),
    }
}

fn decryption_from_proto(
    raw: &dto::ParquetFileDecryptionData,
) -> Result<ParquetFileDecryptionData, ConnectorError> {
    ParquetFileDecryptionData::try_new(raw.key_metadata.clone(), raw.aad_prefix.clone())
}

/// The data-file format of a `table_changes` split.
///
/// Puffin is absent on purpose: it names a delete artifact, and a
/// `table_changes` split always names a data file.
fn file_format_to_proto(format: IcebergFileFormat) -> i32 {
    let value = match format {
        IcebergFileFormat::Orc => dto::IcebergFileFormat::Orc,
        IcebergFileFormat::Parquet => dto::IcebergFileFormat::Parquet,
        IcebergFileFormat::Avro => dto::IcebergFileFormat::Avro,
        IcebergFileFormat::Puffin => dto::IcebergFileFormat::Puffin,
    };
    value as i32
}

fn file_format_from_proto(raw: i32) -> Result<IcebergFileFormat, ConnectorError> {
    let value = dto::IcebergFileFormat::try_from(raw)
        .map_err(|_| invalid("unknown iceberg file format"))?;
    match value {
        dto::IcebergFileFormat::Unspecified => {
            Err(invalid("iceberg file format must be specified"))
        }
        dto::IcebergFileFormat::Orc => Ok(IcebergFileFormat::Orc),
        dto::IcebergFileFormat::Parquet => Ok(IcebergFileFormat::Parquet),
        dto::IcebergFileFormat::Avro => Ok(IcebergFileFormat::Avro),
        dto::IcebergFileFormat::Puffin => Ok(IcebergFileFormat::Puffin),
    }
}

fn encode_deletes(deletes: &[IcebergDeleteFile]) -> Vec<dto::IcebergDeleteFile> {
    deletes.iter().map(IcebergDeleteFile::to_proto).collect()
}

fn decode_deletes(
    raw: &[dto::IcebergDeleteFile],
) -> Result<Vec<IcebergDeleteFile>, ConnectorError> {
    raw.iter().map(IcebergDeleteFile::from_proto).collect()
}

fn decode_columns(
    raw: &[dto::IcebergColumnHandle],
) -> Result<Vec<IcebergColumnHandle>, ConnectorError> {
    raw.iter().map(IcebergColumnHandle::from_proto).collect()
}

fn decode_data_split(
    raw: Option<&dto::IcebergSplit>,
    split_weight: SplitWeight,
    affinity_key: Option<String>,
) -> Result<IcebergSplit, ConnectorError> {
    let raw = raw.ok_or_else(|| invalid("iceberg change split requires a data split"))?;
    IcebergSplit::from_proto(raw, split_weight, affinity_key)
}

#[cfg(test)]
mod tests {
    use novarocks_connector_types::TupleDomain;

    use super::super::split::{IcebergSplitParams, tests::position_delete};
    use super::super::table_handle::tests::partitioned_schema;
    use super::*;

    fn column(field_id: i32) -> IcebergColumnHandle {
        IcebergColumnHandle::base_column_of(&partitioned_schema(), field_id).expect("column")
    }

    fn domain(snapshot: i64) -> Arc<crate::delete_semantics::ReadDomain> {
        crate::delete_semantics::test_read_domain(
            &partitioned_schema(),
            &[PartitionSpec::unpartition_spec()],
            snapshot,
        )
    }
    fn data_split(
        path: &str,
        start: i64,
        length: i64,
        file_size: i64,
        snapshot: i64,
        deletes: Vec<IcebergDeleteFile>,
    ) -> IcebergSplit {
        IcebergSplit::try_new(IcebergSplitParams {
            read_domain: domain(snapshot),
            path: path.into(),
            start,
            length,
            file_size,
            file_record_count: 100,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json: r#"{"version":1,"values":[]}"#.into(),
            deletes: deletes.into(),
            file_statistics_domain: TupleDomain::all(),
            data_sequence_number: Some(4),
            file_first_row_id: Some(1000),
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
            affinity_key: Some(path.into()),
        })
        .expect("data split")
    }
    fn change_window_handle() -> IcebergChangeWindowHandle {
        IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            table_schema_json: serde_json::to_string(&partitioned_schema()).unwrap(),
            columns: vec![column(1), column(2)],
            name_mapping_json: None,
            from_snapshot_id_exclusive: 10,
            to_snapshot_id_inclusive: 20,
            from_read_domain: domain(10),
            to_read_domain: domain(20),
            partition_spec_jsons: BTreeMap::from([(
                0,
                serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap(),
            )]),
        })
        .unwrap()
    }
    fn added(path: &str) -> IcebergChangeSplit {
        IcebergChangeSplit::AddedRows(
            IcebergAddedRows::try_new(data_split(path, 0, 100, 100, 20, vec![]), vec![]).unwrap(),
        )
    }
    fn removed(path: &str, start: i64, length: i64) -> IcebergChangeSplit {
        IcebergChangeSplit::DeletedDataFileRows(
            IcebergDeletedDataFileRows::try_new(data_split(path, start, length, 100, 10, vec![]))
                .unwrap(),
        )
    }
    fn difference(path: &str) -> IcebergChangeSplit {
        let before = vec![position_delete("old.parquet")];
        let after = vec![position_delete("replacement.parquet")];
        IcebergChangeSplit::VisibilityDifference(
            IcebergVisibilityDifferenceRows::try_new(
                data_split(path, 0, 100, 100, 20, after.clone()),
                before,
                after,
            )
            .unwrap(),
        )
    }
    fn plan(splits: Vec<IcebergChangeSplit>) -> Result<IcebergChangeWindowPlan, ConnectorError> {
        IcebergChangeWindowPlan::try_plan(change_window_handle(), splits)
    }
    #[test]
    fn complete_endpoint_variants_round_trip_with_derived_signs() {
        for split in [added("a"), removed("b", 0, 100), difference("c")] {
            let raw = split.to_proto().unwrap();
            let decoded =
                IcebergChangeSplit::from_proto(&raw, SplitWeight::STANDARD, None).unwrap();
            assert_eq!(decoded.to_proto().unwrap(), raw);
            assert_eq!(decoded.change_op(), split.change_op());
            assert_eq!(
                split.change_op(),
                if matches!(split, IcebergChangeSplit::AddedRows(_)) {
                    1
                } else {
                    -1
                }
            );
        }
        assert_eq!(
            plan(vec![added("a"), removed("b", 0, 100), difference("c")])
                .unwrap()
                .splits()
                .len(),
            3,
        );
    }
    #[test]
    fn surviving_file_has_one_row_owner_and_exact_range_tiling() {
        assert!(plan(vec![added("a"), difference("a")]).is_err());
        assert!(plan(vec![removed("a", 0, 50), removed("a", 50, 50)]).is_ok());
        assert!(plan(vec![removed("a", 0, 60), removed("a", 50, 50)]).is_err());
        assert!(plan(vec![removed("a", 0, 40), removed("a", 50, 50)]).is_err());
    }
    #[test]
    fn endpoint_domain_and_complete_to_description_are_required() {
        let wrong = IcebergChangeSplit::AddedRows(
            IcebergAddedRows::try_new(data_split("a", 0, 100, 100, 10, vec![]), vec![]).unwrap(),
        );
        assert!(plan(vec![wrong]).is_err());
        assert!(
            IcebergVisibilityDifferenceRows::try_new(
                data_split("a", 0, 100, 100, 20, vec![]),
                vec![],
                vec![position_delete("to")]
            )
            .is_err()
        );
    }
    #[test]
    fn restricted_row_ids_remain_a_strict_set() {
        for ids in [vec![2, 2], vec![2, 1], vec![-1]] {
            assert!(
                IcebergAddedRows::try_new(data_split("a", 0, 100, 100, 20, vec![]), ids).is_err()
            );
        }
    }
    #[test]
    fn table_changes_reports_only_whole_file_events() {
        assert_eq!(
            TableChangesFileChange::AddedFile
                .try_into_change_type()
                .expect("added"),
            TableChangesChangeType::AddedFile
        );
        assert_eq!(
            TableChangesFileChange::DeletedFile
                .try_into_change_type()
                .expect("deleted"),
            TableChangesChangeType::DeletedFile
        );
        let error = TableChangesFileChange::PositionalDelete
            .try_into_change_type()
            .expect_err("positional delete");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);

        assert!(TableChangesChangeType::from_proto(0).is_err());
        assert!(TableChangesChangeType::from_proto(3).is_err());
        assert_eq!(
            TableChangesChangeType::from_proto(1).expect("added"),
            TableChangesChangeType::AddedFile
        );
    }

    #[test]
    fn the_table_changes_metadata_columns_are_exactly_the_four_trino_names() {
        assert_eq!(
            TABLE_CHANGES_METADATA_COLUMNS,
            [
                "_change_type",
                "_change_version_id",
                "_change_timestamp",
                "_change_ordinal"
            ]
        );
    }

    #[test]
    fn the_two_change_relations_use_separate_private_wire_values() {
        let function = TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
            table_schema_json: serde_json::to_string(&partitioned_schema()).expect("schema json"),

            name_mapping_json: None,
            read_identity: crate::typed_read::TableChangesReadIdentity::try_new(
                uuid::Uuid::from_u128(1),
                [42; 32],
                10,
                20,
            )
            .unwrap(),
        })
        .expect("function handle");
        let decoded = TableChangesFunctionHandle::from_proto(&function.to_proto())
            .expect("decoded function handle");
        assert_eq!(decoded, function);

        let window = change_window_handle();
        let decoded = IcebergChangeWindowHandle::from_proto(&window.to_proto())
            .expect("decoded window handle");
        assert_eq!(decoded, window);
        assert_eq!(decoded.from_snapshot_id_exclusive(), 10);
        assert_eq!(decoded.to_snapshot_id_inclusive(), 20);
        assert!(decoded.parse_table_schema().is_ok());
    }

    #[test]
    fn change_relations_reject_duplicate_columns_and_allow_empty_windows() {
        let schema_json = serde_json::to_string(&partitioned_schema()).expect("schema json");
        assert!(
            IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
                schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
                table_schema_json: schema_json.clone(),
                columns: vec![column(1), column(1)],
                name_mapping_json: None,
                from_snapshot_id_exclusive: 10,
                to_snapshot_id_inclusive: 20,
                from_read_domain: domain(10),
                to_read_domain: domain(20),
                partition_spec_jsons: BTreeMap::from([(
                    0,
                    serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap()
                )]),
            })
            .is_err()
        );
        assert!(
            IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
                schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
                table_schema_json: schema_json.clone(),
                columns: vec![column(1)],
                name_mapping_json: None,
                from_snapshot_id_exclusive: 10,
                to_snapshot_id_inclusive: 10,
                from_read_domain: domain(10),
                to_read_domain: domain(10),
                partition_spec_jsons: BTreeMap::from([(
                    0,
                    serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap()
                )]),
            })
            .is_ok()
        );
        assert!(
            IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
                schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
                table_schema_json: schema_json,
                columns: Vec::new(),
                name_mapping_json: None,
                from_snapshot_id_exclusive: 10,
                to_snapshot_id_inclusive: 20,
                from_read_domain: domain(10),
                to_read_domain: domain(20),
                partition_spec_jsons: BTreeMap::from([(
                    0,
                    serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap()
                )]),
            })
            .is_err()
        );
    }

    #[test]
    fn a_table_changes_split_round_trips_and_rejects_a_delete_artifact_format() {
        let split = TableChangesSplit::try_new(TableChangesSplitParams {
            read_identity: TableChangesReadIdentity::try_new(
                uuid::Uuid::from_u128(1),
                [42; 32],
                10,
                20,
            )
            .unwrap(),
            change_type: TableChangesChangeType::AddedFile,
            snapshot_id: 20,
            snapshot_timestamp_millis: 1_700_000_000_000,
            change_ordinal: 1,
            path: "a.parquet".to_string(),
            start: 0,
            length: 100,
            file_size: 100,
            file_record_count: 10,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json: "{}".to_string(),
            manifest_schema_json: Arc::from(serde_json::to_string(&partitioned_schema()).unwrap()),
            manifest_partition_spec_json: Arc::from(
                serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap(),
            ),
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
        })
        .expect("split");
        let decoded =
            TableChangesSplit::from_proto(&split.to_proto(), ConnectorSplit::split_weight(&split))
                .expect("decoded");
        assert_eq!(decoded.to_proto(), split.to_proto());
        assert_eq!(decoded.change_ordinal(), 1);
        assert!(ConnectorSplit::affinity_key(&decoded).is_none());

        assert!(
            TableChangesSplit::try_new(TableChangesSplitParams {
                read_identity: TableChangesReadIdentity::try_new(
                    uuid::Uuid::from_u128(1),
                    [42; 32],
                    10,
                    20
                )
                .unwrap(),
                change_type: TableChangesChangeType::AddedFile,
                snapshot_id: 20,
                snapshot_timestamp_millis: 0,
                change_ordinal: 0,
                path: "a.puffin".to_string(),
                start: 0,
                length: 100,
                file_size: 100,
                file_record_count: 10,
                file_format: IcebergFileFormat::Puffin,
                partition_spec_id: 0,
                partition_data_json: "{}".to_string(),
                manifest_schema_json: Arc::from(
                    serde_json::to_string(&partitioned_schema()).unwrap()
                ),
                manifest_partition_spec_json: Arc::from(
                    serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap()
                ),
                decryption_data: None,
                split_weight: SplitWeight::STANDARD,
            })
            .is_err()
        );
    }
}
