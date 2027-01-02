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

//! Connector-owned stable reasons projected across the boundary.

use crate::{FailureClass, FailureFact, FailureProjection, FailureReason, domain};
use std::num::NonZeroU16;

/// Iceberg exhausted the configured number of concurrently open partition writers.
pub const ICEBERG_TOO_MANY_OPEN_PARTITIONS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(50).unwrap());

/// A catalog transaction could not commit after exhausting its contention retries.
pub const COMMIT_TRANSACTION_CONFLICT: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(51).unwrap());

/// Iceberg commit validation rejected a conflicting observation.
pub const ICEBERG_COMMIT_VALIDATION_CONFLICT: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(52).unwrap());

/// The catalog may have applied the Iceberg write, but the outcome is unknown.
pub const ICEBERG_COMMIT_STATE_UNKNOWN: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(53).unwrap());

/// Iceberg metadata required by maintenance is missing or invalid.
pub const ICEBERG_INVALID_METADATA: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(54).unwrap());

/// An Iceberg maintenance filesystem operation failed.
pub const ICEBERG_FILESYSTEM_ERROR: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(55).unwrap());

/// An Iceberg update was rejected or an existing metadata procedure did not confirm it.
pub const ICEBERG_COMMIT_ERROR: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(56).unwrap());

/// A table procedure rejected supplied or missing arguments.
pub const PROCEDURE_ARGUMENT_INVALID: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(57).unwrap());

/// ADD FILES was disabled in the selected catalog.
pub const ADD_FILES_DISABLED: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(58).unwrap());

/// The requested external source was neither an existing file nor a directory.
pub const LOCATION_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(59).unwrap());

/// A file's physical type cannot be read as the bound target field.
pub const SOURCE_TYPE_MISMATCH: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(60).unwrap());

/// A required target field was absent or had NULL values.
pub const NOT_NULL_VIOLATION: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(61).unwrap());

/// The REST catalog rejected a staged Iceberg create because the table exists.
pub const ICEBERG_TABLE_ALREADY_EXISTS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(62).unwrap());

/// A new Iceberg struct declaration contains duplicate sibling names.
pub const ICEBERG_DUPLICATE_ROW_FIELD_NAME: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(63).unwrap());

/// A governed catalog DDL command resolved its name to the wrong kind or no object.
pub const DDL_RELATION_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(64).unwrap());
/// A target relation already occupies the name required by the DDL command.
pub const DDL_RELATION_ALREADY_EXISTS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(65).unwrap());
/// The target catalog is absent.
pub const DDL_CATALOG_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(66).unwrap());
/// The target relation has no column of the specified name.
pub const DDL_COLUMN_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(67).unwrap());
/// The named relation does not resolve to a materialized view for DROP.
pub const DDL_DROP_MATERIALIZED_VIEW_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(68).unwrap());

/// The public MV already exists for CREATE.
pub const DDL_MATERIALIZED_VIEW_ALREADY_EXISTS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(69).unwrap());
/// The original catalog DDL request uses unsupported semantics.
pub const DDL_NOT_SUPPORTED: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(70).unwrap());

/// A schema could not be dropped because it has registered members.
pub const DDL_SCHEMA_NOT_EMPTY: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(72).unwrap());

/// A catalog already occupies the name requested by CREATE CATALOG.
pub const DDL_CATALOG_ALREADY_EXISTS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(73).unwrap());

/// The catalog does not allow the caller to register an existing table.
pub const REGISTER_TABLE_DISABLED: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(74).unwrap());

/// A catalog procedure or DDL statement requires an existing schema.
pub const DDL_SCHEMA_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(75).unwrap());

/// REST table creation could not load the namespace for location selection.
pub const ICEBERG_CREATE_NAMESPACE_NOT_FOUND: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(76).unwrap());

/// One Hive loader pulled another partition beyond the catalog scan limit.
pub const HIVE_EXCEEDED_PARTITION_LIMIT: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(78).unwrap());

#[derive(Debug)]
pub struct HivePartitionLimit(pub String);
impl std::fmt::Display for HivePartitionLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for HivePartitionLimit {}
impl FailureProjection for HivePartitionLimit {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_EXCEEDED_PARTITION_LIMIT)
    }
}

/// A Hive source exceeded its per-scan limit on queued metadata.
pub const HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(81).unwrap());

#[derive(Debug)]
pub struct HiveSplitBufferingLimit {
    pub bytes: u64,
    pub limit: u64,
}
impl std::fmt::Display for HiveSplitBufferingLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Hive split buffering requires {} bytes, exceeding the limit of {} bytes",
            self.bytes, self.limit
        )
    }
}
impl std::error::Error for HiveSplitBufferingLimit {}
impl FailureProjection for HiveSplitBufferingLimit {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT)
    }
}

/// A required data column cannot be read as its table type.
pub const HIVE_PARTITION_SCHEMA_MISMATCH: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(82).unwrap());

#[derive(Debug)]
pub struct HivePartitionSchemaMismatch;
impl std::fmt::Display for HivePartitionSchemaMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hive partition column type is incompatible with its table type")
    }
}
impl std::error::Error for HivePartitionSchemaMismatch {}
impl FailureProjection for HivePartitionSchemaMismatch {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_PARTITION_SCHEMA_MISMATCH)
    }
}

/// Invalid statistics, distinct from transport or other metadata failures.
pub const HIVE_CORRUPTED_COLUMN_STATISTICS: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(85).unwrap());

#[derive(Debug)]
pub struct HiveCorruptedColumnStatistics(pub String);
impl std::fmt::Display for HiveCorruptedColumnStatistics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for HiveCorruptedColumnStatistics {}
impl FailureProjection for HiveCorruptedColumnStatistics {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_CORRUPTED_COLUMN_STATISTICS)
    }
}

/// A Hive table or partition definition cannot be interpreted as requested.
pub const HIVE_INVALID_METADATA: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(84).unwrap());

#[derive(Debug)]
pub struct HiveInvalidMetadata(pub String);
impl std::fmt::Display for HiveInvalidMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HIVE_INVALID_METADATA: {}", self.0)
    }
}
impl std::error::Error for HiveInvalidMetadata {}
impl FailureProjection for HiveInvalidMetadata {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_INVALID_METADATA)
    }
}

/// Hive cannot change representations for historical date or timestamp values.
pub const HIVE_INVALID_TIMESTAMP_COERCION: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(83).unwrap());

#[derive(Debug)]
pub struct HiveInvalidTimestampCoercion;
impl std::fmt::Display for HiveInvalidTimestampCoercion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Coercion on historical dates is not supported")
    }
}
impl std::error::Error for HiveInvalidTimestampCoercion {}
impl FailureProjection for HiveInvalidTimestampCoercion {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, HIVE_INVALID_TIMESTAMP_COERCION)
    }
}

/// A requested partition name was listed earlier but no longer resolves.
pub const HIVE_PARTITION_DROPPED_DURING_QUERY: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(80).unwrap());

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HivePartitionDropped;
impl std::fmt::Display for HivePartitionDropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Selected Hive partition no longer exists")
    }
}
impl std::error::Error for HivePartitionDropped {}
impl FailureProjection for HivePartitionDropped {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Dependency,
            HIVE_PARTITION_DROPPED_DURING_QUERY,
        )
    }
}

/// A column property cannot be applied to the column or its scan domain.
pub const INVALID_COLUMN_PROPERTY: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(79).unwrap());

#[derive(Debug)]
pub struct InvalidColumnProperty(pub String);

impl std::fmt::Display for InvalidColumnProperty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidColumnProperty {}

impl FailureProjection for InvalidColumnProperty {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, INVALID_COLUMN_PROPERTY)
    }
}

/// A partitioned scan has no accepted static filter.
pub const PARTITION_FILTER_REQUIRED: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(77).unwrap());

#[derive(Debug)]
pub struct PartitionFilterRequired(pub String);
impl std::fmt::Display for PartitionFilterRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for PartitionFilterRequired {}
impl FailureProjection for PartitionFilterRequired {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, PARTITION_FILTER_REQUIRED)
    }
}

#[derive(Debug)]
pub enum CatalogDdlFailure {
    IcebergCreateNamespaceNotFound(String),
    SchemaNotFound(String),
    RelationNotFound(String),
    RelationAlreadyExists(String),
    /// Complete public diagnostic for the missing catalog name.
    CatalogNotFound(String),
    /// Complete public diagnostic for the conflicting catalog name.
    CatalogAlreadyExists(String),
    ColumnNotFound(String),
    DropMaterializedViewNotFound(String),
    MaterializedViewAlreadyExists(String),
    NotSupported(String),
    SchemaNotEmpty(String),
}

impl std::fmt::Display for CatalogDdlFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let detail = match self {
            Self::IcebergCreateNamespaceNotFound(detail)
            | Self::SchemaNotFound(detail)
            | Self::RelationNotFound(detail)
            | Self::RelationAlreadyExists(detail)
            | Self::CatalogNotFound(detail)
            | Self::CatalogAlreadyExists(detail)
            | Self::ColumnNotFound(detail)
            | Self::DropMaterializedViewNotFound(detail)
            | Self::MaterializedViewAlreadyExists(detail)
            | Self::NotSupported(detail)
            | Self::SchemaNotEmpty(detail) => detail,
        };
        formatter.write_str(detail)
    }
}

impl std::error::Error for CatalogDdlFailure {}

impl FailureProjection for CatalogDdlFailure {
    fn failure_fact(&self) -> FailureFact {
        let reason = match self {
            Self::IcebergCreateNamespaceNotFound(_) => ICEBERG_CREATE_NAMESPACE_NOT_FOUND,
            Self::SchemaNotFound(_) => DDL_SCHEMA_NOT_FOUND,
            Self::RelationNotFound(_) => DDL_RELATION_NOT_FOUND,
            Self::RelationAlreadyExists(_) => DDL_RELATION_ALREADY_EXISTS,
            Self::CatalogNotFound(_) => DDL_CATALOG_NOT_FOUND,
            Self::CatalogAlreadyExists(_) => DDL_CATALOG_ALREADY_EXISTS,
            Self::ColumnNotFound(_) => DDL_COLUMN_NOT_FOUND,
            Self::DropMaterializedViewNotFound(_) => DDL_DROP_MATERIALIZED_VIEW_NOT_FOUND,
            Self::MaterializedViewAlreadyExists(_) => DDL_MATERIALIZED_VIEW_ALREADY_EXISTS,
            Self::NotSupported(_) => DDL_NOT_SUPPORTED,
            Self::SchemaNotEmpty(_) => DDL_SCHEMA_NOT_EMPTY,
        };
        FailureFact::new(FailureClass::Data, reason)
    }
}

/// A connector table function rejected a supplied scalar value.
pub const TABLE_FUNCTION_ARGUMENT_INVALID: FailureReason =
    FailureReason::new(domain::CONNECTOR, NonZeroU16::new(71).unwrap());
