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

use crate::{CatalogName, ConnectorError, ConnectorErrorKind};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{fmt, sync::Arc};

/// Largest connector-owned reconciliation payload accepted by the control plane.
pub const MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES: usize = 64 * 1024;

/// Bounded connector-produced commit fact that an application owner may persist
/// and pass back to the connector without understanding its payload.
/// Design: ADR-0036 (docs/adr/ADR-0036-frontend-mv-refresh-lifecycle.md)
///
/// `snapshot_id` is deliberately optional: snapshot-oriented connectors can
/// expose the existing typed fact needed by MV bookkeeping, while other
/// connectors keep the version entirely opaque.
#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorCommittedVersion {
    payload: Bytes,
    digest: [u8; 32],
    snapshot_id: Option<i64>,
}

impl ConnectorCommittedVersion {
    pub fn try_new(payload: Bytes, snapshot_id: Option<i64>) -> Result<Self, ConnectorError> {
        if payload.len() > MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector committed version exceeds the evidence limit",
            ));
        }
        if snapshot_id.is_some_and(|value| value <= 0) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector committed snapshot ID must be positive",
            ));
        }
        let mut hasher = Sha256::new();
        hasher.update(b"novarocks.connector-committed-version.v1\\0");
        hasher.update(snapshot_id.unwrap_or_default().to_be_bytes());
        hasher.update(payload.as_ref());
        Ok(Self {
            digest: hasher.finalize().into(),
            payload,
            snapshot_id,
        })
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        let expected = Self::try_new(self.payload.clone(), self.snapshot_id)?;
        if expected.digest != self.digest {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "connector committed version digest does not match its payload",
            ));
        }
        Ok(())
    }

    pub fn payload(&self) -> &Bytes {
        &self.payload
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub const fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }
}

impl fmt::Debug for ConnectorCommittedVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorCommittedVersion")
            .field("payload_len", &self.payload.len())
            .field("digest", &self.digest)
            .field("snapshot_id", &self.snapshot_id)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CreatePolicy {
    FailIfExists,
    NoOpIfExists,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CreateOrReplacePolicy {
    FailIfExists,
    NoOpIfExists,
    ReplaceIfExists,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DropPolicy {
    FailIfMissing,
    NoOpIfMissing,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConnectorViewIdentity {
    pub catalog_name: CatalogName,
    pub namespace: Arc<str>,
    pub view: Arc<str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorViewDialect {
    Trino,
}

/// One public named column and its complete view type declaration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorViewColumn {
    pub name: Arc<str>,
    pub value_type: novarocks_scalar_types::FunctionValueType,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorViewDefinition {
    pub dialect: ConnectorViewDialect,
    /// Exact user query source, after admission substitutions and before any
    /// normalization, qualification, or printing.
    pub raw_sql: Arc<str>,
    /// The catalog used to resolve unqualified names when the definition was
    /// created. Third-party metadata may omit this connector-specific fact.
    pub default_catalog: Option<Arc<str>>,
    /// The namespace used to resolve unqualified names when the definition was
    /// created.
    pub default_namespace: Arc<str>,
    /// Ordered output from the original SQL/connector type author. There is no
    /// independent names-only schema that can diverge from these values.
    pub columns: Arc<[ConnectorViewColumn]>,
}

impl ConnectorViewDefinition {
    /// Validate only the declaration's structure. Callers distinguish invalid
    /// mutation input from corrupt persisted metadata without parsing messages.
    pub fn validate_output_declaration(&self) -> Result<(), &'static str> {
        if self.columns.is_empty() {
            return Err("view output declaration is empty");
        }
        let mut names = std::collections::HashSet::new();
        for column in self.columns.iter() {
            if column.name.is_empty() {
                return Err("view output declaration has an empty public field name");
            }
            if !names.insert(column.name.to_lowercase()) {
                return Err("view output declaration has duplicate public column names");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ConnectorDataType {
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Float,
    Double,
    Decimal { precision: u8, scale: i8 },
    String,
    BoundedCharacter(novarocks_scalar_types::CharacterType),
    Uuid,
    Binary,
    Json,
    Date,
    DateTime,
    DateTimeNs,
    Time,
    Temporal(novarocks_scalar_types::TemporalType),
    Array(Box<ConnectorDataType>),
    Map(Box<ConnectorDataType>, Box<ConnectorDataType>),
    Struct(Vec<ConnectorStructField>),
    Variant,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConnectorStructField {
    pub name: Arc<str>,
    pub data_type: ConnectorDataType,
    pub nullable: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ConnectorDefaultValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal {
        unscaled: i128,
        scale: i8,
    },
    String(Arc<str>),
    Date(i32),
    DateTime(i64),
    Temporal {
        data_type: novarocks_scalar_types::TemporalType,
        value: novarocks_scalar_types::TemporalValue,
    },
    Uuid([u8; 16]),
    Binary(Bytes),
}

/// A column default that the table format refuses once it knows the storage
/// type. The two cases carry different public error names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InvalidColumnDefault {
    /// The storage type cannot hold the value.
    Value(String),
    /// The value converts, but table metadata cannot record it.
    Argument(String),
}

impl InvalidColumnDefault {
    pub fn into_error(self) -> ConnectorError {
        ConnectorError::from_domain(ConnectorErrorKind::InvalidRequest, self)
    }
}

impl fmt::Display for InvalidColumnDefault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (Self::Value(message) | Self::Argument(message)) = self;
        formatter.write_str(message)
    }
}

impl std::error::Error for InvalidColumnDefault {}

impl novarocks_failure_types::FailureProjection for InvalidColumnDefault {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(
            &ConnectorErrorKind::InvalidRequest,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConnectorColumnDefinition {
    pub comment: Option<Arc<str>>,
    pub name: Arc<str>,
    pub data_type: ConnectorDataType,
    pub nullable: bool,
    pub default: Option<ConnectorDefaultValue>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorPartitionTransform {
    Identity { column: Arc<str> },
    Year { column: Arc<str> },
    Month { column: Arc<str> },
    Day { column: Arc<str> },
    Hour { column: Arc<str> },
    Bucket { column: Arc<str>, num_buckets: u32 },
    Truncate { column: Arc<str>, width: u32 },
    Void { column: Arc<str> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorColumnPath {
    pub segments: Vec<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorColumnPosition {
    Default,
    First,
    After { column: Arc<str> },
    Before { column: Arc<str> },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColumnCondition {
    Unconditional,
    IfExists,
    IfNotExists,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ConnectorSchemaChange {
    AddColumn {
        parent: ConnectorColumnPath,
        column: ConnectorColumnDefinition,
        position: ConnectorColumnPosition,
    },
    DropColumn {
        path: ConnectorColumnPath,
    },
    RenameColumn {
        path: ConnectorColumnPath,
        to: Arc<str>,
    },
    ModifyColumn {
        path: ConnectorColumnPath,
        data_type: ConnectorDataType,
    },
    SetColumnNullability {
        path: ConnectorColumnPath,
        nullable: bool,
    },
    ReorderColumn {
        path: ConnectorColumnPath,
        position: ConnectorColumnPosition,
    },
    SetColumnComment {
        path: ConnectorColumnPath,
        comment: Arc<str>,
    },
}

/// Who is requesting a table property mutation.
///
/// The distinction is a permission boundary, not a hint: connectors reject
/// engine-reserved keys for `UserStatement` and accept them for `EngineOwned`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorPropertyAuthority {
    /// Reached from a user's typed DDL property statement.
    UserStatement,
    /// The engine writing metadata it owns, such as an MV descriptor.
    EngineOwned,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorPropertyChange {
    Set { key: Arc<str>, value: Arc<str> },
    Unset { key: Arc<str>, if_exists: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorRefKind {
    Branch,
    Tag,
}
