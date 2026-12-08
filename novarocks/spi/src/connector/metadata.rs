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

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use super::{
    ConnectorError, ConnectorInstanceId, ConnectorReadSelector, ConnectorRequestContext,
    ConnectorTableHandle, StatisticsDataVersion,
};

/// Arrow field metadata key for connector fields that participate in a read
/// schema but must not be exposed as SQL target columns.  Core preserves the
/// field and its ordinal for connector scan planning, while generic DML
/// admission omits it from SQL-owned write shaping.
pub const CONNECTOR_FIELD_HIDDEN_FROM_SQL: &str = "novarocks.connector.hidden_from_sql";

/// Table-property keys naming the engine-owned columns of a materialized-view
/// target, so the owner that writes them and the provider that hides them from
/// SQL agree on the spelling by construction.
///
/// These have to live on the neutral contract: the MV owner and the provider
/// depend on this crate and not on each other, so two private literals can
/// silently drift apart, and a drifted key does not fail loudly — it just stops
/// hiding the column and leaks it into every `SELECT *` on the target.
pub const CONNECTOR_MV_APPLY_KEY_COLUMN_PROPERTY: &str = "novarocks.mv.apply-key.column";
pub const CONNECTOR_MV_HIDDEN_COLUMNS_PROPERTY: &str = "novarocks.mv.hidden-columns";

/// Upper bounds for the provider-neutral facts returned together with one
/// connector table schema. These facts are request-local metadata, not a
/// durable connector contract or a table-handle payload.
pub const MAX_CONNECTOR_TABLE_PLANNING_FACT_COLUMNS: usize = 4_096;
pub const MAX_CONNECTOR_TABLE_PLANNING_FACT_UNIQUE_CONSTRAINTS: usize = 1_024;
pub const MAX_CONNECTOR_TABLE_PLANNING_FACT_FOREIGN_KEY_CONSTRAINTS: usize = 1_024;
pub const MAX_CONNECTOR_TABLE_PLANNING_FACT_CONSTRAINT_COLUMNS: usize = 256;
pub const MAX_CONNECTOR_TABLE_PLANNING_FACT_PARTITION_SOURCE_COLUMNS: usize = 256;

const TABLE_PLANNING_FACT_COLUMN_BYTES: usize = 16;
const TABLE_PLANNING_FACT_CONSTRAINT_BYTES: usize = 16;
const TABLE_DEFINITION_COLUMN_BYTES: usize = 24;
const TABLE_DEFINITION_TYPE_NODE_BYTES: usize = 16;
const COLUMN_DEFAULT_NODE_BYTES: usize = 24;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConnectorNamespaceIdentity {
    pub instance_id: ConnectorInstanceId,
    pub namespace: Arc<str>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConnectorTableIdentity {
    pub instance_id: ConnectorInstanceId,
    pub namespace: Arc<str>,
    pub table: Arc<str>,
}

/// Maximum durable payload size for one provider-owned physical table object
/// identifier. This is deliberately far below a coordinator durable record budget
/// and is independent from table-handle wire bounds.
pub const MAX_CONNECTOR_TABLE_OBJECT_ID_BYTES: usize = 256;

/// Opaque provider-owned identity for one physical table object.
///
/// Unlike [`ConnectorTableIdentity`], which is a logical name triplet used for
/// catalog lookup, this value answers whether a lookup still denotes the same
/// physical object across versions. Core and coordinator may compare and persist
/// it, but must not parse or rewrite its bytes.
// Design: ADR-0097 (docs/adr/ADR-0097-durable-base-object-identities-remain-opaque.md)
#[derive(Clone, Eq, Hash, PartialEq)]
pub struct ConnectorTableObjectId(Bytes);

impl ConnectorTableObjectId {
    pub fn try_new(bytes: Bytes) -> Result<Self, ConnectorError> {
        if bytes.is_empty() {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "connector table object ID must not be empty",
            ));
        }
        if bytes.len() > MAX_CONNECTOR_TABLE_OBJECT_ID_BYTES {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::ResourceExhausted,
                "connector table object ID exceeds the durable payload limit",
            ));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl fmt::Debug for ConnectorTableObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let digest: [u8; 32] = Sha256::digest(&self.0).into();
        formatter
            .debug_struct("ConnectorTableObjectId")
            .field("len", &self.0.len())
            .field("digest", &digest)
            .finish()
    }
}

impl Serialize for ConnectorTableObjectId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(self.as_bytes())
    }
}

impl<'de> Deserialize<'de> for ConnectorTableObjectId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ObjectIdVisitor;

        impl<'de> Visitor<'de> for ObjectIdVisitor {
            type Value = ConnectorTableObjectId;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a bounded connector table object ID byte sequence")
            }

            fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                ConnectorTableObjectId::try_new(Bytes::copy_from_slice(value)).map_err(E::custom)
            }

            fn visit_byte_buf<E>(self, value: Vec<u8>) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                ConnectorTableObjectId::try_new(Bytes::from(value)).map_err(E::custom)
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut value = Vec::new();
                while let Some(byte) = sequence.next_element()? {
                    value.push(byte);
                }
                ConnectorTableObjectId::try_new(Bytes::from(value))
                    .map_err(serde::de::Error::custom)
            }
        }

        deserializer.deserialize_bytes(ObjectIdVisitor)
    }
}

/// Selects which table version a physical-object binding resolves.
///
/// STAT-2B supports only the current version. New variants must be handled
/// explicitly by every provider, so an implementation can never silently
/// reinterpret an unknown selector as current.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConnectorTableObjectSelector {
    Current,
}

/// SQL exposure of one field in the frozen Arrow schema.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConnectorTableColumnVisibility {
    #[default]
    Sql,
    Hidden,
}

/// SQL semantic kind whose meaning cannot be recovered from the Arrow storage
/// type alone.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConnectorTableColumnSemanticKind {
    #[default]
    None,
    Bitmap,
    Hll,
}

/// Connector-owned role of one field in the frozen Arrow schema.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConnectorTableColumnRole {
    #[default]
    Ordinary,
    RowLineageSystem,
}

/// Provider-neutral value a connector applies to one column when a write omits
/// it.
///
/// This is a sealed literal tree, not a provider payload: it carries no field
/// id, no table-format encoding, and no handle bytes. Providers that cannot
/// express a column default return `None` on the owning fact, and generic write
/// admission then behaves exactly as it does for a column with no default.
///
/// Variants and their normalized representation deliberately mirror the neutral
/// column-default vocabulary owned by the catalog layer. The SPI keeps its own
/// copy because the SPI production dependency ceiling admits neither that crate
/// nor any other application value crate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorColumnDefault {
    Null,
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    /// IEEE-754 bit pattern, so non-finite defaults round-trip exactly.
    Float32 {
        bits: u32,
    },
    Float64 {
        bits: u64,
    },
    Decimal {
        unscaled: i128,
        precision: u8,
        scale: i8,
    },
    String(Arc<str>),
    Binary(Bytes),
    Date {
        days_since_epoch: i32,
    },
    TimeMicros {
        micros_since_midnight: i64,
    },
    TimestampMicros {
        micros_since_epoch: i64,
    },
    TimestamptzMicros {
        micros_since_epoch: i64,
    },
    TimestampNanos {
        nanos_since_epoch: i64,
    },
    TimestamptzNanos {
        nanos_since_epoch: i64,
    },
    Uuid([u8; 16]),
    Fixed {
        size: u64,
        bytes: Bytes,
    },
    Struct(Vec<(Arc<str>, ConnectorColumnDefault)>),
    Array(Vec<ConnectorColumnDefault>),
    Map(Vec<(ConnectorColumnDefault, ConnectorColumnDefault)>),
}

/// A persisted field that the provider can identify but SQL may no longer read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorRetiredReadField {
    /// Exact path beginning with the corresponding Arrow top-level field.
    pub field_path: Vec<String>,
    pub field_id: i32,
    pub sql_type: &'static str,
}

/// Provider-neutral planning facts for one Arrow schema field. The ordinal is
/// deliberately explicit so Core can project facts without inspecting a
/// provider-private table-handle payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableColumnPlanningFact {
    field_ordinal: u32,
    visibility: ConnectorTableColumnVisibility,
    semantic_kind: ConnectorTableColumnSemanticKind,
    role: ConnectorTableColumnRole,
    write_default: Option<ConnectorColumnDefault>,
    retired_read_fields: Vec<ConnectorRetiredReadField>,
    write_input: Option<super::ConnectorWriteFieldRequest>,
}

impl ConnectorTableColumnPlanningFact {
    pub const fn new(
        field_ordinal: u32,
        visibility: ConnectorTableColumnVisibility,
        semantic_kind: ConnectorTableColumnSemanticKind,
        role: ConnectorTableColumnRole,
    ) -> Self {
        Self {
            field_ordinal,
            visibility,
            semantic_kind,
            role,
            write_default: None,
            retired_read_fields: Vec::new(),
            write_input: None,
        }
    }

    /// Attach the value this column receives when a write omits it.
    ///
    /// The value is validated together with the owning
    /// [`ConnectorTablePlanningFacts`], not here, so that bound violations are
    /// reported against the same request budget as the rest of the facts.
    #[must_use]
    pub fn with_write_default(mut self, write_default: Option<ConnectorColumnDefault>) -> Self {
        self.write_default = write_default;
        self
    }

    pub const fn field_ordinal(&self) -> u32 {
        self.field_ordinal
    }

    pub const fn visibility(&self) -> ConnectorTableColumnVisibility {
        self.visibility
    }

    pub const fn semantic_kind(&self) -> ConnectorTableColumnSemanticKind {
        self.semantic_kind
    }

    pub const fn role(&self) -> ConnectorTableColumnRole {
        self.role
    }

    /// Preserve a complete Provider-authored writer input separately from the
    /// read schema. None explicitly retains the complete read declaration.
    #[must_use]
    pub fn with_write_input(
        mut self,
        write_input: Option<super::ConnectorWriteFieldRequest>,
    ) -> Self {
        self.write_input = write_input;
        self
    }

    #[must_use]
    pub fn with_retired_read_fields(mut self, fields: Vec<ConnectorRetiredReadField>) -> Self {
        self.retired_read_fields = fields;
        self
    }

    pub fn retired_read_fields(&self) -> &[ConnectorRetiredReadField] {
        &self.retired_read_fields
    }

    pub const fn write_input(&self) -> Option<&super::ConnectorWriteFieldRequest> {
        self.write_input.as_ref()
    }

    pub const fn write_default(&self) -> Option<&ConnectorColumnDefault> {
        self.write_default.as_ref()
    }
}

/// A canonical unique-key declaration expressed using fields of the frozen
/// Arrow schema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableUniqueConstraint {
    column_ordinals: Vec<u32>,
}

impl ConnectorTableUniqueConstraint {
    pub fn new(column_ordinals: Vec<u32>) -> Self {
        Self { column_ordinals }
    }

    pub fn column_ordinals(&self) -> &[u32] {
        &self.column_ordinals
    }
}

/// A canonical foreign-key declaration. Local columns are schema ordinals;
/// the referenced table is a connector identity and its column names are
/// canonical SQL names. Provider-private IDs never cross this boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableForeignKeyConstraint {
    local_column_ordinals: Vec<u32>,
    referenced_table: ConnectorTableIdentity,
    referenced_column_names: Vec<Arc<str>>,
}

impl ConnectorTableForeignKeyConstraint {
    pub fn new(
        local_column_ordinals: Vec<u32>,
        referenced_table: ConnectorTableIdentity,
        referenced_column_names: Vec<Arc<str>>,
    ) -> Self {
        Self {
            local_column_ordinals,
            referenced_table,
            referenced_column_names,
        }
    }

    pub fn local_column_ordinals(&self) -> &[u32] {
        &self.local_column_ordinals
    }

    pub fn referenced_table(&self) -> &ConnectorTableIdentity {
        &self.referenced_table
    }

    pub fn referenced_column_names(&self) -> &[Arc<str>] {
        &self.referenced_column_names
    }
}

/// Bounded provider-neutral facts needed by Core to materialize SQL table
/// columns and optimizer UK/FK facts. Providers that have no additional facts
/// return [`Self::empty`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTablePlanningFacts {
    column_facts: Vec<ConnectorTableColumnPlanningFact>,
    unique_constraints: Vec<ConnectorTableUniqueConstraint>,
    foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
    // None is an explicitly frozen snapshot source, which cannot state the
    // current table's write-layout membership. It never means unknown.
    partition_source_column_ordinals: Option<Vec<u32>>,
}

impl Default for ConnectorTablePlanningFacts {
    fn default() -> Self {
        Self {
            column_facts: Vec::new(),
            unique_constraints: Vec::new(),
            foreign_key_constraints: Vec::new(),
            partition_source_column_ordinals: Some(Vec::new()),
        }
    }
}

impl ConnectorTablePlanningFacts {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn try_new(
        schema: &SchemaRef,
        column_facts: Vec<ConnectorTableColumnPlanningFact>,
        unique_constraints: Vec<ConnectorTableUniqueConstraint>,
        foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
        partition_source_column_ordinals: Vec<u32>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_projection(
            schema,
            column_facts,
            unique_constraints,
            foreign_key_constraints,
            Some(partition_source_column_ordinals),
            context,
        )
    }

    /// A frozen snapshot still publishes complete column/default/constraint
    /// facts, but cannot authorize the current table's partition write layout.
    pub fn try_new_snapshot_source(
        schema: &SchemaRef,
        column_facts: Vec<ConnectorTableColumnPlanningFact>,
        unique_constraints: Vec<ConnectorTableUniqueConstraint>,
        foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_projection(
            schema,
            column_facts,
            unique_constraints,
            foreign_key_constraints,
            None,
            context,
        )
    }

    fn try_new_projection(
        schema: &SchemaRef,
        column_facts: Vec<ConnectorTableColumnPlanningFact>,
        mut unique_constraints: Vec<ConnectorTableUniqueConstraint>,
        mut foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
        mut partition_source_column_ordinals: Option<Vec<u32>>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        let write_default_bytes = validate_column_facts(schema, &column_facts)?;
        validate_unique_constraints(schema, &mut unique_constraints)?;
        validate_foreign_key_constraints(schema, &mut foreign_key_constraints)?;
        if let Some(ordinals) = &mut partition_source_column_ordinals {
            validate_partition_source_columns(schema, ordinals)?;
        }

        let bytes = planning_facts_bytes(
            &column_facts,
            &unique_constraints,
            &foreign_key_constraints,
            partition_source_column_ordinals
                .as_deref()
                .unwrap_or_default(),
        )
        .saturating_add(write_default_bytes);
        if bytes > context.max_total_payload_bytes() {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::ResourceExhausted,
                "connector table planning facts exceed request total payload budget",
            ));
        }

        Ok(Self {
            column_facts,
            unique_constraints,
            foreign_key_constraints,
            partition_source_column_ordinals,
        })
    }

    pub fn column_facts(&self) -> &[ConnectorTableColumnPlanningFact] {
        &self.column_facts
    }

    pub fn unique_constraints(&self) -> &[ConnectorTableUniqueConstraint] {
        &self.unique_constraints
    }

    pub fn foreign_key_constraints(&self) -> &[ConnectorTableForeignKeyConstraint] {
        &self.foreign_key_constraints
    }

    /// Ascending, de-duplicated schema ordinals of the columns the provider
    /// currently derives its partitioning from.
    ///
    /// This is a membership fact only: it says which columns participate, never
    /// how they are transformed. An empty slice means the provider declares no
    /// partition source columns, which is not the same as "unknown" — a
    /// provider that cannot state this fact must fail its current metadata
    /// request rather than return an empty list. None explicitly identifies a
    /// frozen snapshot source for which current write-layout membership is not
    /// applicable; it does not describe that snapshot's file partition specs.
    pub fn partition_source_column_ordinals(&self) -> Option<&[u32]> {
        self.partition_source_column_ordinals.as_deref()
    }
}

/// Validate the per-column facts against the frozen schema and return the byte
/// cost contributed by their write-default trees.
fn validate_column_facts(
    schema: &SchemaRef,
    column_facts: &[ConnectorTableColumnPlanningFact],
) -> Result<usize, ConnectorError> {
    if column_facts.is_empty() {
        return Ok(0);
    }
    if column_facts.len() > MAX_CONNECTOR_TABLE_PLANNING_FACT_COLUMNS {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts exceed the column fact limit",
        ));
    }
    if column_facts.len() != schema.fields().len() {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts do not cover the frozen schema",
        ));
    }
    let mut write_default_bytes = 0usize;
    for (expected, fact) in column_facts.iter().enumerate() {
        let expected = u32::try_from(expected).map_err(|_| {
            ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table schema ordinal does not fit u32",
            )
        })?;
        if fact.field_ordinal != expected {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts contain a duplicate or misaligned schema ordinal",
            ));
        }
        for retired in fact.retired_read_fields() {
            if retired.field_id <= 0
                || retired.sql_type.is_empty()
                || !retired
                    .field_path
                    .first()
                    .is_some_and(|field| field == schema.field(expected as usize).name())
                || retired.field_path.iter().any(String::is_empty)
            {
                return Err(corrupt_definition(
                    "connector retired read field differs from its source declaration",
                ));
            }
        }
        if let Some(input) = &fact.write_input {
            let field = schema.field(expected as usize);
            let value = input.execution_type().ok_or_else(|| {
                corrupt_definition(
                    "connector planning write input lacks a complete value declaration",
                )
            })?;
            if input.field().name() != field.name()
                || input.field().is_nullable() != field.is_nullable()
            {
                return Err(corrupt_definition(
                    "connector planning write input differs from its source field identity or requiredness",
                ));
            }
            if !novarocks_connector_contract::write_field_matches_execution_type_observed::<
                novarocks_type_contract::ValueTypeError,
            >(input.field(), value, |_| Ok(()))
            .map_err(|error| corrupt_definition(error.to_string()))?
            {
                return Err(corrupt_definition(
                    "connector planning write input differs from its complete Field declaration",
                ));
            }
            novarocks_connector_contract::validate_write_input_projection_observed(
                value,
                input.storage_type(),
                || Ok::<_, ConnectorError>(()),
            )?;
            let bytes = write_input_representation_bytes(input).ok_or_else(|| {
                ConnectorError::new(
                    super::ConnectorErrorKind::ResourceExhausted,
                    "connector planning write input representation overflowed",
                )
            })?;
            write_default_bytes = write_default_bytes.saturating_add(bytes);
        }
        if let Some(write_default) = fact.write_default.as_ref() {
            if matches!(write_default, ConnectorColumnDefault::Null) {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::CorruptData,
                    "connector column write default cannot be NULL at the top level",
                ));
            }
            write_default_bytes =
                write_default_bytes.saturating_add(validate_column_default(write_default, 1)?);
        }
    }
    Ok(write_default_bytes)
}

/// Validate one write-default subtree and account its actual bytes.
///
/// The invariants mirror the neutral column-default vocabulary this value is
/// projected to: a FIXED default must match its declared width, a map key can
/// be neither NULL nor a duplicate, and every nested value is checked the same
/// way.
fn validate_column_default(
    value: &ConnectorColumnDefault,
    depth: usize,
) -> Result<usize, ConnectorError> {
    if depth > novarocks_type_contract::MAX_VALUE_TYPE_DEPTH {
        return Err(corrupt_column_default(format!(
            "connector column write default: {}",
            novarocks_type_contract::ValueTypeError::TooDeep,
        )));
    }

    let mut bytes = COLUMN_DEFAULT_NODE_BYTES;
    match value {
        ConnectorColumnDefault::String(text) => {
            bytes = bytes.saturating_add(text.len());
        }
        ConnectorColumnDefault::Binary(payload) => {
            bytes = bytes.saturating_add(payload.len());
        }
        ConnectorColumnDefault::Decimal {
            precision, scale, ..
        } => {
            if !(1..=38).contains(precision)
                || *scale < 0
                || i32::from(*scale) > i32::from(*precision)
            {
                return Err(corrupt_column_default(
                    "connector column write default contains an invalid decimal value",
                ));
            }
        }
        ConnectorColumnDefault::Fixed {
            size,
            bytes: fixed_bytes,
        } => {
            let byte_len = u64::try_from(fixed_bytes.len()).map_err(|_| {
                corrupt_column_default(
                    "connector column write default FIXED byte length does not fit u64",
                )
            })?;
            if *size != byte_len {
                return Err(corrupt_column_default(
                    "connector column write default FIXED size does not match its byte length",
                ));
            }
            bytes = bytes.saturating_add(fixed_bytes.len());
        }
        ConnectorColumnDefault::Struct(fields) => {
            for (name, field_value) in fields {
                bytes = bytes
                    .saturating_add(name.len())
                    .saturating_add(validate_column_default(field_value, depth + 1)?);
            }
        }
        ConnectorColumnDefault::Array(elements) => {
            for element in elements {
                bytes = bytes.saturating_add(validate_column_default(element, depth + 1)?);
            }
        }
        ConnectorColumnDefault::Map(entries) => {
            let mut keys: Vec<&ConnectorColumnDefault> = Vec::with_capacity(entries.len());
            for (key, map_value) in entries {
                if matches!(key, ConnectorColumnDefault::Null) {
                    return Err(corrupt_column_default(
                        "connector column write default map key cannot be NULL",
                    ));
                }
                if keys.contains(&key) {
                    return Err(corrupt_column_default(
                        "connector column write default contains a duplicate map key",
                    ));
                }
                bytes = bytes
                    .saturating_add(validate_column_default(key, depth + 1)?)
                    .saturating_add(validate_column_default(map_value, depth + 1)?);
                keys.push(key);
            }
        }
        ConnectorColumnDefault::Null
        | ConnectorColumnDefault::Boolean(_)
        | ConnectorColumnDefault::Int32(_)
        | ConnectorColumnDefault::Int64(_)
        | ConnectorColumnDefault::Float32 { .. }
        | ConnectorColumnDefault::Float64 { .. }
        | ConnectorColumnDefault::Date { .. }
        | ConnectorColumnDefault::TimeMicros { .. }
        | ConnectorColumnDefault::TimestampMicros { .. }
        | ConnectorColumnDefault::TimestamptzMicros { .. }
        | ConnectorColumnDefault::TimestampNanos { .. }
        | ConnectorColumnDefault::TimestamptzNanos { .. }
        | ConnectorColumnDefault::Uuid(_) => {}
    }
    Ok(bytes)
}

fn corrupt_column_default(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(super::ConnectorErrorKind::CorruptData, message)
}

fn validate_unique_constraints(
    schema: &SchemaRef,
    constraints: &mut [ConnectorTableUniqueConstraint],
) -> Result<(), ConnectorError> {
    if constraints.len() > MAX_CONNECTOR_TABLE_PLANNING_FACT_UNIQUE_CONSTRAINTS {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts exceed the unique constraint limit",
        ));
    }
    for constraint in constraints.iter_mut() {
        validate_local_constraint_columns(schema, &mut constraint.column_ordinals)?;
    }
    constraints.sort_by(|left, right| left.column_ordinals.cmp(&right.column_ordinals));
    if constraints.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts contain duplicate unique constraints",
        ));
    }
    Ok(())
}

fn validate_foreign_key_constraints(
    schema: &SchemaRef,
    constraints: &mut [ConnectorTableForeignKeyConstraint],
) -> Result<(), ConnectorError> {
    if constraints.len() > MAX_CONNECTOR_TABLE_PLANNING_FACT_FOREIGN_KEY_CONSTRAINTS {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts exceed the foreign key constraint limit",
        ));
    }
    for constraint in constraints.iter_mut() {
        if constraint.referenced_table.namespace.is_empty()
            || constraint.referenced_table.table.is_empty()
            || constraint.local_column_ordinals.len() != constraint.referenced_column_names.len()
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts contain an invalid foreign key constraint",
            ));
        }
        if constraint.local_column_ordinals.len()
            > MAX_CONNECTOR_TABLE_PLANNING_FACT_CONSTRAINT_COLUMNS
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts foreign key exceeds the column limit",
            ));
        }

        let mut pairs = constraint
            .local_column_ordinals
            .iter()
            .copied()
            .zip(constraint.referenced_column_names.iter().cloned())
            .collect::<Vec<_>>();
        pairs.sort_by_key(|left| left.0);
        if pairs.iter().any(|(_, column)| column.trim().is_empty())
            || pairs.windows(2).any(|pair| pair[0].0 == pair[1].0)
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts contain duplicate or empty foreign key columns",
            ));
        }
        if pairs
            .iter()
            .any(|(ordinal, _)| *ordinal as usize >= schema.fields().len())
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts foreign key references an unknown local column",
            ));
        }
        let mut referenced_names = pairs
            .iter()
            .map(|(_, name)| Arc::<str>::from(name.to_ascii_lowercase()))
            .collect::<Vec<_>>();
        referenced_names.sort();
        if referenced_names.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector table planning facts foreign key repeats a referenced column",
            ));
        }
        constraint.local_column_ordinals = pairs.iter().map(|(ordinal, _)| *ordinal).collect();
        constraint.referenced_column_names = pairs
            .into_iter()
            .map(|(_, name)| Arc::<str>::from(name.to_ascii_lowercase()))
            .collect();
    }
    constraints.sort_by(compare_foreign_key_constraints);
    if constraints.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts contain duplicate foreign key constraints",
        ));
    }
    Ok(())
}

fn validate_local_constraint_columns(
    schema: &SchemaRef,
    columns: &mut [u32],
) -> Result<(), ConnectorError> {
    if columns.is_empty() || columns.len() > MAX_CONNECTOR_TABLE_PLANNING_FACT_CONSTRAINT_COLUMNS {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts contain an invalid constraint column count",
        ));
    }
    columns.sort_unstable();
    if columns.windows(2).any(|pair| pair[0] == pair[1])
        || columns
            .iter()
            .any(|ordinal| *ordinal as usize >= schema.fields().len())
    {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts reference an unknown or duplicate schema column",
        ));
    }
    Ok(())
}

/// Canonicalize and validate the partition source ordinals against the frozen
/// schema. Duplicates and out-of-range ordinals fail closed rather than being
/// silently dropped, because a caller cannot tell a pruned list apart from a
/// provider that genuinely has fewer partition columns.
fn validate_partition_source_columns(
    schema: &SchemaRef,
    ordinals: &mut [u32],
) -> Result<(), ConnectorError> {
    if ordinals.is_empty() {
        return Ok(());
    }
    if ordinals.len() > MAX_CONNECTOR_TABLE_PLANNING_FACT_PARTITION_SOURCE_COLUMNS {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts exceed the partition source column limit",
        ));
    }
    ordinals.sort_unstable();
    if ordinals.windows(2).any(|pair| pair[0] == pair[1])
        || ordinals
            .iter()
            .any(|ordinal| *ordinal as usize >= schema.fields().len())
    {
        return Err(ConnectorError::new(
            super::ConnectorErrorKind::CorruptData,
            "connector table planning facts reference an unknown or duplicate partition source column",
        ));
    }
    Ok(())
}

fn compare_foreign_key_constraints(
    left: &ConnectorTableForeignKeyConstraint,
    right: &ConnectorTableForeignKeyConstraint,
) -> std::cmp::Ordering {
    left.local_column_ordinals
        .cmp(&right.local_column_ordinals)
        .then_with(|| {
            left.referenced_table
                .instance_id
                .cmp(&right.referenced_table.instance_id)
        })
        .then_with(|| {
            left.referenced_table
                .namespace
                .cmp(&right.referenced_table.namespace)
        })
        .then_with(|| {
            left.referenced_table
                .table
                .cmp(&right.referenced_table.table)
        })
        .then_with(|| {
            left.referenced_column_names
                .cmp(&right.referenced_column_names)
        })
}

fn write_input_representation_bytes(input: &super::ConnectorWriteFieldRequest) -> Option<usize> {
    use novarocks_type_contract::owned_resources::type_representation as representation;
    let mut bytes = std::mem::size_of::<super::ConnectorWriteFieldRequest>().checked_add(
        representation::arrow_field_value_retained_bytes(input.field())?,
    )?;
    for value in [input.execution_type(), input.storage_type()]
        .into_iter()
        .flatten()
    {
        bytes = bytes.checked_add(representation::function_value_type_retained_bytes(value)?)?;
    }
    Some(bytes)
}

fn planning_facts_bytes(
    column_facts: &[ConnectorTableColumnPlanningFact],
    unique_constraints: &[ConnectorTableUniqueConstraint],
    foreign_key_constraints: &[ConnectorTableForeignKeyConstraint],
    partition_source_column_ordinals: &[u32],
) -> usize {
    column_facts
        .len()
        .saturating_mul(TABLE_PLANNING_FACT_COLUMN_BYTES)
        .saturating_add(
            column_facts
                .iter()
                .flat_map(|fact| fact.retired_read_fields())
                .fold(0usize, |bytes, field| {
                    field.field_path.iter().fold(
                        bytes.saturating_add(std::mem::size_of::<ConnectorRetiredReadField>()),
                        |bytes, name| {
                            bytes
                                .saturating_add(std::mem::size_of::<String>())
                                .saturating_add(name.len())
                        },
                    )
                }),
        )
        .saturating_add(
            partition_source_column_ordinals
                .len()
                .saturating_mul(std::mem::size_of::<u32>()),
        )
        .saturating_add(unique_constraints.iter().fold(0usize, |bytes, constraint| {
            bytes
                .saturating_add(TABLE_PLANNING_FACT_CONSTRAINT_BYTES)
                .saturating_add(
                    constraint
                        .column_ordinals
                        .len()
                        .saturating_mul(std::mem::size_of::<u32>()),
                )
        }))
        .saturating_add(
            foreign_key_constraints
                .iter()
                .fold(0usize, |bytes, constraint| {
                    bytes
                        .saturating_add(TABLE_PLANNING_FACT_CONSTRAINT_BYTES)
                        .saturating_add(
                            constraint
                                .local_column_ordinals
                                .len()
                                .saturating_mul(std::mem::size_of::<u32>()),
                        )
                        .saturating_add(constraint.referenced_table.instance_id.as_str().len())
                        .saturating_add(constraint.referenced_table.namespace.len())
                        .saturating_add(constraint.referenced_table.table.len())
                        .saturating_add(
                            constraint
                                .referenced_column_names
                                .iter()
                                .map(|name| name.len())
                                .sum::<usize>(),
                        )
                }),
        )
}

/// Provider-neutral declared type facts for table-definition rendering.
///
/// The query catalog may also retain an exact declared Variant identity after
/// validating its read carrier. It must not derive query types generally from
/// these display spellings: a provider may narrow an integer read carrier.
/// This deliberately does not reuse the catalog-mutation type vocabulary:
/// display metadata must retain fixed-binary width, while mutation inputs own
/// defaults, aggregation semantics, and provider admission rules.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorTableDefinitionType {
    Boolean,
    Int,
    BigInt,
    Float,
    Double,
    Decimal {
        precision: u32,
        scale: u32,
    },
    Date,
    Time,
    Timestamp {
        precision: u32,
        with_time_zone: bool,
    },
    String,
    Uuid,
    Binary {
        fixed_length: Option<u64>,
    },
    Variant,
    Array(Box<ConnectorTableDefinitionType>),
    Map(
        Box<ConnectorTableDefinitionType>,
        Box<ConnectorTableDefinitionType>,
    ),
    Struct(Vec<ConnectorTableDefinitionStructField>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableDefinitionStructField {
    name: Arc<str>,
    data_type: ConnectorTableDefinitionType,
}

impl ConnectorTableDefinitionStructField {
    pub fn new(name: impl Into<Arc<str>>, data_type: ConnectorTableDefinitionType) -> Self {
        Self {
            name: name.into(),
            data_type,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn data_type(&self) -> &ConnectorTableDefinitionType {
        &self.data_type
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableDefinitionColumn {
    field_ordinal: u32,
    data_type: ConnectorTableDefinitionType,
    nullable: bool,
    comment: Option<Arc<str>>,
}

impl ConnectorTableDefinitionColumn {
    pub fn new(
        field_ordinal: u32,
        data_type: ConnectorTableDefinitionType,
        nullable: bool,
        comment: Option<Arc<str>>,
    ) -> Self {
        Self {
            field_ordinal,
            data_type,
            nullable,
            comment,
        }
    }

    pub const fn field_ordinal(&self) -> u32 {
        self.field_ordinal
    }

    pub const fn data_type(&self) -> &ConnectorTableDefinitionType {
        &self.data_type
    }

    pub const fn nullable(&self) -> bool {
        self.nullable
    }

    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }
}

/// Bounded definition metadata returned with one exact table load.
///
/// Empty facts mean the provider does not expose definition metadata. A
/// populated value is sealed against the same Arrow schema and planning facts
/// returned by [`ConnectorTableMetadata`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConnectorTableDefinitionFacts {
    columns: Vec<ConnectorTableDefinitionColumn>,
    table_comment: Option<Arc<str>>,
}

impl ConnectorTableDefinitionFacts {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn try_new(
        schema: &SchemaRef,
        planning_facts: &ConnectorTablePlanningFacts,
        columns: Vec<ConnectorTableDefinitionColumn>,
        table_comment: Option<Arc<str>>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        let expected_ordinals = if planning_facts.column_facts().is_empty() {
            (0..schema.fields().len()).collect::<Vec<_>>()
        } else {
            planning_facts
                .column_facts()
                .iter()
                .filter(|fact| fact.visibility() == ConnectorTableColumnVisibility::Sql)
                .map(|fact| fact.field_ordinal() as usize)
                .collect::<Vec<_>>()
        };
        if columns.len() != expected_ordinals.len() {
            return Err(corrupt_definition(
                "connector table definition does not cover the SQL-visible schema",
            ));
        }

        let mut bytes = columns
            .len()
            .saturating_mul(TABLE_DEFINITION_COLUMN_BYTES)
            .saturating_add(table_comment.as_ref().map_or(0, |value| value.len()));
        for (column, expected_ordinal) in columns.iter().zip(expected_ordinals) {
            let expected_ordinal = u32::try_from(expected_ordinal).map_err(|_| {
                corrupt_definition("connector table definition schema ordinal does not fit u32")
            })?;
            if column.field_ordinal != expected_ordinal {
                return Err(corrupt_definition(
                    "connector table definition contains a duplicate or misaligned schema ordinal",
                ));
            }
            let field = schema.field(column.field_ordinal as usize);
            if column.nullable != field.is_nullable() {
                return Err(corrupt_definition(
                    "connector table definition nullability does not match the frozen schema",
                ));
            }
            bytes = bytes.saturating_add(column.comment.as_ref().map_or(0, |value| value.len()));
            bytes = bytes.saturating_add(validate_definition_type(&column.data_type, 1)?);
        }
        if bytes > context.max_total_payload_bytes() {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::ResourceExhausted,
                "connector table definition exceeds the request total payload budget",
            ));
        }

        Ok(Self {
            columns,
            table_comment,
        })
    }

    pub fn columns(&self) -> &[ConnectorTableDefinitionColumn] {
        &self.columns
    }

    pub fn table_comment(&self) -> Option<&str> {
        self.table_comment.as_deref()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty() && self.table_comment.is_none()
    }
}

fn validate_definition_type(
    data_type: &ConnectorTableDefinitionType,
    depth: usize,
) -> Result<usize, ConnectorError> {
    if depth > novarocks_type_contract::MAX_VALUE_TYPE_DEPTH {
        return Err(corrupt_definition(format!(
            "connector table definition: {}",
            novarocks_type_contract::ValueTypeError::TooDeep,
        )));
    }

    let mut bytes = TABLE_DEFINITION_TYPE_NODE_BYTES;
    match data_type {
        ConnectorTableDefinitionType::Decimal { precision, scale } => {
            if !(1..=38).contains(precision) || scale > precision {
                return Err(corrupt_definition(
                    "connector table definition contains an invalid decimal type",
                ));
            }
        }
        ConnectorTableDefinitionType::Binary {
            fixed_length: Some(length),
        } if *length == 0 => {
            return Err(corrupt_definition(
                "connector table definition contains a zero fixed-binary length",
            ));
        }
        ConnectorTableDefinitionType::Array(element) => {
            bytes = bytes.saturating_add(validate_definition_type(element, depth + 1)?);
        }
        ConnectorTableDefinitionType::Map(key, value) => {
            bytes = bytes
                .saturating_add(validate_definition_type(key, depth + 1)?)
                .saturating_add(validate_definition_type(value, depth + 1)?);
        }
        ConnectorTableDefinitionType::Struct(fields) => {
            let mut names = std::collections::BTreeSet::new();
            for field in fields {
                let normalized = field.name.trim().to_ascii_lowercase();
                if normalized.is_empty() || !names.insert(normalized) {
                    return Err(corrupt_definition(
                        "connector table definition contains an empty or duplicate struct field",
                    ));
                }
                bytes = bytes
                    .saturating_add(field.name.len())
                    .saturating_add(validate_definition_type(&field.data_type, depth + 1)?);
            }
        }
        _ => {}
    }
    Ok(bytes)
}

fn corrupt_definition(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(super::ConnectorErrorKind::CorruptData, message)
}

/// Non-type facts published with one exact catalog load. Source IDs, defaults,
/// visibility and definition/display facts never supply missing execution types.
#[derive(Clone)]
pub struct ConnectorTableMetadataHeader {
    pub identity: ConnectorTableIdentity,
    pub planning_facts: ConnectorTablePlanningFacts,
    pub definition_facts: ConnectorTableDefinitionFacts,
    pub version: Option<Bytes>,
    pub statistics_data_version: Option<StatisticsDataVersion>,
    pub table: ConnectorTableHandle,
}

/// A named SQL relation derived from the same immutable table observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDerivedView {
    pub name: Arc<str>,
    pub definition: super::ConnectorViewDefinition,
}

#[derive(Clone)]
pub struct ConnectorTableMetadata {
    pub identity: ConnectorTableIdentity,
    format_schema: SchemaRef,
    execution_schema: novarocks_connector_contract::ConnectorReadExecutionSchema,
    pub planning_facts: ConnectorTablePlanningFacts,
    pub definition_facts: ConnectorTableDefinitionFacts,
    pub version: Option<Bytes>,
    pub statistics_data_version: Option<StatisticsDataVersion>,
    pub table: ConnectorTableHandle,
    source_read_facts: Option<super::ConnectorProcessLocalPayload>,
    derived_view: Option<Arc<ConnectorDerivedView>>,
    _source_storage: novarocks_type_contract::ValueTypeStorageLifetime,
}
impl ConnectorTableMetadata {
    pub fn with_derived_view(mut self, view: Arc<ConnectorDerivedView>) -> Self {
        self.derived_view = Some(view);
        self
    }

    pub fn derived_view(&self) -> Option<&ConnectorDerivedView> {
        self.derived_view.as_deref()
    }

    /// Immutable Provider facts from this exact observation, retained only in
    /// this process. They may describe frozen metadata and non-secret renewal
    /// provenance, but must not hold FileIO, credentials, a running Future or
    /// a resource owner. Facts grant no access; reads obtain their own access.
    pub fn with_source_read_facts(mut self, facts: super::ConnectorProcessLocalPayload) -> Self {
        self.source_read_facts = Some(facts);
        self
    }
    pub fn source_read_facts(&self) -> Option<&super::ConnectorProcessLocalPayload> {
        self.source_read_facts.as_ref()
    }
    pub fn schema(&self) -> &arrow::datatypes::Schema {
        &self.format_schema
    }
    pub fn format_schema(&self) -> &arrow::datatypes::Schema {
        &self.format_schema
    }
    pub fn execution_schema(&self) -> &novarocks_connector_contract::ConnectorReadExecutionSchema {
        &self.execution_schema
    }
    pub fn try_new_typed(
        header: ConnectorTableMetadataHeader,
        format_schema: SchemaRef,
        execution_schema: novarocks_connector_contract::ConnectorReadExecutionSchema,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<Self, novarocks_connector_contract::PureProviderCompileError<ConnectorError>> {
        Self::try_new_with_read_projection(
            header,
            format_schema,
            execution_schema,
            None,
            creation,
            |_, _, _, _| Ok(false),
        )
    }

    /// Check format and writer storage against the original binding. The
    /// provider proves any format conversion against its declaration. An
    /// original schema also supplies proof of a plain Fixed read projection.
    pub fn try_new_with_read_projection(
        header: ConnectorTableMetadataHeader,
        format_schema: SchemaRef,
        execution_schema: novarocks_connector_contract::ConnectorReadExecutionSchema,
        original_schema: Option<&novarocks_connector_contract::ConnectorReadExecutionSchema>,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
        mut matches_projection: impl FnMut(
            usize,
            &arrow::datatypes::DataType,
            &novarocks_type_contract::FunctionValueType,
            &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            bool,
            novarocks_connector_contract::PureProviderCompileError<ConnectorError>,
        >,
    ) -> Result<Self, novarocks_connector_contract::PureProviderCompileError<ConnectorError>> {
        creation.work(1)?;
        let count = format_schema.fields().len();
        if count != execution_schema.bindings().len()
            || original_schema.is_some_and(|schema| schema.bindings().len() != count)
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "catalog source/execution schema field counts differ",
            )
            .into());
        }
        for (ordinal, source) in format_schema.fields().iter().enumerate() {
            let target = &execution_schema.schema().fields()[ordinal];
            let binding = &execution_schema.bindings()[ordinal];
            creation.work(source.name().len() + target.name().len() + 1)?;
            if source.name() != target.name() || source.is_nullable() != binding.nullable() {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::InvalidRequest,
                    "catalog source/execution field name or NULL contract differs",
                )
                .into());
            }
            let read = binding.typed_binding().borrowed();
            let original_binding = if let Some(original) = original_schema {
                let original_field = &original.schema().fields()[ordinal];
                creation.work(original_field.name().len() + source.name().len() + 1)?;
                let storage = original.bindings()[ordinal].typed_binding().borrowed();
                let matches_read =
                    storage.matches_catalog_read_projection_observed(read, || creation.work(1))?;
                if original_field.name() != source.name() || !matches_read {
                    return Err(ConnectorError::new(
                        super::ConnectorErrorKind::InvalidRequest,
                        "catalog execution declaration differs from its checked fixed byte projection",
                    )
                    .into());
                }
                &original.bindings()[ordinal]
            } else {
                binding
            };
            let original = original_binding.typed_binding().borrowed();
            if let Some(input) = header
                .planning_facts
                .column_facts()
                .get(ordinal)
                .and_then(|fact| fact.write_input())
            {
                let input_value = input.execution_type().ok_or_else(|| {
                    ConnectorError::new(
                        super::ConnectorErrorKind::InvalidRequest,
                        "catalog write input lacks its complete declaration",
                    )
                })?;
                let storage_matches = input
                    .storage_type()
                    .unwrap_or(input_value)
                    .typed_binding()
                    .borrowed()
                    .exactly_equals_observed(original, || {
                        creation.work(1).map_err(CatalogLayoutError::Caller)
                    })
                    .map_err(CatalogLayoutError::into_failure)?;
                let read_matches = if original_schema.is_some()
                    && !read.exactly_equals_observed(original, || creation.work(1))?
                {
                    input_value
                        .typed_binding()
                        .borrowed()
                        .same_declaration_across_byte_layouts_observed(read, || creation.work(1))?
                } else {
                    true
                };
                if !storage_matches || !read_matches {
                    return Err(ConnectorError::new(super::ConnectorErrorKind::InvalidRequest,
                        "catalog writer declaration differs from its original storage or checked read binding").into());
                }
            }
            let same = novarocks_type_contract::value_layout_matches_carrier_observed(
                original_binding.typed_binding().layout(),
                source.data_type(),
                |units| creation.work(units).map_err(CatalogLayoutError::Caller),
            )
            .map_err(CatalogLayoutError::into_failure)?;
            if !same
                && !matches_projection(ordinal, source.data_type(), original_binding, creation)?
            {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::InvalidRequest,
                    "catalog source/execution normalized layouts differ",
                )
                .into());
            }
        }
        Ok(Self {
            identity: header.identity,
            format_schema,
            execution_schema,
            planning_facts: header.planning_facts,
            definition_facts: header.definition_facts,
            version: header.version,
            statistics_data_version: header.statistics_data_version,
            table: header.table,
            source_read_facts: None,
            derived_view: None,
            _source_storage: creation.storage(),
        })
    }
}
#[derive(Debug)]
enum CatalogLayoutError {
    Caller(novarocks_connector_contract::PureProviderCompileError<ConnectorError>),
    Source(novarocks_type_contract::ValueTypeError),
}
impl From<novarocks_type_contract::ValueTypeError> for CatalogLayoutError {
    fn from(cause: novarocks_type_contract::ValueTypeError) -> Self {
        Self::Source(cause)
    }
}
impl CatalogLayoutError {
    fn into_failure(
        self,
    ) -> novarocks_connector_contract::PureProviderCompileError<ConnectorError> {
        match self {
            Self::Caller(cause) => cause,
            Self::Source(cause) => ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                format!("invalid catalog source carrier: {cause}"),
            )
            .into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorTableResolution {
    StrictBaseTable,
    ProviderReadAlias,
    /// Read-only base-table metadata at one exact snapshot. The selected
    /// snapshot schema must be used before SQL binds columns or expands `*`.
    HistoricalSnapshot(i64),
}

#[derive(Clone)]
pub struct ConnectorNamespaceRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub context: ConnectorRequestContext,
}

#[derive(Clone)]
pub struct ConnectorTableRequest {
    pub table: ConnectorTableIdentity,
    pub resolution: ConnectorTableResolution,
    pub context: ConnectorRequestContext,
}

/// An ANALYZE capability check before collection starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorTableJobKind {
    Statistics,
}

#[derive(Clone)]
pub struct ConnectorTableJobAdmissionRequest {
    pub table: ConnectorTableIdentity,
    pub job: ConnectorTableJobKind,
    pub context: ConnectorRequestContext,
}

/// A current metadata binding paired with the provider's physical table object
/// identity from the same catalog observation.
#[derive(Clone)]
pub struct ConnectorTableObjectBinding {
    pub metadata: ConnectorTableMetadata,
    pub object_id: ConnectorTableObjectId,
}

/// Request to capture the current physical object identity for a logical table.
#[derive(Clone)]
pub struct ConnectorTableObjectCaptureRequest {
    pub table: ConnectorTableIdentity,
    pub resolution: ConnectorTableResolution,
    pub selector: ConnectorTableObjectSelector,
    pub context: ConnectorRequestContext,
}

/// Request to bind a logical table only if it remains the expected physical
/// object. The expected object ID is never optional.
#[derive(Clone)]
pub struct ConnectorTableObjectRebindRequest {
    pub table: ConnectorTableIdentity,
    pub expected_object_id: ConnectorTableObjectId,
    pub resolution: ConnectorTableResolution,
    pub selector: ConnectorTableObjectSelector,
    pub context: ConnectorRequestContext,
}

/// Enumerate one namespace's tables. The provider returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListTablesRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

/// Enumerate one catalog's namespaces. The provider returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListNamespacesRequest {
    pub instance_id: ConnectorInstanceId,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

#[derive(Clone)]
pub struct ConnectorReadReferenceFactsRequest {
    pub table: ConnectorTableIdentity,
    pub context: ConnectorRequestContext,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadReferenceKind {
    Branch,
    Tag,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadNamedReference {
    pub name: Arc<str>,
    pub kind: ConnectorReadReferenceKind,
    pub snapshot_id: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadSnapshotLogEntry {
    pub snapshot_id: i64,
    pub timestamp_millis: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadReferenceFacts {
    snapshot_ids: Vec<i64>,
    snapshot_log: Vec<ConnectorReadSnapshotLogEntry>,
    named_references: Vec<ConnectorReadNamedReference>,
    current_snapshot_id: Option<i64>,
}

impl ConnectorReadReferenceFacts {
    pub fn try_new(
        mut snapshot_ids: Vec<i64>,
        mut snapshot_log: Vec<ConnectorReadSnapshotLogEntry>,
        mut named_references: Vec<ConnectorReadNamedReference>,
        current_snapshot_id: Option<i64>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        snapshot_ids.sort_unstable();
        if snapshot_ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector read reference facts contain duplicate snapshot IDs",
            ));
        }

        let contains_snapshot = |snapshot_id| snapshot_ids.binary_search(&snapshot_id).is_ok();
        if current_snapshot_id.is_some_and(|snapshot_id| !contains_snapshot(snapshot_id)) {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector read reference facts current snapshot is not listed",
            ));
        }

        snapshot_log.sort_by_key(|entry| (entry.timestamp_millis, entry.snapshot_id));
        if snapshot_log
            .iter()
            .any(|entry| !contains_snapshot(entry.snapshot_id))
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector read reference facts snapshot log references an unknown snapshot",
            ));
        }
        if snapshot_log.windows(2).any(|pair| {
            pair[0].timestamp_millis == pair[1].timestamp_millis
                && pair[0].snapshot_id == pair[1].snapshot_id
        }) {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::CorruptData,
                "connector read reference facts contain duplicate snapshot-log entries",
            ));
        }

        named_references.sort_by(|left, right| left.name.cmp(&right.name));
        let mut previous_name: Option<&str> = None;
        for reference in &named_references {
            if reference.name.is_empty() || !contains_snapshot(reference.snapshot_id) {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::CorruptData,
                    "connector read reference facts contain an invalid named reference",
                ));
            }
            if previous_name == Some(reference.name.as_ref()) {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::CorruptData,
                    "connector read reference facts contain duplicate named references",
                ));
            }
            previous_name = Some(reference.name.as_ref());
        }

        let bytes = snapshot_ids
            .len()
            .saturating_mul(std::mem::size_of::<i64>())
            + snapshot_log
                .len()
                .saturating_mul(2 * std::mem::size_of::<i64>())
            + named_references.iter().fold(0usize, |total, reference| {
                total
                    .saturating_add(reference.name.len())
                    .saturating_add(std::mem::size_of::<i64>())
                    .saturating_add(1)
            })
            + usize::from(current_snapshot_id.is_some()) * std::mem::size_of::<i64>();
        if bytes > context.max_total_payload_bytes() {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::ResourceExhausted,
                "connector read reference facts exceed request total payload budget",
            ));
        }

        Ok(Self {
            snapshot_ids,
            snapshot_log,
            named_references,
            current_snapshot_id,
        })
    }

    pub fn snapshot_ids(&self) -> &[i64] {
        &self.snapshot_ids
    }

    pub fn snapshot_log(&self) -> &[ConnectorReadSnapshotLogEntry] {
        &self.snapshot_log
    }

    pub fn named_references(&self) -> &[ConnectorReadNamedReference] {
        &self.named_references
    }

    pub const fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
}

/// The completed physical observation of one table load. This value contains
/// provider facts only: no callback, pending I/O future, or schema observer.
/// It is consumed once by the same provider's synchronous schema author.
/// Allocating this carrier grants no resource capacity.
pub struct ConnectorTablePreparation {
    owner: ConnectorInstanceId,
    facts: Box<dyn std::any::Any + Send + Sync>,
}

impl ConnectorTablePreparation {
    pub fn new<T: std::any::Any + Send + Sync>(owner: ConnectorInstanceId, facts: T) -> Self {
        Self {
            owner,
            facts: Box::new(facts),
        }
    }

    /// Providers must also validate their private exact-generation fence.
    pub fn into_facts<T: std::any::Any + Send + Sync>(
        self,
        owner: &ConnectorInstanceId,
    ) -> Result<T, ConnectorError> {
        if &self.owner != owner {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "table preparation belongs to another connector instance",
            ));
        }
        self.facts.downcast::<T>().map(|facts| *facts).map_err(|_| {
            ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "table preparation belongs to another provider author",
            )
        })
    }
}

impl std::fmt::Debug for ConnectorTablePreparation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorTablePreparation")
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

pub type ConnectorTablePreparationFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<ConnectorTablePreparation, ConnectorError>>
            + Send
            + 'a,
    >,
>;

pub type ConnectorTableObjectSnapshotFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
            > + Send
            + 'a,
    >,
>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorMvSourceWindow {
    Equivalent,
    Advanced,
    Unproven,
}

pub trait ConnectorMetadata: Send + Sync {
    /// Project managed document envelopes from the retained original Current
    /// metadata. Ordinary tables have no keyed management documents.
    fn project_current_keyed_documents(
        &self,
        _table: &ConnectorTableMetadata,
        _planning: &super::ConnectorControlPlanningPin,
        _context: &ConnectorRequestContext,
    ) -> Result<Option<super::KeyedDocumentView>, ConnectorError> {
        Ok(None)
    }

    /// Project visible DDL properties from the same table observation as its schema.
    /// No second table lookup or access to the raw property map is implied.
    fn table_definition_properties(
        &self,
        _table: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<Vec<(String, super::DdlPropertyValue)>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose table definition properties",
        ))
    }

    /// Display the actual properties of an observed MV storage table.
    /// Keep MV-only property vocabulary out of ordinary table DDL.
    fn mv_storage_definition_properties(
        &self,
        table: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<Vec<(String, super::DdlPropertyValue)>, ConnectorError> {
        self.table_definition_properties(table, context)
    }

    /// Read-only feasibility of retaining an MV storage table's exact
    /// partition and sort declarations with the public result columns.
    fn validate_mv_storage_properties(
        &self,
        _table: &ConnectorTableMetadata,
        _columns: &[super::ConnectorColumnDefinition],
        _output_types: &[novarocks_type_contract::ValueTypeRef],
        _context: &ConnectorRequestContext,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose MV storage property feasibility",
        ))
    }

    /// Pure initial read routes from this exact retained metadata generation.
    /// These facts grant no I/O, mutation, or publication authority.
    fn read_planning_initial_dependencies(
        &self,
    ) -> Result<Vec<super::SharedDependency>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata has no original read planning dependency facts",
        ))
    }

    /// Pure selected first-party metadata CPU author, authenticated with the
    /// original planning pin before any closed phase is accepted.
    fn provider_metadata_cpu_author(
        &self,
    ) -> Option<(super::ConnectorProviderBindingKey, std::any::TypeId)> {
        None
    }

    /// Capture the binding and current snapshot from ONE original metadata
    /// observation and selected CPU phase. Snapshot is an actual Provider fact,
    /// never a second catalog lookup or an interpretation of the opaque token.
    /// The caller keeps the original CPU owner through actual exit.
    fn capture_table_object_with_snapshot_cpu(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: Arc<dyn super::ProviderMetadataCpuPort>,
    ) -> ConnectorTableObjectSnapshotFuture<'_> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no governed original snapshot binding author",
            ))
        })
    }

    /// Install the original capture Source in the caller's stable receiver
    /// before the returned Future may poll a catalog or CPU author. The caller
    /// retains this receiver AND that same Future through actual exit; neither
    /// the opaque owner nor this method grants a CPU factory or Root authority.
    fn capture_table_object_with_snapshot_cpu_in<'a>(
        &'a self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: &'a Arc<dyn super::ProviderMetadataCpuPort>,
        _owner: &'a mut Option<super::ConnectorProcessLocalPayload>,
    ) -> ConnectorTableObjectSnapshotFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no original capture receiver author",
            ))
        })
    }

    fn instance_id(&self) -> &ConnectorInstanceId;

    /// Await the original provider's real I/O before borrowing any synchronous
    /// schema-creation observer. No implementation may call the legacy joining
    /// load as an async fallback.
    fn prepare_table(&self, request: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not support asynchronous table preparation",
            ))
        })
    }

    /// Capability for broad catalog discovery. An exact request still calls
    /// the original preparation so its provider returns any typed refusal.
    fn supports_table_discovery(&self) -> bool {
        false
    }

    /// Whether a direct name probe would preserve this exact SQL metadata key.
    /// Other spellings are matched against the original bounded inventory.
    fn can_probe_discovery_name(&self, _name: &str) -> bool {
        false
    }

    /// Project only requested discovery facts from one original catalog load.
    /// Discovery does not author scan, write or statistics capabilities.
    fn discover_table_async(
        &self,
        _request: ConnectorTableRequest,
        _projection: super::DiscoveryProjection,
        _cpu: Arc<dyn super::ProviderMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<super::DiscoveredRelation, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not expose table discovery metadata",
            ))
        })
    }

    /// Capture the original base source with the complete snapshot inventory
    /// required to distinguish an absent historical endpoint from an unloaded
    /// one. Ordinary metadata preparation keeps its own selection contract.
    /// The same create_prepared_table author materializes this observation.
    fn prepare_source_table(
        &self,
        request: ConnectorTableRequest,
    ) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not support complete source table observation",
            ))
        })
    }

    /// Complete snapshot preparation for a synchronous catalog caller.
    /// A supplied observation must be supplemented at its original revision.
    fn prepare_complete_table_observation_sync(
        &self,
        _request: ConnectorTableRequest,
        _original: Option<&ConnectorTableMetadata>,
    ) -> Result<ConnectorTablePreparation, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector has no synchronous complete table observation",
        ))
    }

    /// Reference facts and whether the held observation covers all snapshots.
    fn observed_read_references(
        &self,
        _original: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose references from the original observation",
        ))
    }

    /// Supplement the held metadata revision under the original request.
    /// The returned preparation has complete snapshot coverage. A response
    /// that cannot prove the held revision must not confer new authority.
    fn complete_table_observation<'a>(
        &'a self,
        _original: &'a ConnectorTableMetadata,
        _context: ConnectorRequestContext,
    ) -> ConnectorTablePreparationFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector cannot complete the original table observation",
            ))
        })
    }

    /// Project an already selected historical snapshot without catalog I/O.
    fn create_observed_snapshot(
        &self,
        _original: &ConnectorTableMetadata,
        _snapshot_id: i64,
        _context: &ConnectorRequestContext,
        _creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_contract::PureProviderCompileError<ConnectorError>,
    > {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector cannot derive a snapshot from the original observation",
        )
        .into())
    }

    /// Create the same public schema and opaque handle from already observed
    /// facts. This stage performs no external I/O and retains no observer.
    fn create_prepared_table(
        &self,
        preparation: ConnectorTablePreparation,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_contract::PureProviderCompileError<ConnectorError>,
    > {
        let _ = (preparation, creation);
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not support prepared table schema creation",
        )
        .into())
    }

    /// Admit ANALYZE before any external mutation is created.
    fn admit_table_job(
        &self,
        _request: ConnectorTableJobAdmissionRequest,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support table job admission",
        ))
    }

    /// Derive a process-independent semantic revision from this exact admitted
    /// table handle and selector. Providers must not perform another catalog
    /// lookup here: the result has to describe the same metadata observation
    /// carried by `table`.
    fn exact_semantic_revision(
        &self,
        _table: &ConnectorTableHandle,
        _selector: ConnectorReadSelector,
    ) -> Result<super::ConnectorExactSemanticRevision, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not expose stable exact semantic revisions",
        ))
    }

    /// Prove a data-preserving replace-only chain from two exact revisions on
    /// the original observed table. This must use retained metadata and may
    /// decline if history is incomplete. Row interpretation is a separate proof.
    fn proves_replace_only_source_window(
        &self,
        _observed: &ConnectorTableMetadata,
        _from: &super::ConnectorExactSemanticRevision,
        _to: &super::ConnectorExactSemanticRevision,
        _context: &ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        Ok(false)
    }

    /// Distinguish a verified data change from an unproven relation between
    /// a materialized input and the current read of the same table.
    fn mv_source_window_relation(
        &self,
        observed: &ConnectorTableMetadata,
        from: &super::ConnectorExactSemanticRevision,
        to: &super::ConnectorExactSemanticRevision,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorMvSourceWindow, ConnectorError> {
        self.proves_replace_only_source_window(observed, from, to, context)
            .map(|equivalent| {
                if equivalent {
                    ConnectorMvSourceWindow::Equivalent
                } else {
                    ConnectorMvSourceWindow::Unproven
                }
            })
    }

    /// Interpret a provider-issued exact revision against the same frozen
    /// table handle used for scan planning. The provider must reject a stale,
    /// foreign, or unreadable revision before returning a typed selector.
    fn read_selector_from_exact_revision(
        &self,
        _table: &ConnectorTableHandle,
        _revision: &super::ConnectorExactSemanticRevision,
    ) -> Result<ConnectorReadSelector, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not admit exact-revision read selectors",
        ))
    }

    fn list_namespaces(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support namespace enumeration",
        ))
    }

    fn list_namespaces_async(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>, ConnectorError>>
    {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no async namespace listing",
            ))
        })
    }
    fn list_tables_async(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorTableIdentity>, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no async table listing",
            ))
        })
    }

    fn namespace_exists(&self, request: ConnectorNamespaceRequest) -> Result<bool, ConnectorError>;

    /// Probe the provider's original namespace observation without joining it.
    fn namespace_exists_async(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous namespace existence",
            ))
        })
    }

    fn table_exists(&self, request: ConnectorTableRequest) -> Result<bool, ConnectorError>;

    /// Await the provider's original existence probe without a joining bridge.
    fn table_exists_async(
        &self,
        request: ConnectorTableRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous table existence",
            ))
        })
    }

    fn list_tables(
        &self,
        request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError>;

    fn read_reference_facts(
        &self,
        _request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support read reference facts",
        ))
    }

    /// Observe the same frozen reference facts before synchronous SQL projection.
    fn read_reference_facts_async(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorReadReferenceFacts, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous read reference facts",
            ))
        })
    }

    /// Capture a current metadata binding and its provider-owned physical object
    /// identity. Providers that cannot prove a cross-version-stable identity
    /// must reject this explicitly instead of synthesizing one from a logical
    /// name or version token.
    fn capture_table_object_binding(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support physical table object binding",
        ))
    }

    /// Capture the same physical object after real asynchronous observation.
    /// An implementation must not call its synchronous joining capture here.
    fn capture_table_object_binding_async(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous physical table object binding",
            ))
        })
    }

    /// Rebind a logical table to its current metadata only when it still denotes
    /// the expected physical object. A replacement or missing target must use
    /// `ConnectorTableObjectBindingFailure`, never an untyped message match.
    fn rebind_table_object_binding(
        &self,
        _request: ConnectorTableObjectRebindRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support physical table object rebinding",
        ))
    }

    /// Rebind the same physical object after real asynchronous observation.
    /// An implementation must not call its synchronous joining rebind here.
    fn rebind_table_object_binding_async(
        &self,
        _request: ConnectorTableObjectRebindRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous physical table object rebinding",
            ))
        })
    }

    /// Reobserve the current physical object using the caller's original CPU source.
    /// Missing/replaced facts remain distinct from an ordinary provider error.
    fn rebind_table_object_with_cpu(
        &self,
        request: ConnectorTableObjectRebindRequest,
        cpu: Arc<dyn super::ProviderMetadataCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let expected = request.expected_object_id;
            let (binding, _) = self
                .capture_table_object_with_snapshot_cpu(
                    ConnectorTableObjectCaptureRequest {
                        table: request.table,
                        resolution: request.resolution,
                        selector: request.selector,
                        context: request.context,
                    },
                    cpu,
                )
                .await
                .map_err(|error| {
                    if error.kind() == super::ConnectorErrorKind::NotFound {
                        ConnectorError::table_object_binding(
                            super::ConnectorTableObjectBindingFailure::Missing,
                            "table no longer resolves for its original physical object binding",
                        )
                    } else {
                        error
                    }
                })?;
            if binding.object_id != expected {
                return Err(ConnectorError::table_object_binding(
                    super::ConnectorTableObjectBindingFailure::Replaced,
                    "table no longer matches its original physical object binding",
                ));
            }
            Ok(binding)
        })
    }

    /// Statistics-only schema creation with the same original scoped CPU.
    /// No implementation may fall back to an unqualified synchronous creator.
    fn capture_table_object_binding_for_statistics_async(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: Arc<dyn super::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no scoped Statistics binding creator",
            ))
        })
    }

    /// Statistics-only schema creation with the same original scoped CPU.
    /// No implementation may fall back to an unqualified synchronous creator.
    fn rebind_table_object_binding_for_statistics_async(
        &self,
        _request: ConnectorTableObjectRebindRequest,
        _cpu: Arc<dyn super::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no scoped Statistics binding creator",
            ))
        })
    }

    fn load_table(
        &self,
        request: ConnectorTableRequest,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_contract::PureProviderCompileError<ConnectorError>,
    >;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn prepared_table_facts_exit_once_on_wrong_owner_or_wrong_author() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Facts(Arc<AtomicUsize>);
        impl Drop for Facts {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let owner = ConnectorInstanceId::parse("prepared-owner").unwrap();
        let other = ConnectorInstanceId::parse("other-owner").unwrap();
        let exits = Arc::new(AtomicUsize::new(0));
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        assert!(preparation.into_facts::<Facts>(&other).is_err());
        assert_eq!(exits.load(Ordering::SeqCst), 1);
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        assert!(preparation.into_facts::<()>(&owner).is_err());
        assert_eq!(exits.load(Ordering::SeqCst), 2);
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        let facts = preparation.into_facts::<Facts>(&owner).unwrap();
        assert_eq!(exits.load(Ordering::SeqCst), 2);
        drop(facts);
        assert_eq!(exits.load(Ordering::SeqCst), 3);
    }

    fn typed_catalog_header() -> ConnectorTableMetadataHeader {
        let instance_id = ConnectorInstanceId::parse("typed-catalog").unwrap();
        ConnectorTableMetadataHeader {
            identity: ConnectorTableIdentity {
                instance_id: instance_id.clone(),
                namespace: "db".into(),
                table: "t".into(),
            },
            planning_facts: ConnectorTablePlanningFacts::empty(),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(instance_id, Bytes::from_static(b"typed-table"))
                .unwrap(),
        }
    }
    fn typed_catalog_execution(
        storage: novarocks_type_contract::ValueTypeStorageLifetime,
    ) -> novarocks_connector_contract::ConnectorReadExecutionSchema {
        use novarocks_type_contract::{
            FunctionValueType, ValueLayout, ValueLogicalType, ValueTypeRef,
        };
        let layout = ValueLayout::try_new(&DataType::Binary, storage.clone()).unwrap();
        let semantic = ValueTypeRef::try_from_declared_arrow(
            &DataType::Binary,
            true,
            ValueLogicalType::Physical,
            storage.clone(),
        )
        .unwrap();
        let binding = FunctionValueType::try_from_value(semantic, layout).unwrap();
        novarocks_connector_contract::ConnectorReadExecutionSchema::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                DataType::Binary,
                true,
            )])),
            vec![binding].into_boxed_slice(),
            storage,
        )
        .unwrap()
    }
    #[test]
    fn catalog_metadata_keeps_full_binding_and_creator_without_attribute_hydration() {
        use novarocks_type_contract::{
            ValueLogicalType, ValueTypeStorageHold, ValueTypeStorageLifetime,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Hold(Arc<AtomicUsize>);
        impl ValueTypeStorageHold for Hold {}
        impl Drop for Hold {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let exits = Arc::new(AtomicUsize::new(0));
        let storage = ValueTypeStorageLifetime::held(Arc::new(Hold(exits.clone())));
        let execution = typed_catalog_execution(storage.clone());
        let source = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Binary, true).with_metadata(
                std::collections::HashMap::from([(
                    novarocks_type_contract::NR_LOGICAL_TYPE_KEY.into(),
                    "hll".into(),
                )]),
            ),
        ]));
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
            storage.clone(),
            &mut request,
            &mut work,
        );
        let metadata = ConnectorTableMetadata::try_new_typed(
            typed_catalog_header(),
            source,
            execution,
            &mut creation,
        )
        .unwrap();
        assert_eq!(
            metadata
                .execution_schema()
                .binding(0)
                .unwrap()
                .logical_type(),
            ValueLogicalType::Physical
        );
        assert_eq!(
            metadata.schema().field(0).metadata()[novarocks_type_contract::NR_LOGICAL_TYPE_KEY],
            "hll"
        );
        let independent = metadata.execution_schema().binding(0).unwrap().clone();
        drop((metadata, creation, storage));
        assert_eq!(exits.load(Ordering::SeqCst), 0);
        drop(independent);
        assert_eq!(exits.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn catalog_metadata_rejects_actual_name_null_and_layout_drift() {
        use novarocks_type_contract::ValueTypeStorageLifetime;
        for source in [
            Field::new("other", DataType::Binary, true),
            Field::new("payload", DataType::Binary, false),
            Field::new("payload", DataType::Utf8, true),
        ] {
            let mut request = |_| Ok(());
            let mut work = |_| Ok(());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
            let result = ConnectorTableMetadata::try_new_typed(
                typed_catalog_header(),
                Arc::new(Schema::new(vec![source])),
                typed_catalog_execution(ValueTypeStorageLifetime::pure()),
                &mut creation,
            );
            assert!(
                matches!(result, Err(novarocks_connector_contract::PureProviderCompileError::Provider(ref cause)) if cause.kind()==super::super::ConnectorErrorKind::InvalidRequest)
            );
        }
    }

    #[test]
    fn catalog_metadata_checks_fixed_byte_projection_against_original_domain_and_width() {
        use novarocks_type_contract::{
            FunctionValueType, ValueLogicalType, ValueTypeStorageLifetime,
        };
        let storage = ValueTypeStorageLifetime::pure();
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
            storage.clone(),
            &mut request,
            &mut work,
        );
        let format = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::FixedSizeBinary(16),
            true,
        )]));
        for (width, domain, accepted) in [
            (16, ValueLogicalType::Physical, true),
            (4, ValueLogicalType::Physical, false),
            (16, ValueLogicalType::Uuid, false),
            (16, ValueLogicalType::LargeInt, false),
        ] {
            let carrier = DataType::FixedSizeBinary(width);
            let original = novarocks_connector_contract::ConnectorReadExecutionSchema::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    carrier.clone(),
                    true,
                )])),
                vec![FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap()]
                    .into_boxed_slice(),
                storage.clone(),
            )
            .unwrap();
            let result = ConnectorTableMetadata::try_new_with_read_projection(
                typed_catalog_header(),
                format.clone(),
                typed_catalog_execution(storage.clone()),
                Some(&original),
                &mut creation,
                |_, _, _, _| Ok(false),
            );
            if accepted {
                let metadata = result.unwrap();
                assert_eq!(
                    metadata.format_schema().field(0).data_type(),
                    &DataType::FixedSizeBinary(16)
                );
                assert_eq!(
                    metadata.execution_schema().binding(0).unwrap().data_type(),
                    &DataType::Binary
                );
            } else {
                assert!(
                    result.is_err(),
                    "accepted an invalid source domain or width"
                );
            }
        }
    }
    #[test]
    fn catalog_metadata_keeps_nested_fixed_read_view_and_offsets_writer() {
        use novarocks_type_contract::{FunctionValueType, ValueTypeStorageLifetime};

        let fixed = DataType::FixedSizeBinary(4);
        let struct_type = |payload, text, nullable| {
            DataType::Struct(
                vec![
                    Field::new("fixed", payload, nullable),
                    Field::new("label", text, true),
                ]
                .into(),
            )
        };
        let format = Arc::new(Schema::new(vec![Field::new(
            "payload",
            struct_type(fixed.clone(), DataType::Utf8, false),
            true,
        )]));
        let storage = ValueTypeStorageLifetime::pure();
        let execution = |data_type: DataType| {
            novarocks_connector_contract::ConnectorReadExecutionSchema::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    data_type.clone(),
                    true,
                )])),
                vec![FunctionValueType::new(data_type, true)].into_boxed_slice(),
                storage.clone(),
            )
            .unwrap()
        };
        let original = execution(format.field(0).data_type().clone());
        let write_type = struct_type(DataType::Binary, DataType::Utf8View, false);
        let write = super::super::ConnectorWriteFieldRequest::try_new_typed(
            Field::new("payload", write_type.clone(), true),
            FunctionValueType::new(write_type, true),
        )
        .unwrap()
        .with_storage_type(original.binding(0).unwrap().clone())
        .unwrap();
        let planning_facts = ConnectorTablePlanningFacts::try_new(
            &format,
            vec![ordinary_fact(0).with_write_input(Some(write.clone()))],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(8_192),
        )
        .unwrap();

        for (nullable, accepted) in [(false, true), (true, false)] {
            let mut header = typed_catalog_header();
            header.planning_facts = planning_facts.clone();
            let mut request = |_| Ok(());
            let mut work = |_| Ok(());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                storage.clone(),
                &mut request,
                &mut work,
            );
            let read = execution(struct_type(
                DataType::BinaryView,
                DataType::Utf8View,
                nullable,
            ));
            let result = ConnectorTableMetadata::try_new_with_read_projection(
                header,
                format.clone(),
                read.clone(),
                Some(&original),
                &mut creation,
                |_, _, _, _| Ok(false),
            );
            if accepted {
                let actual = result.unwrap();
                assert_eq!(actual.execution_schema(), &read);
                assert_eq!(actual.format_schema(), format.as_ref());
                assert_eq!(
                    actual.planning_facts.column_facts()[0].write_input(),
                    Some(&write)
                );
            } else {
                assert!(result.is_err(), "accepted changed nested requiredness");
            }
        }
    }

    #[test]
    fn catalog_metadata_preserves_each_original_control_cause_before_source_work() {
        use novarocks_type_contract::{CompileControlError, ValueTypeStorageLifetime};
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let mut request = |_| panic!("validation creates no new holder");
            let mut work = |_| Err(cause.clone());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
            let result = ConnectorTableMetadata::try_new_typed(
                typed_catalog_header(),
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    DataType::Binary,
                    true,
                )])),
                typed_catalog_execution(ValueTypeStorageLifetime::pure()),
                &mut creation,
            );
            assert!(
                matches!(result, Err(novarocks_connector_contract::PureProviderCompileError::Control(actual)) if actual==cause)
            );
        }
    }

    #[test]
    fn materialized_view_target_property_keys_are_durable_spellings() {
        // These land in the target table's own metadata, so a rename does not
        // fail loudly on an existing table: the provider simply stops
        // recognizing the key and leaks the engine-owned column into SQL.
        // Change these only with a migration for tables already carrying them.
        assert_eq!(
            CONNECTOR_MV_APPLY_KEY_COLUMN_PROPERTY,
            "novarocks.mv.apply-key.column"
        );
        assert_eq!(
            CONNECTOR_MV_HIDDEN_COLUMNS_PROPERTY,
            "novarocks.mv.hidden-columns"
        );
    }

    struct MetadataWithoutObjectBinding {
        instance_id: ConnectorInstanceId,
    }

    impl ConnectorMetadata for MetadataWithoutObjectBinding {
        fn instance_id(&self) -> &ConnectorInstanceId {
            &self.instance_id
        }

        fn namespace_exists(
            &self,
            _request: ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            Ok(false)
        }

        fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            Ok(false)
        }

        fn list_tables(
            &self,
            _request: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            Ok(Vec::new())
        }

        fn load_table(
            &self,
            _request: ConnectorTableRequest,
            _creation: &mut crate::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_contract::PureProviderCompileError<ConnectorError>,
        > {
            Err(ConnectorError::new(
                super::super::ConnectorErrorKind::Unsupported,
                "test metadata does not load tables",
            )
            .into())
        }
    }

    #[test]
    fn table_job_admission_is_unsupported_unless_the_provider_implements_it() {
        let instance_id = ConnectorInstanceId::parse("job-admission").expect("instance");
        let metadata = MetadataWithoutObjectBinding {
            instance_id: instance_id.clone(),
        };
        assert_eq!(
            metadata
                .read_planning_initial_dependencies()
                .unwrap_err()
                .kind(),
            super::super::ConnectorErrorKind::Unsupported
        );
        {
            let job = ConnectorTableJobKind::Statistics;
            let error = metadata
                .admit_table_job(ConnectorTableJobAdmissionRequest {
                    table: ConnectorTableIdentity {
                        instance_id: instance_id.clone(),
                        namespace: Arc::from("db"),
                        table: Arc::from("table"),
                    },
                    job,
                    context: context(4_096),
                })
                .expect_err("default admission must fail closed");
            assert_eq!(error.kind(), super::super::ConnectorErrorKind::Unsupported);
        }
    }

    fn context(total_payload_bytes: usize) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            crate::connector::ConnectorStopOwner::new().view(),
            total_payload_bytes,
            total_payload_bytes,
        )
        .expect("valid connector request context")
    }

    #[test]
    fn stat2b_table_object_id_is_bounded_comparable_and_redacted() {
        let id = ConnectorTableObjectId::try_new(Bytes::from_static(b"physical-table"))
            .expect("non-empty bounded object ID");
        let same = ConnectorTableObjectId::try_new(Bytes::from_static(b"physical-table"))
            .expect("same object ID");
        assert_eq!(id, same);
        let debug = format!("{id:?}");
        assert!(debug.contains("len"));
        assert!(!debug.contains("physical-table"));

        let empty = ConnectorTableObjectId::try_new(Bytes::new()).expect_err("empty ID rejected");
        assert_eq!(
            empty.kind(),
            super::super::ConnectorErrorKind::InvalidRequest
        );
        let oversized = ConnectorTableObjectId::try_new(Bytes::from(vec![7; 257]))
            .expect_err("object ID above durable limit rejected");
        assert_eq!(
            oversized.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn stat2b_table_object_id_serde_preserves_raw_bytes_and_rejects_invalid_values() {
        let object_id = ConnectorTableObjectId::try_new(Bytes::from_static(&[0, 0xff, b'a']))
            .expect("bounded object ID");
        let encoded = serde_json::to_string(&object_id).expect("serialize object ID");
        let decoded: ConnectorTableObjectId =
            serde_json::from_str(&encoded).expect("deserialize object ID");
        assert_eq!(decoded, object_id);
        assert_eq!(decoded.as_bytes().as_ref(), &[0, 0xff, b'a']);

        let empty = serde_json::from_str::<ConnectorTableObjectId>("[]")
            .expect_err("empty object ID must fail closed");
        assert!(empty.to_string().contains("must not be empty"));

        let oversized = serde_json::to_string(&vec![7_u8; MAX_CONNECTOR_TABLE_OBJECT_ID_BYTES + 1])
            .expect("serialize oversized bytes");
        assert!(
            serde_json::from_str::<ConnectorTableObjectId>(&oversized).is_err(),
            "oversized object ID must fail closed"
        );
    }

    #[test]
    fn stat2b_optional_object_binding_methods_fail_explicitly() {
        let metadata = MetadataWithoutObjectBinding {
            instance_id: ConnectorInstanceId::parse("iceberg").expect("valid instance ID"),
        };
        let table = referenced_table();
        let capture =
            match metadata.capture_table_object_binding(ConnectorTableObjectCaptureRequest {
                table: table.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                selector: ConnectorTableObjectSelector::Current,
                context: context(1024),
            }) {
                Ok(_) => panic!("default capture must remain explicitly unsupported"),
                Err(error) => error,
            };
        assert_eq!(
            capture.kind(),
            super::super::ConnectorErrorKind::Unsupported
        );

        let rebind = match metadata.rebind_table_object_binding(ConnectorTableObjectRebindRequest {
            table,
            expected_object_id: ConnectorTableObjectId::try_new(Bytes::from_static(b"id"))
                .expect("bounded object ID"),
            resolution: ConnectorTableResolution::StrictBaseTable,
            selector: ConnectorTableObjectSelector::Current,
            context: context(1024),
        }) {
            Ok(_) => panic!("default rebind must remain explicitly unsupported"),
            Err(error) => error,
        };
        assert_eq!(rebind.kind(), super::super::ConnectorErrorKind::Unsupported);
    }

    #[test]
    fn spi5b_reference_facts_are_canonicalized_deterministically() {
        let facts = ConnectorReadReferenceFacts::try_new(
            vec![30, 10, 20],
            vec![
                ConnectorReadSnapshotLogEntry {
                    snapshot_id: 30,
                    timestamp_millis: 200,
                },
                ConnectorReadSnapshotLogEntry {
                    snapshot_id: 10,
                    timestamp_millis: 100,
                },
            ],
            vec![
                ConnectorReadNamedReference {
                    name: Arc::from("release"),
                    kind: ConnectorReadReferenceKind::Tag,
                    snapshot_id: 30,
                },
                ConnectorReadNamedReference {
                    name: Arc::from("main"),
                    kind: ConnectorReadReferenceKind::Branch,
                    snapshot_id: 20,
                },
            ],
            Some(20),
            &context(1024),
        )
        .expect("facts are valid");

        assert_eq!(facts.snapshot_ids(), &[10, 20, 30]);
        assert_eq!(facts.snapshot_log()[0].snapshot_id, 10);
        assert_eq!(facts.named_references()[0].name.as_ref(), "main");
        assert_eq!(facts.current_snapshot_id(), Some(20));
    }

    #[test]
    fn spi5b_reference_facts_reject_unknown_named_reference_snapshot() {
        let error = ConnectorReadReferenceFacts::try_new(
            vec![10],
            Vec::new(),
            vec![ConnectorReadNamedReference {
                name: Arc::from("main"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 20,
            }],
            None,
            &context(1024),
        )
        .expect_err("unknown named-reference snapshot is corrupt provider data");

        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5b_reference_facts_enforce_the_request_payload_budget() {
        let error = ConnectorReadReferenceFacts::try_new(
            vec![10],
            Vec::new(),
            vec![ConnectorReadNamedReference {
                name: Arc::from("main"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 10,
            }],
            None,
            &context(16),
        )
        .expect_err("facts larger than the request budget must fail");

        assert_eq!(
            error.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    fn planning_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sketch", DataType::Binary, true),
            Field::new("_row_id", DataType::Int64, false),
        ]))
    }

    fn referenced_table() -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            instance_id: ConnectorInstanceId::parse("iceberg").expect("valid instance ID"),
            namespace: Arc::from("analytics"),
            table: Arc::from("customers"),
        }
    }

    fn ordinary_fact(field_ordinal: u32) -> ConnectorTableColumnPlanningFact {
        ConnectorTableColumnPlanningFact::new(
            field_ordinal,
            ConnectorTableColumnVisibility::Sql,
            ConnectorTableColumnSemanticKind::None,
            ConnectorTableColumnRole::Ordinary,
        )
    }

    /// Build facts covering `planning_schema` with one write default on the
    /// first column.
    fn facts_with_write_default(
        write_default: ConnectorColumnDefault,
        total_payload_bytes: usize,
    ) -> Result<ConnectorTablePlanningFacts, ConnectorError> {
        ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ordinary_fact(0).with_write_default(Some(write_default)),
                ordinary_fact(1),
                ordinary_fact(2),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(total_payload_bytes),
        )
    }

    #[test]
    fn spi5g_write_default_round_trips_every_variant() {
        let variants = vec![
            ConnectorColumnDefault::Boolean(true),
            ConnectorColumnDefault::Int32(-7),
            ConnectorColumnDefault::Int64(1 << 40),
            ConnectorColumnDefault::Float32 {
                bits: f32::NAN.to_bits(),
            },
            ConnectorColumnDefault::Float64 {
                bits: f64::NEG_INFINITY.to_bits(),
            },
            ConnectorColumnDefault::Decimal {
                unscaled: -12_345,
                precision: 10,
                scale: 3,
            },
            ConnectorColumnDefault::String(Arc::from("hello")),
            ConnectorColumnDefault::Binary(Bytes::from_static(b"\x00\xff")),
            ConnectorColumnDefault::Date {
                days_since_epoch: -1,
            },
            ConnectorColumnDefault::TimeMicros {
                micros_since_midnight: 1,
            },
            ConnectorColumnDefault::TimestampMicros {
                micros_since_epoch: 2,
            },
            ConnectorColumnDefault::TimestamptzMicros {
                micros_since_epoch: 3,
            },
            ConnectorColumnDefault::TimestampNanos {
                nanos_since_epoch: 4,
            },
            ConnectorColumnDefault::TimestamptzNanos {
                nanos_since_epoch: 5,
            },
            ConnectorColumnDefault::Uuid([7u8; 16]),
            ConnectorColumnDefault::Fixed {
                size: 3,
                bytes: Bytes::from_static(b"abc"),
            },
            ConnectorColumnDefault::Struct(vec![(
                Arc::from("inner"),
                ConnectorColumnDefault::Int32(1),
            )]),
            ConnectorColumnDefault::Array(vec![ConnectorColumnDefault::Int32(1)]),
            ConnectorColumnDefault::Map(vec![(
                ConnectorColumnDefault::String(Arc::from("k")),
                ConnectorColumnDefault::Int32(1),
            )]),
        ];

        for variant in variants {
            let facts = facts_with_write_default(variant.clone(), 8_192)
                .unwrap_or_else(|error| panic!("variant {variant:?} rejected: {error}"));
            assert_eq!(facts.column_facts()[0].write_default(), Some(&variant));
            assert_eq!(facts.column_facts()[1].write_default(), None);
        }
    }

    #[test]
    fn spi5g_write_default_rejects_top_level_null() {
        let error = facts_with_write_default(ConnectorColumnDefault::Null, 4_096)
            .expect_err("top-level NULL default is rejected");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_fixed_size_mismatch() {
        let error = facts_with_write_default(
            ConnectorColumnDefault::Fixed {
                size: 4,
                bytes: Bytes::from_static(b"abc"),
            },
            4_096,
        )
        .expect_err("FIXED size must match its byte length");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_invalid_decimal() {
        let error = facts_with_write_default(
            ConnectorColumnDefault::Decimal {
                unscaled: 1,
                precision: 2,
                scale: 5,
            },
            4_096,
        )
        .expect_err("decimal scale cannot exceed its precision");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_null_and_duplicate_map_keys() {
        let null_key = facts_with_write_default(
            ConnectorColumnDefault::Map(vec![(
                ConnectorColumnDefault::Null,
                ConnectorColumnDefault::Int32(1),
            )]),
            4_096,
        )
        .expect_err("map key cannot be NULL");
        assert_eq!(
            null_key.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let duplicate_key = facts_with_write_default(
            ConnectorColumnDefault::Map(vec![
                (
                    ConnectorColumnDefault::Int32(1),
                    ConnectorColumnDefault::Int32(1),
                ),
                (
                    ConnectorColumnDefault::Int32(1),
                    ConnectorColumnDefault::Int32(2),
                ),
            ]),
            4_096,
        )
        .expect_err("duplicate map keys are rejected");
        assert_eq!(
            duplicate_key.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5g_write_default_rejects_excessive_depth() {
        let mut nested = ConnectorColumnDefault::Int32(1);
        for _ in 0..novarocks_type_contract::MAX_VALUE_TYPE_DEPTH {
            nested = ConnectorColumnDefault::Array(vec![nested]);
        }
        let error = facts_with_write_default(nested, 1 << 20)
            .expect_err("value depth beyond the limit is rejected");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_wide_tree_uses_original_payload_budget() {
        let wide =
            ConnectorColumnDefault::Array((0..=16384).map(ConnectorColumnDefault::Int32).collect());
        facts_with_write_default(wide.clone(), 1 << 20)
            .expect("wide value fits the original payload budget");
        let error = facts_with_write_default(wide, 4096).expect_err("payload budget exceeded");
        assert_eq!(
            error.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5g_write_default_bytes_are_charged_to_the_request_budget() {
        // The same default is accepted under a generous budget and rejected
        // once the budget only covers the fixed per-column cost.
        let long_text = ConnectorColumnDefault::String(Arc::from("x".repeat(4_096).as_str()));
        facts_with_write_default(long_text.clone(), 1 << 20)
            .expect("accepted under a large budget");

        let error = facts_with_write_default(long_text, 256)
            .expect_err("write-default bytes count toward the request budget");
        assert_eq!(
            error.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5g_empty_facts_carry_no_write_default() {
        let facts = ConnectorTablePlanningFacts::empty();
        assert!(facts.column_facts().is_empty());
    }

    #[test]
    fn spi5ef_table_planning_facts_canonicalize_constraints() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    1,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::Hll,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            vec![
                ConnectorTableUniqueConstraint::new(vec![1, 0]),
                ConnectorTableUniqueConstraint::new(vec![2]),
            ],
            vec![ConnectorTableForeignKeyConstraint::new(
                vec![1, 0],
                referenced_table(),
                vec![Arc::from("CUSTOMER_SKETCH"), Arc::from("CUSTOMER_ID")],
            )],
            Vec::new(),
            &context(4_096),
        )
        .expect("valid facts");

        assert_eq!(
            facts.column_facts()[1].semantic_kind(),
            ConnectorTableColumnSemanticKind::Hll
        );
        assert_eq!(facts.unique_constraints()[0].column_ordinals(), &[0, 1]);
        let foreign_key = &facts.foreign_key_constraints()[0];
        assert_eq!(foreign_key.local_column_ordinals(), &[0, 1]);
        assert_eq!(
            foreign_key.referenced_column_names(),
            &[
                Arc::<str>::from("customer_id"),
                Arc::<str>::from("customer_sketch")
            ]
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_reject_misaligned_or_duplicate_ordinals() {
        let error = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::Bitmap,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(4_096),
        )
        .expect_err("duplicate ordinal must be rejected");

        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5h_partition_source_columns_are_canonicalized() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![2, 0],
            &context(4_096),
        )
        .expect("partition source ordinals must be accepted");

        assert_eq!(facts.partition_source_column_ordinals(), Some(&[0, 2][..]));
    }

    #[test]
    fn snapshot_source_preserves_column_facts_without_claiming_current_partition_membership() {
        let current = facts_with_write_default(ConnectorColumnDefault::Int64(7), 8_192).unwrap();
        let snapshot = ConnectorTablePlanningFacts::try_new_snapshot_source(
            &planning_schema(),
            current.column_facts().to_vec(),
            current.unique_constraints().to_vec(),
            current.foreign_key_constraints().to_vec(),
            &context(8_192),
        )
        .unwrap();
        assert_eq!(snapshot.column_facts(), current.column_facts());
        assert_eq!(snapshot.unique_constraints(), current.unique_constraints());
        assert_eq!(
            snapshot.foreign_key_constraints(),
            current.foreign_key_constraints()
        );
        assert_eq!(
            snapshot.column_facts()[0].write_default(),
            Some(&ConnectorColumnDefault::Int64(7))
        );
        assert_eq!(current.partition_source_column_ordinals(), Some(&[][..]));
        assert_eq!(snapshot.partition_source_column_ordinals(), None);
    }

    #[test]
    fn snapshot_source_still_validates_defaults_and_charges_the_original_payload_budget() {
        let facts = |value, budget| {
            ConnectorTablePlanningFacts::try_new_snapshot_source(
                &planning_schema(),
                vec![
                    ordinary_fact(0).with_write_default(Some(value)),
                    ordinary_fact(1),
                    ordinary_fact(2),
                ],
                Vec::new(),
                Vec::new(),
                &context(budget),
            )
        };
        assert_eq!(
            facts(ConnectorColumnDefault::Null, 8_192)
                .unwrap_err()
                .kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
        assert_eq!(
            facts(
                ConnectorColumnDefault::String(Arc::from("x".repeat(4_096))),
                256
            )
            .unwrap_err()
            .kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5h_partition_source_columns_reject_duplicate_and_unknown_ordinals() {
        let duplicate = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![1, 1],
            &context(4_096),
        )
        .expect_err("duplicate partition source ordinal must be rejected");
        assert_eq!(
            duplicate.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let unknown = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![3],
            &context(4_096),
        )
        .expect_err("out-of-range partition source ordinal must be rejected");
        assert_eq!(
            unknown.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let over_limit = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            (0..=MAX_CONNECTOR_TABLE_PLANNING_FACT_PARTITION_SOURCE_COLUMNS as u32).collect(),
            &context(4_096),
        )
        .expect_err("partition source ordinal count must be bounded");
        assert_eq!(
            over_limit.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    fn test_write_input() -> super::super::ConnectorWriteFieldRequest {
        let source = planning_schema();
        let field = source
            .field(1)
            .clone()
            .with_data_type(DataType::LargeBinary);
        let value = novarocks_type_contract::FunctionValueType::new(
            DataType::LargeBinary,
            field.is_nullable(),
        );
        super::super::ConnectorWriteFieldRequest::try_new_typed(field, value).unwrap()
    }

    #[test]
    fn spi5h_complete_write_input_round_trips_and_is_charged_to_the_budget() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ordinary_fact(0),
                ordinary_fact(1).with_write_input(Some(test_write_input())),
                ordinary_fact(2),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(4_096),
        )
        .expect("write-target type override must be accepted");

        assert_eq!(facts.column_facts()[0].write_input(), None);
        assert_eq!(
            facts.column_facts()[1].write_input(),
            Some(&test_write_input())
        );

        // Same facts, but a budget that only covers the three plain column
        // facts: the override must be what pushes the request over.
        let plain_bytes = planning_facts_bytes(
            &[ordinary_fact(0), ordinary_fact(1), ordinary_fact(2)],
            &[],
            &[],
            &[],
        );
        let budget = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ordinary_fact(0),
                ordinary_fact(1).with_write_input(Some(test_write_input())),
                ordinary_fact(2),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(plain_bytes),
        )
        .expect_err("write-target type override must count toward the payload budget");
        assert_eq!(
            budget.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_reject_unknown_constraint_columns_and_budget_overflow() {
        let unknown_column = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            vec![ConnectorTableUniqueConstraint::new(vec![3])],
            Vec::new(),
            Vec::new(),
            &context(4_096),
        )
        .expect_err("unique constraint must reference a schema field");
        assert_eq!(
            unknown_column.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let budget = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            vec![ConnectorTableForeignKeyConstraint::new(
                vec![0],
                referenced_table(),
                vec![Arc::from("customer_id")],
            )],
            Vec::new(),
            &context(16),
        )
        .expect_err("facts must respect request budget");
        assert_eq!(
            budget.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_default_to_empty() {
        assert!(
            ConnectorTablePlanningFacts::empty()
                .column_facts()
                .is_empty()
        );
        assert!(
            ConnectorTablePlanningFacts::default()
                .foreign_key_constraints()
                .is_empty()
        );
    }

    fn definition_planning_facts() -> ConnectorTablePlanningFacts {
        ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    1,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnSemanticKind::Hll,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnSemanticKind::None,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            &context(4_096),
        )
        .expect("planning facts")
    }

    #[test]
    fn spi5ef_table_definition_facts_align_to_sql_visible_ordinals() {
        let facts = ConnectorTableDefinitionFacts::try_new(
            &planning_schema(),
            &definition_planning_facts(),
            vec![
                ConnectorTableDefinitionColumn::new(
                    0,
                    ConnectorTableDefinitionType::BigInt,
                    false,
                    Some(Arc::from("identifier")),
                ),
                ConnectorTableDefinitionColumn::new(
                    1,
                    ConnectorTableDefinitionType::Struct(vec![
                        ConnectorTableDefinitionStructField::new(
                            "payload",
                            ConnectorTableDefinitionType::Array(Box::new(
                                ConnectorTableDefinitionType::Binary {
                                    fixed_length: Some(16),
                                },
                            )),
                        ),
                    ]),
                    true,
                    None,
                ),
            ],
            Some(Arc::from("table comment")),
            &context(4_096),
        )
        .expect("valid definition facts");

        assert_eq!(facts.columns()[0].field_ordinal(), 0);
        assert_eq!(facts.columns()[0].comment(), Some("identifier"));
        assert_eq!(facts.table_comment(), Some("table comment"));
        assert!(!facts.is_empty());
    }

    #[test]
    fn spi5ef_table_definition_facts_reject_misaligned_or_invalid_types() {
        let misaligned = ConnectorTableDefinitionFacts::try_new(
            &planning_schema(),
            &definition_planning_facts(),
            vec![
                ConnectorTableDefinitionColumn::new(
                    0,
                    ConnectorTableDefinitionType::Int,
                    false,
                    None,
                ),
                ConnectorTableDefinitionColumn::new(
                    2,
                    ConnectorTableDefinitionType::Binary { fixed_length: None },
                    false,
                    None,
                ),
            ],
            None,
            &context(4_096),
        )
        .expect_err("hidden or misaligned ordinal must fail");
        assert_eq!(
            misaligned.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let invalid_decimal = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Decimal {
                    precision: 4,
                    scale: 5,
                },
                true,
                None,
            )],
            None,
            &context(4_096),
        )
        .expect_err("invalid decimal must fail");
        assert_eq!(
            invalid_decimal.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5ef_table_definition_facts_enforce_depth_and_payload_budget() {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let mut nested = ConnectorTableDefinitionType::String;
        for _ in 0..novarocks_type_contract::MAX_VALUE_TYPE_DEPTH {
            nested = ConnectorTableDefinitionType::Array(Box::new(nested));
        }
        let depth = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(0, nested, true, None)],
            None,
            &context(4_096),
        )
        .expect_err("excessive type depth must fail");
        assert_eq!(depth.kind(), super::super::ConnectorErrorKind::CorruptData);

        let budget = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                true,
                Some(Arc::from("a comment larger than the budget")),
            )],
            None,
            &context(32),
        )
        .expect_err("definition facts must respect the request budget");
        assert_eq!(
            budget.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn spi5ef_table_definition_facts_reject_missing_nullable_and_struct_contracts() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Utf8, false),
            Field::new("second", DataType::Utf8, true),
        ]));
        let missing = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                false,
                None,
            )],
            None,
            &context(4_096),
        )
        .expect_err("missing ordinal must fail");
        assert_eq!(
            missing.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let nullable = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Utf8,
                false,
            )])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                true,
                None,
            )],
            None,
            &context(4_096),
        )
        .expect_err("nullability mismatch must fail");
        assert_eq!(
            nullable.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let duplicate_struct = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Struct(vec![
                    ConnectorTableDefinitionStructField::new(
                        "Child",
                        ConnectorTableDefinitionType::String,
                    ),
                    ConnectorTableDefinitionStructField::new(
                        "child",
                        ConnectorTableDefinitionType::Int,
                    ),
                ]),
                true,
                None,
            )],
            None,
            &context(4_096),
        )
        .expect_err("case-insensitive duplicate struct fields must fail");
        assert_eq!(
            duplicate_struct.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5ef_table_definition_facts_enforce_fixed_and_node_limits() {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let fixed = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Binary {
                    fixed_length: Some(0),
                },
                true,
                None,
            )],
            None,
            &context(4_096),
        )
        .expect_err("zero fixed-binary length must fail");
        assert_eq!(fixed.kind(), super::super::ConnectorErrorKind::CorruptData);

        let fields = (0..=16384)
            .map(|ordinal| {
                ConnectorTableDefinitionStructField::new(
                    format!("field_{ordinal}"),
                    ConnectorTableDefinitionType::String,
                )
            })
            .collect();
        let wide = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Struct(fields),
                true,
                None,
            )],
            None,
            &context(1 << 22),
        )
        .expect("wide definition fits the original payload budget");
        assert_eq!(wide.columns().len(), 1);
    }
}
