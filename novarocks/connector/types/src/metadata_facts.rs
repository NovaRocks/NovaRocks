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

use std::{fmt, sync::Arc};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use crate::{ConnectorError, ConnectorInstanceId};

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
        max_total_payload_bytes: usize,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_projection(
            schema,
            column_facts,
            unique_constraints,
            foreign_key_constraints,
            Some(partition_source_column_ordinals),
            max_total_payload_bytes,
        )
    }

    /// A frozen snapshot still publishes complete column/default/constraint
    /// facts, but cannot authorize the current table's partition write layout.
    pub fn try_new_snapshot_source(
        schema: &SchemaRef,
        column_facts: Vec<ConnectorTableColumnPlanningFact>,
        unique_constraints: Vec<ConnectorTableUniqueConstraint>,
        foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
        max_total_payload_bytes: usize,
    ) -> Result<Self, ConnectorError> {
        Self::try_new_projection(
            schema,
            column_facts,
            unique_constraints,
            foreign_key_constraints,
            None,
            max_total_payload_bytes,
        )
    }

    fn try_new_projection(
        schema: &SchemaRef,
        column_facts: Vec<ConnectorTableColumnPlanningFact>,
        mut unique_constraints: Vec<ConnectorTableUniqueConstraint>,
        mut foreign_key_constraints: Vec<ConnectorTableForeignKeyConstraint>,
        mut partition_source_column_ordinals: Option<Vec<u32>>,
        max_total_payload_bytes: usize,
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
        if bytes > max_total_payload_bytes {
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
            if !crate::write_field_matches_execution_type_observed::<
                novarocks_scalar_types::ValueTypeError,
            >(input.field(), value, |_| Ok(()))
            .map_err(|error| corrupt_definition(error.to_string()))?
            {
                return Err(corrupt_definition(
                    "connector planning write input differs from its complete Field declaration",
                ));
            }
            crate::validate_write_input_projection_observed(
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
    if depth > novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        return Err(corrupt_column_default(format!(
            "connector column write default: {}",
            novarocks_scalar_types::ValueTypeError::TooDeep,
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
    use novarocks_scalar_types::owned_resources::type_representation as representation;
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

pub fn planning_facts_bytes(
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
        max_total_payload_bytes: usize,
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
        if bytes > max_total_payload_bytes {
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
    if depth > novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        return Err(corrupt_definition(format!(
            "connector table definition: {}",
            novarocks_scalar_types::ValueTypeError::TooDeep,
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
