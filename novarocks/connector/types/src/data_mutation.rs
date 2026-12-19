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

//! Immutable data-mutation operation, plan, and durable receipt facts.
use std::{fmt, sync::Arc};

use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::{
    CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind,
    ConnectorMutationOperationId, ConnectorTableHandle, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};

pub const CONNECTOR_DATA_MUTATION_CONTRACT_VERSION: u16 = 5;
pub const CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION: u16 = 4;
pub const MAX_CONNECTOR_DATA_MUTATION_TARGET_REF_BYTES: usize = 256;
pub const MAX_CONNECTOR_DATA_MUTATION_CONNECTOR_PAYLOAD_BYTES: usize = 64 * 1024;

const REQUEST_DIGEST_DOMAIN: &[u8] = b"novarocks.connector-data-mutation.request.v1\0";
const PLAN_DIGEST_DOMAIN: &[u8] = b"novarocks.connector-data-mutation.plan.v1\0";

pub const REGISTER_EXISTING_FILES_KIND: &str = "register-existing-files";
pub const TRUNCATE_KIND: &str = "truncate";
pub const DELETE_KIND: &str = "delete";
const RECEIPT_PAYLOAD_DIGEST_DOMAIN: &[u8] =
    b"novarocks.connector-data-mutation.receipt-payload.v1\0";

/// Storage format requested by ALTER TABLE EXECUTE add_files.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorAddFilesFormat {
    Orc,
    Parquet,
    Avro,
}

impl ConnectorAddFilesFormat {
    const fn digest_tag(self) -> u8 {
        match self {
            Self::Orc => 1,
            Self::Parquet => 2,
            Self::Avro => 3,
        }
    }
}

/// The declared directory traversal policy for ADD FILES.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ConnectorAddFilesRecursion {
    Include,
    Skip,
    #[default]
    Fail,
}

impl ConnectorAddFilesRecursion {
    const fn digest_tag(self) -> u8 {
        match self {
            Self::Include => 1,
            Self::Skip => 2,
            Self::Fail => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorDeleteCondition {
    AllRows,
    SealedPredicate { digest: [u8; 32] },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorDataMutationOperation {
    RegisterExistingFiles {
        table: ConnectorTableHandle,
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    },
    /// Metadata DELETE targets the main branch.
    DeleteByCondition {
        table: ConnectorTableHandle,
        condition: ConnectorDeleteCondition,
    },
    /// SQL TRUNCATE TABLE. The target is the table's main branch.
    TruncateMain { table: ConnectorTableHandle },
    /// Legacy full-ref deletion, including an explicit @main target.
    Truncate {
        table: ConnectorTableHandle,
        target_ref: Arc<str>,
    },
}

impl ConnectorDataMutationOperation {
    pub fn register_existing_files(
        table: ConnectorTableHandle,
        location: Option<Arc<str>>,
        format: Option<ConnectorAddFilesFormat>,
        recursion: ConnectorAddFilesRecursion,
    ) -> Self {
        Self::RegisterExistingFiles {
            table,
            location,
            format,
            recursion,
        }
    }

    pub fn truncate_main(table: ConnectorTableHandle) -> Self {
        Self::TruncateMain { table }
    }

    pub fn truncate(
        table: ConnectorTableHandle,
        target_ref: impl Into<Arc<str>>,
    ) -> Result<Self, ConnectorError> {
        let operation = Self::Truncate {
            table,
            target_ref: target_ref.into(),
        };
        operation.validate()?;
        Ok(operation)
    }

    pub const fn kind(&self) -> &'static str {
        match self {
            Self::RegisterExistingFiles { .. } => REGISTER_EXISTING_FILES_KIND,
            Self::DeleteByCondition { .. } => DELETE_KIND,
            Self::TruncateMain { .. } | Self::Truncate { .. } => TRUNCATE_KIND,
        }
    }

    pub const fn table(&self) -> &ConnectorTableHandle {
        match self {
            Self::RegisterExistingFiles { table, .. }
            | Self::TruncateMain { table }
            | Self::Truncate { table, .. }
            | Self::DeleteByCondition { table, .. } => table,
        }
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        match self {
            Self::RegisterExistingFiles { .. }
            | Self::TruncateMain { .. }
            | Self::DeleteByCondition { .. } => Ok(()),
            Self::Truncate { target_ref, .. } => validate_bounded_text(
                target_ref,
                MAX_CONNECTOR_DATA_MUTATION_TARGET_REF_BYTES,
                "connector data mutation target ref",
            ),
        }
    }

    pub fn validate_for_owner(
        &self,
        owner: &LocalConnectorBindingKey,
    ) -> Result<(), ConnectorError> {
        self.validate()?;
        if self.table().owner() != &owner.catalog_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation table handle does not match the exact owner",
            ));
        }
        Ok(())
    }

    fn digest_into(&self, hasher: &mut Sha256) {
        digest_bytes(hasher, self.kind().as_bytes());
        digest_bytes(hasher, self.table().owner().as_str().as_bytes());
        digest_bytes(hasher, self.table().payload());
        match self {
            Self::RegisterExistingFiles {
                location,
                format,
                recursion,
                ..
            } => {
                hasher.update([u8::from(location.is_some())]);
                if let Some(location) = location {
                    digest_bytes(hasher, location.as_bytes());
                }
                hasher.update([format.map_or(0, ConnectorAddFilesFormat::digest_tag)]);
                hasher.update([recursion.digest_tag()]);
            }
            Self::TruncateMain { .. } => {
                // SQL TRUNCATE and legacy full-ref deletion have distinct intents.
                digest_bytes(hasher, b"main");
                digest_bytes(hasher, b"truncate-main");
            }
            Self::Truncate { target_ref, .. } => digest_bytes(hasher, target_ref.as_bytes()),
            Self::DeleteByCondition { condition, .. } => match condition {
                ConnectorDeleteCondition::AllRows => hasher.update([0]),
                ConnectorDeleteCondition::SealedPredicate { digest } => {
                    hasher.update([1]);
                    hasher.update(digest);
                }
            },
        }
    }
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorDataMutationPlanSummary {
    file_count: u32,
    row_count: u64,
    total_bytes: u64,
}

impl ConnectorDataMutationPlanSummary {
    pub const fn new(file_count: u32, row_count: u64, total_bytes: u64) -> Self {
        Self {
            file_count,
            row_count,
            total_bytes,
        }
    }

    pub const fn file_count(self) -> u32 {
        self.file_count
    }

    pub const fn row_count(self) -> u64 {
        self.row_count
    }

    pub const fn total_bytes(self) -> u64 {
        self.total_bytes
    }

    fn digest_into(self, hasher: &mut Sha256) {
        hasher.update(self.file_count.to_be_bytes());
        hasher.update(self.row_count.to_be_bytes());
        hasher.update(self.total_bytes.to_be_bytes());
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorDataMutationPlan {
    schema_version: u16,
    owner: LocalConnectorBindingKey,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    state_digest: [u8; 32],
    summary: ConnectorDataMutationPlanSummary,

    connector_payload: Bytes,
    plan_digest: [u8; 32],
}

impl ConnectorDataMutationPlan {
    pub fn try_new(
        operation_id: ConnectorMutationOperationId,
        owner: &LocalConnectorBindingKey,
        operation: &ConnectorDataMutationOperation,
        request_digest: [u8; 32],
        state_digest: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
        connector_payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        operation.validate_for_owner(owner)?;
        if data_mutation_request_digest(operation_id, owner, operation) != request_digest {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation planning request digest or owner is invalid",
            ));
        }
        validate_connector_payload(&connector_payload, "plan")?;
        let operation_kind = Arc::from(operation.kind());
        let plan_digest = plan_digest(request_digest, state_digest, summary, &connector_payload);
        Ok(Self {
            schema_version: CONNECTOR_DATA_MUTATION_CONTRACT_VERSION,
            owner: owner.clone(),
            operation_id,
            operation_kind,
            request_digest,
            state_digest,
            summary,
            connector_payload,
            plan_digest,
        })
    }

    pub const fn schema_version(&self) -> u16 {
        self.schema_version
    }

    pub fn owner(&self) -> &LocalConnectorBindingKey {
        &self.owner
    }

    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn operation_kind(&self) -> &str {
        &self.operation_kind
    }

    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub const fn state_digest(&self) -> [u8; 32] {
        self.state_digest
    }

    pub const fn summary(&self) -> ConnectorDataMutationPlanSummary {
        self.summary
    }

    pub fn connector_payload(&self) -> &Bytes {
        &self.connector_payload
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_data_mutation_operation_kind(&self.operation_kind)?;
        validate_connector_payload(&self.connector_payload, "plan")?;
        if self.schema_version != CONNECTOR_DATA_MUTATION_CONTRACT_VERSION
            || plan_digest(
                self.request_digest,
                self.state_digest,
                self.summary,
                &self.connector_payload,
            ) != self.plan_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation plan digest or version is invalid",
            ));
        }
        Ok(())
    }

    /// Canonical, bounded coordinator-durable representation. The connector
    /// payload remains opaque; decoding revalidates immutable identity and
    /// digest before returning a plan.
    pub fn try_to_wire_v1(&self) -> Result<Bytes, ConnectorError> {
        self.validate()?;
        const MAGIC: &[u8; 4] = b"CDP1";
        let catalog_name = self.owner.catalog_name.as_str().as_bytes();
        let operation_kind = self.operation_kind.as_bytes();
        let payload = self.connector_payload.as_ref();
        let mut encoded = Vec::new();
        encoded.extend_from_slice(MAGIC);
        encoded.extend_from_slice(&CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION.to_be_bytes());
        encoded.extend_from_slice(&self.schema_version.to_be_bytes());
        write_u16_bytes(&mut encoded, catalog_name, "plan catalog name")?;
        encoded.extend_from_slice(&self.owner.incarnation.to_bytes());
        encoded.extend_from_slice(&self.operation_id.to_bytes());
        write_u16_bytes(&mut encoded, operation_kind, "plan operation kind")?;
        encoded.extend_from_slice(&self.request_digest);
        encoded.extend_from_slice(&self.state_digest);
        encoded.extend_from_slice(&self.summary.file_count.to_be_bytes());
        encoded.extend_from_slice(&self.summary.row_count.to_be_bytes());
        encoded.extend_from_slice(&self.summary.total_bytes.to_be_bytes());
        write_u32_bytes(&mut encoded, payload, "plan connector payload")?;
        encoded.extend_from_slice(&self.plan_digest);
        Ok(Bytes::from(encoded))
    }

    pub fn try_from_wire_v1(bytes: &[u8]) -> Result<Self, ConnectorError> {
        const MAGIC: &[u8; 4] = b"CDP1";
        let mut reader = WireReader::new(bytes, "connector data mutation plan");
        reader.expect(MAGIC, "magic")?;
        if reader.read_u16()? != CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION {
            return Err(corrupt(
                "unsupported connector data mutation plan wire version",
            ));
        }
        let schema_version = reader.read_u16()?;
        let catalog_name = CatalogName::parse(reader.read_utf8_u16("catalog name")?)?;
        let incarnation = LocalConnectorBindingEpoch::from_bytes(reader.read_array()?);
        let operation_id = ConnectorMutationOperationId::from_bytes(reader.read_array()?);
        let operation_kind: Arc<str> = Arc::from(reader.read_utf8_u16("operation kind")?);
        let request_digest = reader.read_array()?;
        let state_digest = reader.read_array()?;
        let summary = ConnectorDataMutationPlanSummary::new(
            reader.read_u32()?,
            reader.read_u64()?,
            reader.read_u64()?,
        );
        let connector_payload = Bytes::copy_from_slice(reader.read_bytes_u32("connector payload")?);
        let plan_digest = reader.read_array()?;
        reader.finish()?;
        let plan = Self {
            schema_version,
            owner: LocalConnectorBindingKey {
                catalog_name,
                incarnation,
            },
            operation_id,
            operation_kind,
            request_digest,
            state_digest,
            summary,

            connector_payload,
            plan_digest,
        };
        plan.validate()?;
        Ok(plan)
    }
}

impl fmt::Debug for ConnectorDataMutationPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorDataMutationPlan")
            .field("schema_version", &self.schema_version)
            .field("owner", &self.owner)
            .field("operation_id", &self.operation_id)
            .field("operation_kind", &self.operation_kind)
            .field("request_digest", &self.request_digest)
            .field("state_digest", &self.state_digest)
            .field("summary", &self.summary)
            .field("connector_payload_len", &self.connector_payload.len())
            .field("plan_digest", &self.plan_digest)
            .finish()
    }
}
#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorDataMutationReceipt {
    deleted_rows: Option<u64>,
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    operation_id: ConnectorMutationOperationId,
    operation_kind: Arc<str>,
    request_digest: [u8; 32],
    plan_digest: [u8; 32],
    state_digest: [u8; 32],
    summary: ConnectorDataMutationPlanSummary,
    connector_payload: Bytes,
    connector_payload_digest: [u8; 32],
}

impl ConnectorDataMutationReceipt {
    pub fn try_new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        operation_id: ConnectorMutationOperationId,
        operation_kind: impl Into<Arc<str>>,
        request_digest: [u8; 32],
        plan_digest: [u8; 32],
        state_digest: [u8; 32],
        summary: ConnectorDataMutationPlanSummary,
        connector_payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        let operation_kind = operation_kind.into();
        validate_data_mutation_operation_kind(&operation_kind)?;
        validate_connector_payload(&connector_payload, "receipt")?;
        let connector_payload_digest =
            digest_with_domain(RECEIPT_PAYLOAD_DIGEST_DOMAIN, connector_payload.as_ref());
        Ok(Self {
            deleted_rows: None,
            descriptor,
            incarnation,
            operation_id,
            operation_kind,
            request_digest,
            plan_digest,
            state_digest,
            summary,
            connector_payload,
            connector_payload_digest,
        })
    }

    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    pub const fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }

    pub fn operation_kind(&self) -> &str {
        &self.operation_kind
    }

    pub const fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }

    pub const fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }

    pub const fn state_digest(&self) -> [u8; 32] {
        self.state_digest
    }

    pub const fn summary(&self) -> ConnectorDataMutationPlanSummary {
        self.summary
    }

    pub fn connector_payload(&self) -> &Bytes {
        &self.connector_payload
    }

    pub const fn connector_payload_digest(&self) -> [u8; 32] {
        self.connector_payload_digest
    }

    pub const fn deleted_rows(&self) -> Option<u64> {
        self.deleted_rows
    }

    pub fn try_with_deleted_rows(
        mut self,
        deleted_rows: Option<u64>,
    ) -> Result<Self, ConnectorError> {
        self.deleted_rows = deleted_rows;
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_data_mutation_operation_kind(&self.operation_kind)?;
        validate_connector_payload(&self.connector_payload, "receipt")?;
        if let Some(rows) = self.deleted_rows
            && (self.operation_kind.as_ref() != DELETE_KIND || i64::try_from(rows).is_err())
        {
            return Err(corrupt(
                "connector data mutation receipt has an invalid delete count",
            ));
        }
        if digest_with_domain(
            RECEIPT_PAYLOAD_DIGEST_DOMAIN,
            self.connector_payload.as_ref(),
        ) != self.connector_payload_digest
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector data mutation receipt payload digest is invalid",
            ));
        }
        Ok(())
    }

    pub fn try_to_wire_v1(&self) -> Result<Bytes, ConnectorError> {
        self.validate()?;
        const MAGIC: &[u8; 4] = b"CDR1";
        let connector_name = self.descriptor.connector_name.as_str().as_bytes();
        let catalog_name = self.descriptor.catalog_name.as_str().as_bytes();
        let operation_kind = self.operation_kind.as_bytes();
        let payload = self.connector_payload.as_ref();
        let mut encoded = Vec::with_capacity(
            MAGIC.len()
                + 2
                + 2
                + connector_name.len()
                + 2
                + catalog_name.len()
                + 16
                + 16
                + 2
                + operation_kind.len()
                + 32 * 4
                + 4
                + 8
                + 8
                + 4
                + 1
                + self.deleted_rows.map_or(0, |_| 8)
                + payload.len(),
        );
        encoded.extend_from_slice(MAGIC);
        encoded.extend_from_slice(&CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION.to_be_bytes());
        write_u16_bytes(&mut encoded, connector_name, "receipt connector name")?;
        write_u16_bytes(&mut encoded, catalog_name, "receipt catalog name")?;
        encoded.extend_from_slice(&self.incarnation.to_bytes());
        encoded.extend_from_slice(&self.operation_id.to_bytes());
        write_u16_bytes(&mut encoded, operation_kind, "receipt operation kind")?;
        encoded.extend_from_slice(&self.request_digest);
        encoded.extend_from_slice(&self.plan_digest);
        encoded.extend_from_slice(&self.state_digest);
        encoded.extend_from_slice(&self.summary.file_count.to_be_bytes());
        encoded.extend_from_slice(&self.summary.row_count.to_be_bytes());
        encoded.extend_from_slice(&self.summary.total_bytes.to_be_bytes());
        encoded.push(u8::from(self.deleted_rows.is_some()));
        if let Some(rows) = self.deleted_rows {
            encoded.extend_from_slice(&rows.to_be_bytes());
        }
        write_u32_bytes(&mut encoded, payload, "receipt connector payload")?;
        encoded.extend_from_slice(&self.connector_payload_digest);
        Ok(Bytes::from(encoded))
    }

    pub fn try_from_wire_v1(bytes: &[u8]) -> Result<Self, ConnectorError> {
        const MAGIC: &[u8; 4] = b"CDR1";
        let mut reader = WireReader::new(bytes, "connector data mutation receipt");
        reader.expect(MAGIC, "magic")?;
        if reader.read_u16()? != CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION {
            return Err(corrupt(
                "unsupported connector data mutation receipt wire version",
            ));
        }
        let connector_name = super::ConnectorName::parse(reader.read_utf8_u16("connector name")?)?;
        let catalog_name = CatalogName::parse(reader.read_utf8_u16("catalog name")?)?;
        let incarnation = LocalConnectorBindingEpoch::from_bytes(reader.read_array()?);
        let operation_id = ConnectorMutationOperationId::from_bytes(reader.read_array()?);
        let operation_kind = reader.read_utf8_u16("operation kind")?;
        let request_digest = reader.read_array()?;
        let plan_digest = reader.read_array()?;
        let state_digest = reader.read_array()?;
        let summary = ConnectorDataMutationPlanSummary::new(
            reader.read_u32()?,
            reader.read_u64()?,
            reader.read_u64()?,
        );
        let deleted_rows = match reader.read_array::<1>()?[0] {
            0 => None,
            1 => Some(reader.read_u64()?),
            _ => return Err(corrupt("invalid connector delete count presence flag")),
        };
        let connector_payload = Bytes::copy_from_slice(reader.read_bytes_u32("connector payload")?);
        let connector_payload_digest = reader.read_array()?;
        reader.finish()?;
        let receipt = Self::try_new(
            CatalogConnectorBinding {
                connector_name,
                catalog_name,
            },
            incarnation,
            operation_id,
            operation_kind,
            request_digest,
            plan_digest,
            state_digest,
            summary,
            connector_payload,
        )?;
        let receipt = receipt.try_with_deleted_rows(deleted_rows)?;
        if receipt.connector_payload_digest != connector_payload_digest {
            return Err(corrupt(
                "connector data mutation receipt payload digest does not match wire",
            ));
        }
        Ok(receipt)
    }
}

impl fmt::Debug for ConnectorDataMutationReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorDataMutationReceipt")
            .field("descriptor", &self.descriptor)
            .field("incarnation", &self.incarnation)
            .field("operation_id", &self.operation_id)
            .field("operation_kind", &self.operation_kind)
            .field("request_digest", &self.request_digest)
            .field("plan_digest", &self.plan_digest)
            .field("state_digest", &self.state_digest)
            .field("summary", &self.summary)
            .field("connector_payload_len", &self.connector_payload.len())
            .field("connector_payload_digest", &self.connector_payload_digest)
            .field("deleted_rows", &self.deleted_rows)
            .finish()
    }
}
pub fn data_mutation_request_digest(
    operation_id: ConnectorMutationOperationId,
    owner: &LocalConnectorBindingKey,
    operation: &ConnectorDataMutationOperation,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(REQUEST_DIGEST_DOMAIN);
    hasher.update(CONNECTOR_DATA_MUTATION_CONTRACT_VERSION.to_be_bytes());
    hasher.update(operation_id.to_bytes());
    digest_bytes(&mut hasher, owner.catalog_name.as_str().as_bytes());
    hasher.update(owner.incarnation.to_bytes());
    operation.digest_into(&mut hasher);
    hasher.finalize().into()
}

fn plan_digest(
    request_digest: [u8; 32],
    state_digest: [u8; 32],
    summary: ConnectorDataMutationPlanSummary,

    connector_payload: &Bytes,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(PLAN_DIGEST_DOMAIN);
    hasher.update(CONNECTOR_DATA_MUTATION_CONTRACT_VERSION.to_be_bytes());
    hasher.update(request_digest);
    hasher.update(state_digest);
    summary.digest_into(&mut hasher);
    digest_bytes(&mut hasher, connector_payload);
    hasher.finalize().into()
}

fn write_u16_bytes(encoded: &mut Vec<u8>, value: &[u8], field: &str) -> Result<(), ConnectorError> {
    let len = u16::try_from(value.len()).map_err(|_| {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("connector data mutation {field} exceeds wire bound"),
        )
    })?;
    encoded.extend_from_slice(&len.to_be_bytes());
    encoded.extend_from_slice(value);
    Ok(())
}

fn write_u32_bytes(encoded: &mut Vec<u8>, value: &[u8], field: &str) -> Result<(), ConnectorError> {
    let len = u32::try_from(value.len()).map_err(|_| {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("connector data mutation {field} exceeds wire bound"),
        )
    })?;
    encoded.extend_from_slice(&len.to_be_bytes());
    encoded.extend_from_slice(value);
    Ok(())
}

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

struct WireReader<'a> {
    bytes: &'a [u8],
    offset: usize,
    subject: &'static str,
}

impl<'a> WireReader<'a> {
    fn new(bytes: &'a [u8], subject: &'static str) -> Self {
        Self {
            bytes,
            offset: 0,
            subject,
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], ConnectorError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| corrupt(format!("{} wire offset overflow", self.subject)))?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| corrupt(format!("truncated {} wire", self.subject)))?;
        self.offset = end;
        Ok(slice)
    }

    fn expect(&mut self, expected: &[u8], field: &str) -> Result<(), ConnectorError> {
        if self.take(expected.len())? != expected {
            return Err(corrupt(format!("invalid {} wire {field}", self.subject)));
        }
        Ok(())
    }

    fn read_u16(&mut self) -> Result<u16, ConnectorError> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().expect("fixed-width wire u16"),
        ))
    }

    fn read_u32(&mut self) -> Result<u32, ConnectorError> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().expect("fixed-width wire u32"),
        ))
    }

    fn read_u64(&mut self) -> Result<u64, ConnectorError> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("fixed-width wire u64"),
        ))
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], ConnectorError> {
        Ok(self.take(N)?.try_into().expect("fixed-width wire array"))
    }

    fn read_utf8_u16(&mut self, field: &str) -> Result<&'a str, ConnectorError> {
        let len = self.read_u16()? as usize;
        let value = self.take(len)?;
        std::str::from_utf8(value)
            .map_err(|_| corrupt(format!("{} wire {field} is not UTF-8", self.subject)))
    }

    fn read_bytes_u32(&mut self, _field: &str) -> Result<&'a [u8], ConnectorError> {
        let len = self.read_u32()? as usize;
        self.take(len)
    }

    fn finish(self) -> Result<(), ConnectorError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt(format!("{} wire has trailing bytes", self.subject)))
        }
    }
}

fn digest_bytes(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn digest_with_domain(domain: &[u8], value: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    digest_bytes(&mut hasher, value);
    hasher.finalize().into()
}

fn validate_bounded_text(value: &str, max: usize, field: &str) -> Result<(), ConnectorError> {
    if value.is_empty() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!("{field} must not be empty"),
        ));
    }
    if value.len() > max {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("{field} exceeds the hard limit"),
        ));
    }
    Ok(())
}

fn validate_connector_payload(payload: &Bytes, kind: &str) -> Result<(), ConnectorError> {
    if payload.len() > MAX_CONNECTOR_DATA_MUTATION_CONNECTOR_PAYLOAD_BYTES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("connector data mutation {kind} payload exceeds the hard limit"),
        ));
    }
    Ok(())
}

pub fn validate_data_mutation_operation_kind(kind: &str) -> Result<(), ConnectorError> {
    if matches!(
        kind,
        REGISTER_EXISTING_FILES_KIND | TRUNCATE_KIND | DELETE_KIND
    ) {
        Ok(())
    } else {
        Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "unsupported connector data mutation operation kind",
        ))
    }
}
