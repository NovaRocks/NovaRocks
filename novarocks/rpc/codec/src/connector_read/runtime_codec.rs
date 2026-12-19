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

//! The wire codec boundary for transport-neutral connector reads.
//!
//! A codec is selected as part of an exact installed connector binding.  It
//! is the only boundary that may turn a validated closed carrier into an SPI
//! runtime handle or turn such a handle back into a central-IDL message.
//! Metadata, split enumeration, reader creation, registries, and lifecycle
//! state deliberately do not live here.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::operation::wire_size::{SplitPrefix, WireSizeError};
use crate::{FieldPath, ProtocolError, ProtocolErrorKind};
use novarocks_connector_api::connector::read_stack::{
    Assignment, ConnectorReadColumnHandle, ConnectorReadRelation, ConnectorReadSplit,
    ConnectorReadTransactionHandle,
};
use novarocks_connector_api::connector::{ConnectorReadWireDecoder, ConnectorReadWireEncoder};
use novarocks_connector_types::TupleDomain;
use novarocks_connector_types::{
    ConnectorCodecError, ConnectorCodecErrorKind, ConnectorReadRelationPayload,
    ConnectorReadSplitCategory, ConnectorReadSplitPayload,
};
use novarocks_execution_types::{PlanNodeId, TaskIdentity};
use novarocks_proto::connector_read as dto;
use prost::Message;

use super::{
    CatalogTableHandle, ConnectorTableScanSource, ScheduledSplit, ValidatedColumnHandle,
    ValidatedConnectorSplit, ValidatedTransactionHandle, decode_tuple_domain, encode_tuple_domain,
    encode_value_type,
};

/// A codec error keeps the original wire field path and adds the binding owner
/// that selected this codec.  It never stores arbitrary connector payloads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadCodecError {
    owner: Arc<str>,
    protocol: ProtocolError,
}

impl ConnectorReadCodecError {
    pub fn new(owner: impl AsRef<str>, protocol: ProtocolError) -> Self {
        Self {
            owner: Arc::from(owner.as_ref()),
            protocol,
        }
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    pub const fn protocol(&self) -> &ProtocolError {
        &self.protocol
    }

    pub fn invalid(owner: impl AsRef<str>, path: FieldPath, detail: impl Into<String>) -> Self {
        Self::new(
            owner,
            ProtocolError::new(path, ProtocolErrorKind::InvalidValue, detail),
        )
    }
}

/// Longest ordered prefix for one ordinary Apply item. The target limit
/// already excludes the single response-limit field shared by batch items.
/// The returned DTO holds the public retention facts for each selected split.
#[derive(Debug)]
pub struct QuotedSplitAssignment {
    pub assignment: dto::SplitAssignment,
    pub operation_bytes: usize,
}

fn split_capacity(detail: impl Into<String>) -> ConnectorReadCodecError {
    ConnectorReadCodecError::new(
        "split assignment",
        ProtocolError::new(
            FieldPath::root("split_assignment"),
            ProtocolErrorKind::Capacity,
            detail,
        ),
    )
}

fn size_failure(_: WireSizeError) -> ConnectorReadCodecError {
    split_capacity("split assignment wire size overflow")
}

/// Preview with the original connector and prospective sequence numbers. No
/// operation identity, sequence or transport admission is acquired. A caller
/// offering only part of a source batch must pass terminal=false.
pub fn quote_target(
    identity: TaskIdentity,
    node: PlanNodeId,
    operation_limit: usize,
    update_wait: novarocks_execution_types::MaxWait,
    candidates: impl ExactSizeIterator<Item = Result<dto::ScheduledSplit, ConnectorReadCodecError>>,
    terminal: bool,
) -> Result<QuotedSplitAssignment, ConnectorReadCodecError> {
    let mut prefix = SplitPrefix::new(identity, node);
    let mut assignment = dto::SplitAssignment {
        plan_node_id: node.get(),
        ..Default::default()
    };
    let offered = candidates.len();
    for candidate in candidates.take(super::MAX_SPLITS_PER_ASSIGNMENT) {
        let scheduled = candidate?;
        if scheduled.plan_node_id != node.get() || scheduled.split.is_none() {
            return Err(ConnectorReadCodecError::invalid(
                "split assignment",
                FieldPath::root("splits"),
                "scheduled split must name this plan node and contain a split",
            ));
        }
        let next = prefix
            .append(scheduled.encoded_len())
            .map_err(size_failure)?;
        let required = next.price(false, update_wait).map_err(size_failure)?;
        if required > operation_limit {
            if assignment.splits.is_empty() {
                return Err(split_capacity(format!(
                    "single split needs {required} Apply operation bytes, limit is {operation_limit}"
                )));
            }
            break;
        }
        prefix = next;
        assignment.splits.push(scheduled);
    }
    if terminal && assignment.splits.len() == offered {
        let required = prefix.price(true, update_wait).map_err(size_failure)?;
        if required <= operation_limit {
            assignment.no_more_splits = true;
        } else if assignment.splits.is_empty() {
            return Err(split_capacity(format!(
                "empty terminal needs {required} Apply operation bytes, limit is {operation_limit}"
            )));
        }
    }
    if assignment.splits.is_empty() && !assignment.no_more_splits {
        return Err(ConnectorReadCodecError::invalid(
            "split assignment",
            FieldPath::root("splits"),
            "cannot quote an empty non-terminal split assignment",
        ));
    }
    let sealed = assignment.no_more_splits;
    if assignment.encoded_len() != prefix.assignment_len(sealed).map_err(size_failure)? {
        return Err(ConnectorReadCodecError::new(
            "split assignment",
            ProtocolError::new(
                FieldPath::root("split_assignment"),
                ProtocolErrorKind::InconsistentFields,
                "split wire length disagrees with its quote",
            ),
        ));
    }
    Ok(QuotedSplitAssignment {
        assignment,
        operation_bytes: prefix.price(sealed, update_wait).map_err(size_failure)?,
    })
}

impl fmt::Display for ConnectorReadCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "connector read codec '{}' rejected: {}",
            self.owner, self.protocol
        )
    }
}

impl std::error::Error for ConnectorReadCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.protocol)
    }
}

/// FE-to-wire half of the connector read codec contract.
///
/// An encoder can create only carrier values.  It has no methods that turn
/// untrusted carrier data into connector-owned runtime handles.
pub trait ConnectorReadEncoder: Send + Sync {
    fn owner(&self) -> &str;

    fn encode_relation(
        &self,
        relation: &ConnectorReadRelation,
    ) -> Result<dto::CatalogTableHandle, ConnectorReadCodecError>;

    fn encode_column(
        &self,
        column: &ConnectorReadColumnHandle,
    ) -> Result<dto::ColumnHandle, ConnectorReadCodecError>;

    fn encode_transaction(
        &self,
        transaction: &ConnectorReadTransactionHandle,
    ) -> Result<dto::ConnectorTransactionHandle, ConnectorReadCodecError>;

    fn encode_split(
        &self,
        split: &ConnectorReadSplit,
    ) -> Result<dto::ConnectorSplit, ConnectorReadCodecError>;

    fn encode_tuple_domain(
        &self,
        domain: &TupleDomain<ConnectorReadColumnHandle>,
        path: FieldPath,
    ) -> Result<dto::TupleDomain, ConnectorReadCodecError> {
        let Some(domains) = domain.domains() else {
            return Ok(encode_tuple_domain(&TupleDomain::none()));
        };
        let mut validated = BTreeMap::new();
        for (column, value) in domains {
            let raw = self.encode_column(column)?;
            let raw = ValidatedColumnHandle::parse(raw, path.clone().field("column"))
                .map_err(|error| ConnectorReadCodecError::new(self.owner(), error))?;
            validated.insert(raw, value.clone());
        }
        Ok(encode_tuple_domain(
            &TupleDomain::with_column_domains(validated).map_err(|error| {
                ConnectorReadCodecError::invalid(self.owner(), path, error.to_string())
            })?,
        ))
    }

    fn encode_assignment(
        &self,
        assignment: &Assignment<ConnectorReadColumnHandle>,
        _path: FieldPath,
    ) -> Result<dto::ScanAssignment, ConnectorReadCodecError> {
        Ok(dto::ScanAssignment {
            variable: assignment.variable().to_owned(),
            column: Some(self.encode_column(assignment.column())?),
            value_type: Some(encode_value_type(assignment.value_type())),
        })
    }

    fn encode_scheduled_split(
        &self,
        sequence_id: u64,
        plan_node_id: i32,
        split: &ConnectorReadSplit,
    ) -> Result<dto::ScheduledSplit, ConnectorReadCodecError> {
        Ok(dto::ScheduledSplit {
            sequence_id,
            plan_node_id,
            split: Some(self.encode_split(split)?),
        })
    }
}

impl<T> ConnectorReadEncoder for T
where
    T: ConnectorReadWireEncoder + ?Sized,
{
    fn owner(&self) -> &str {
        ConnectorReadWireEncoder::owner(self)
    }

    fn encode_relation(
        &self,
        relation: &ConnectorReadRelation,
    ) -> Result<dto::CatalogTableHandle, ConnectorReadCodecError> {
        let payload = self
            .encode_relation_payload(relation)
            .map_err(|error| wire_error(self.owner(), error))?;
        validate_encoded_relation(self.owner(), &payload)?;
        let connector_payload = Some(crate::connector_common::encode_connector_payload_message(
            payload.table(),
        ));
        let relation = match payload.kind() {
            novarocks_connector_types::ConnectorReadRelationKind::Table => {
                dto::catalog_table_handle::Relation::Table(dto::ConnectorTableHandle {
                    connector_payload,
                })
            }
            novarocks_connector_types::ConnectorReadRelationKind::TableFunction => {
                dto::catalog_table_handle::Relation::TableFunction(
                    dto::ConnectorTableFunctionHandle { connector_payload },
                )
            }
            novarocks_connector_types::ConnectorReadRelationKind::ChangeWindow => {
                dto::catalog_table_handle::Relation::ChangeWindow(
                    dto::ConnectorChangeWindowHandle { connector_payload },
                )
            }
            novarocks_connector_types::ConnectorReadRelationKind::SystemTable => {
                dto::catalog_table_handle::Relation::SystemTable(
                    dto::ConnectorSystemTableReference { connector_payload },
                )
            }
            novarocks_connector_types::ConnectorReadRelationKind::MergeTable => {
                dto::catalog_table_handle::Relation::MergeTable(dto::ConnectorMergeTableHandle {
                    connector_payload,
                })
            }
        };
        Ok(dto::CatalogTableHandle {
            catalog_handle: Some(crate::catalog::encode_catalog_handle(
                payload.table().header().catalog(),
            )),
            transaction: Some(dto::ConnectorTransactionHandle {
                connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                    payload.view(),
                )),
            }),
            relation: Some(relation),
        })
    }

    fn encode_column(
        &self,
        column: &ConnectorReadColumnHandle,
    ) -> Result<dto::ColumnHandle, ConnectorReadCodecError> {
        let payload = self
            .encode_column_payload(column)
            .map_err(|error| wire_error(self.owner(), error))?;
        Ok(dto::ColumnHandle {
            connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                &payload,
            )),
        })
    }

    fn encode_transaction(
        &self,
        transaction: &ConnectorReadTransactionHandle,
    ) -> Result<dto::ConnectorTransactionHandle, ConnectorReadCodecError> {
        let payload = self
            .encode_transaction_payload(transaction)
            .map_err(|error| wire_error(self.owner(), error))?;
        Ok(dto::ConnectorTransactionHandle {
            connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                &payload,
            )),
        })
    }

    fn encode_split(
        &self,
        split: &ConnectorReadSplit,
    ) -> Result<dto::ConnectorSplit, ConnectorReadCodecError> {
        let payload = self
            .encode_split_payload(split)
            .map_err(|error| wire_error(self.owner(), error))?;
        let connector_payload = Some(crate::connector_common::encode_connector_payload_message(
            payload.connector_payload(),
        ));
        let category = match payload.category() {
            ConnectorReadSplitCategory::Data => {
                dto::connector_split::Category::Data(dto::DataSplit { connector_payload })
            }
            ConnectorReadSplitCategory::TableChanges => {
                dto::connector_split::Category::TableChanges(dto::TableChangesSplitCategory {
                    connector_payload,
                })
            }
            ConnectorReadSplitCategory::ChangeWindow => {
                dto::connector_split::Category::ChangeWindow(dto::ChangeWindowSplitCategory {
                    connector_payload,
                })
            }
            ConnectorReadSplitCategory::SystemManifest => {
                dto::connector_split::Category::SystemManifest(dto::SystemManifestSplitCategory {
                    connector_payload,
                })
            }
            ConnectorReadSplitCategory::SystemRelation => {
                dto::connector_split::Category::SystemRelation(dto::SystemRelationSplitCategory {
                    connector_payload,
                })
            }
        };
        let facts = split.facts();
        Ok(dto::ConnectorSplit {
            split_weight_raw: facts.split_weight().raw_value(),
            remotely_accessible: facts.remotely_accessible(),
            addresses: facts
                .addresses()
                .iter()
                .map(|address| dto::HostAddress {
                    host: address.host().to_owned(),
                    port: u32::from(address.port()),
                })
                .collect(),
            affinity_key: facts.affinity_key().map(ToOwned::to_owned),
            retained_size_in_bytes: facts.retained_size_in_bytes(),
            category: Some(category),
        })
    }
}

/// Wire-to-BE half of the connector read codec contract.
///
/// A decoder is the only directional interface allowed to construct opaque
/// connector handles from a validated carrier.
pub trait ConnectorReadDecoder: Send + Sync {
    fn owner(&self) -> &str;

    fn decode_relation(
        &self,
        relation: &CatalogTableHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadRelation, ConnectorReadCodecError>;

    fn decode_column(
        &self,
        column: &ValidatedColumnHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, ConnectorReadCodecError>;

    fn decode_transaction(
        &self,
        transaction: &ValidatedTransactionHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, ConnectorReadCodecError>;

    fn decode_split(
        &self,
        split: &ValidatedConnectorSplit,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadSplit, ConnectorReadCodecError>;

    fn decode_tuple_domain(
        &self,
        domain: &dto::TupleDomain,
        path: FieldPath,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<TupleDomain<ConnectorReadColumnHandle>, ConnectorReadCodecError> {
        let validated = decode_tuple_domain(domain, path)
            .map_err(|error| ConnectorReadCodecError::new(self.owner(), error))?;
        let Some(domains) = validated.domains() else {
            return Ok(TupleDomain::none());
        };
        let mut decoded = BTreeMap::new();
        for (column, value) in domains {
            decoded.insert(self.decode_column(column, control)?, value.clone());
        }
        TupleDomain::with_column_domains(decoded).map_err(|error| {
            ConnectorReadCodecError::invalid(
                self.owner(),
                FieldPath::root("tuple_domain"),
                error.to_string(),
            )
        })
    }

    fn decode_validated_tuple_domain(
        &self,
        domain: &TupleDomain<ValidatedColumnHandle>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<TupleDomain<ConnectorReadColumnHandle>, ConnectorReadCodecError> {
        let Some(domains) = domain.domains() else {
            return Ok(TupleDomain::none());
        };
        let mut decoded = BTreeMap::new();
        for (column, value) in domains {
            decoded.insert(self.decode_column(column, control)?, value.clone());
        }
        TupleDomain::with_column_domains(decoded).map_err(|error| {
            ConnectorReadCodecError::invalid(
                self.owner(),
                FieldPath::root("tuple_domain"),
                error.to_string(),
            )
        })
    }

    fn decode_assignment(
        &self,
        assignment: &dto::ScanAssignment,
        path: FieldPath,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Assignment<ConnectorReadColumnHandle>, ConnectorReadCodecError> {
        let validated = super::ScanAssignment::parse(assignment.clone(), path.clone())
            .map_err(|error| ConnectorReadCodecError::new(self.owner(), error))?;
        Assignment::try_new(
            validated.variable(),
            self.decode_column(validated.column(), control)?,
            validated.value_type(),
        )
        .map_err(|error| ConnectorReadCodecError::invalid(self.owner(), path, error.to_string()))
    }

    fn decode_scheduled_split(
        &self,
        scheduled: &ScheduledSplit,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<DecodedScheduledReadSplit, ConnectorReadCodecError> {
        Ok(DecodedScheduledReadSplit::new(
            ReceivedScheduledSplit::from_scheduled(scheduled),
            self.decode_split(scheduled.split(), control)?,
        ))
    }
}

impl<T> ConnectorReadDecoder for T
where
    T: ConnectorReadWireDecoder + ?Sized,
{
    fn owner(&self) -> &str {
        ConnectorReadWireDecoder::owner(self)
    }

    fn decode_relation(
        &self,
        relation: &CatalogTableHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadRelation, ConnectorReadCodecError> {
        let kind = match relation.relation_kind() {
            super::ConnectorRelationKind::Table => {
                novarocks_connector_types::ConnectorReadRelationKind::Table
            }
            super::ConnectorRelationKind::TableFunction => {
                novarocks_connector_types::ConnectorReadRelationKind::TableFunction
            }
            super::ConnectorRelationKind::ChangeWindow => {
                novarocks_connector_types::ConnectorReadRelationKind::ChangeWindow
            }
            super::ConnectorRelationKind::SystemTable => {
                novarocks_connector_types::ConnectorReadRelationKind::SystemTable
            }
            super::ConnectorRelationKind::MergeTable => {
                novarocks_connector_types::ConnectorReadRelationKind::MergeTable
            }
        };
        let payload = ConnectorReadRelationPayload::new(
            kind,
            relation.relation().connector_payload().clone(),
            relation.transaction().connector_payload().clone(),
        );
        validate_decoded_relation(self.owner(), relation, &payload)?;
        self.decode_relation_payload(&payload, control)
            .map_err(|error| wire_error(self.owner(), error))
    }

    fn decode_column(
        &self,
        column: &ValidatedColumnHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadColumnHandle, ConnectorReadCodecError> {
        self.decode_column_payload(column.connector_payload(), control)
            .map_err(|error| wire_error(self.owner(), error))
    }

    fn decode_transaction(
        &self,
        transaction: &ValidatedTransactionHandle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadTransactionHandle, ConnectorReadCodecError> {
        self.decode_transaction_payload(transaction.connector_payload(), control)
            .map_err(|error| wire_error(self.owner(), error))
    }

    fn decode_split(
        &self,
        split: &ValidatedConnectorSplit,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ConnectorReadSplit, ConnectorReadCodecError> {
        let category = match split.category() {
            super::SplitCategory::Data => ConnectorReadSplitCategory::Data,
            super::SplitCategory::TableChanges => ConnectorReadSplitCategory::TableChanges,
            super::SplitCategory::ChangeWindow => ConnectorReadSplitCategory::ChangeWindow,
            super::SplitCategory::SystemManifest => ConnectorReadSplitCategory::SystemManifest,
            super::SplitCategory::SystemRelation => ConnectorReadSplitCategory::SystemRelation,
        };
        self.decode_split_payload(
            &ConnectorReadSplitPayload::new(category, split.connector_payload().clone()),
            split.facts(),
            control,
        )
        .map_err(|error| wire_error(self.owner(), error))
    }
}

fn validate_encoded_relation(
    owner: &str,
    payload: &ConnectorReadRelationPayload,
) -> Result<(), ConnectorReadCodecError> {
    let table = payload.table().header();
    let view = payload.view().header();
    if table.category() != novarocks_connector_types::ConnectorCodecCategory::ReadTable
        || view.category() != novarocks_connector_types::ConnectorCodecCategory::ReadView
        || table.connector_name() != view.connector_name()
        || table.catalog() != view.catalog()
    {
        return Err(ConnectorReadCodecError::invalid(
            owner,
            FieldPath::root("catalog_table_handle"),
            "connector relation payloads disagree on category or binding",
        ));
    }
    Ok(())
}

fn validate_decoded_relation(
    owner: &str,
    relation: &CatalogTableHandle,
    payload: &ConnectorReadRelationPayload,
) -> Result<(), ConnectorReadCodecError> {
    validate_encoded_relation(owner, payload)?;
    if relation.catalog_handle() != payload.table().header().catalog() {
        return Err(ConnectorReadCodecError::invalid(
            owner,
            FieldPath::root("catalog_table_handle").field("catalog_handle"),
            "public catalog handle does not match connector relation payloads",
        ));
    }
    Ok(())
}

fn wire_error(owner: &str, error: ConnectorCodecError) -> ConnectorReadCodecError {
    let kind = match error.kind() {
        ConnectorCodecErrorKind::MissingField => ProtocolErrorKind::MissingField,
        ConnectorCodecErrorKind::InvalidEnum => ProtocolErrorKind::InvalidEnum,
        ConnectorCodecErrorKind::InvalidValue | ConnectorCodecErrorKind::UnknownField => {
            ProtocolErrorKind::InvalidValue
        }
        ConnectorCodecErrorKind::DuplicateField => ProtocolErrorKind::DuplicateField,
        ConnectorCodecErrorKind::InconsistentFields => ProtocolErrorKind::InconsistentFields,
        ConnectorCodecErrorKind::VersionMismatch => ProtocolErrorKind::VersionMismatch,
        ConnectorCodecErrorKind::CompileControl(cause) => {
            ProtocolErrorKind::CompileControl(cause.clone())
        }
        ConnectorCodecErrorKind::Domain(_)
        | ConnectorCodecErrorKind::Capacity
        | ConnectorCodecErrorKind::Unsupported => {
            return ConnectorReadCodecError::new(
                owner,
                ProtocolError::from_domain(FieldPath::root("connector_payload"), error),
            );
        }
    };
    ConnectorReadCodecError::new(
        owner,
        ProtocolError::new(
            FieldPath::root("connector_payload"),
            kind,
            format!("{}: {}", error.path(), error.detail()),
        ),
    )
}

/// Sequence facts carried beside a connector-private split after decoding.
///
/// They are scheduling metadata only. The receiver retains no payload evidence
/// for retransmission: duplicate classification is solely the queue watermark.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceivedScheduledSplit {
    sequence_id: u64,
    plan_node_id: i32,
}

impl ReceivedScheduledSplit {
    pub fn from_scheduled(split: &ScheduledSplit) -> Self {
        Self {
            sequence_id: split.sequence_id(),
            plan_node_id: split.plan_node_id(),
        }
    }

    pub const fn sequence_id(&self) -> u64 {
        self.sequence_id
    }

    pub const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }
}

#[derive(Clone, Debug)]
pub struct DecodedScheduledReadSplit {
    received: ReceivedScheduledSplit,
    split: ConnectorReadSplit,
}

impl DecodedScheduledReadSplit {
    pub const fn new(received: ReceivedScheduledSplit, split: ConnectorReadSplit) -> Self {
        Self { received, split }
    }

    pub const fn received(&self) -> &ReceivedScheduledSplit {
        &self.received
    }

    pub const fn split(&self) -> &ConnectorReadSplit {
        &self.split
    }

    pub fn into_parts(self) -> (ReceivedScheduledSplit, ConnectorReadSplit) {
        (self.received, self.split)
    }
}

/// Codec-only form of a frozen scan. Roles use this only at a protocol edge;
/// after decoding they retain the SPI values rather than DTO-backed handles.
#[derive(Clone, Debug)]
pub struct DecodedConnectorReadScan {
    relation: ConnectorReadRelation,
    assignments: Vec<Assignment<ConnectorReadColumnHandle>>,
    enforced_predicate: TupleDomain<ConnectorReadColumnHandle>,
    unenforced_predicate: TupleDomain<ConnectorReadColumnHandle>,
    remaining_expression: Option<novarocks_connector_types::ConnectorExpression>,
}

impl DecodedConnectorReadScan {
    pub fn decode(
        codec: &dyn ConnectorReadWireDecoder,
        source: &ConnectorTableScanSource,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, ConnectorReadCodecError> {
        let relation = codec.decode_relation(source.table(), control)?;
        let assignments = source
            .assignments()
            .iter()
            .enumerate()
            .map(|(index, assignment)| {
                codec.decode_assignment(
                    assignment.as_proto(),
                    FieldPath::root("connector_table_scan_source")
                        .field("assignments")
                        .index(index),
                    control,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            relation,
            assignments,
            enforced_predicate: codec
                .decode_validated_tuple_domain(source.enforced_predicate(), control)?,
            unenforced_predicate: codec
                .decode_validated_tuple_domain(source.unenforced_predicate(), control)?,
            remaining_expression: source.remaining_expression().cloned(),
        })
    }

    pub const fn relation(&self) -> &ConnectorReadRelation {
        &self.relation
    }

    pub fn assignments(&self) -> &[Assignment<ConnectorReadColumnHandle>] {
        &self.assignments
    }

    pub const fn enforced_predicate(&self) -> &TupleDomain<ConnectorReadColumnHandle> {
        &self.enforced_predicate
    }

    pub const fn unenforced_predicate(&self) -> &TupleDomain<ConnectorReadColumnHandle> {
        &self.unenforced_predicate
    }

    pub const fn remaining_expression(
        &self,
    ) -> Option<&novarocks_connector_types::ConnectorExpression> {
        self.remaining_expression.as_ref()
    }
}

impl novarocks_execution_types::failure::FailureProjection for ConnectorReadCodecError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.protocol.failure_fact()
    }
}

#[cfg(test)]
mod compile_control_tests {
    use super::*;
    use novarocks_scalar_types::CompileControlError;

    #[test]
    fn connector_domain_adapter_keeps_exact_resource_and_original_codec_path() {
        use novarocks_connector_types::{
            ConnectorDecodeLedger, ConnectorDecodeLimits, ConnectorFieldPath,
        };
        use novarocks_execution_types::failure::{FailureProjection, SharedFailureCause};
        let mut ledger =
            ConnectorDecodeLedger::new(ConnectorDecodeLimits::try_new(8, 8, 8, 8, 8).unwrap());
        ledger.charge_raw(7).unwrap();
        let original = ledger.charge_raw(2).unwrap_err();
        let codec = ConnectorCodecError::from_domain(
            ConnectorFieldPath::root("columns").index(17),
            original.clone(),
        );
        let fact = original.failure_fact();
        let error = wire_error("iceberg", codec.clone());
        assert_eq!(error.owner(), "iceberg");
        assert_eq!(error.protocol().path().to_string(), "connector_payload");
        assert!(matches!(
            error.protocol().kind(),
            ProtocolErrorKind::Domain(_)
        ));
        assert_eq!(error.protocol().failure_fact(), fact);
        let shared = std::error::Error::source(error.protocol())
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        let preserved = shared.downcast_ref::<ConnectorCodecError>().unwrap();
        assert_eq!(preserved, &codec);
        assert_eq!(preserved.path().to_string(), "columns[17]");
        let leaf = std::error::Error::source(preserved)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(leaf.downcast_ref::<ConnectorCodecError>(), Some(&original));
    }

    #[test]
    fn nominal_capacity_and_unsupported_keep_original_fact_quantities_and_source() {
        use novarocks_connector_types::{
            ConnectorDecodeLedger, ConnectorDecodeLimits, ConnectorFieldPath,
        };
        use novarocks_execution_types::failure::{
            FailureClass, FailureProjection, SharedFailureCause,
        };
        let mut ledger =
            ConnectorDecodeLedger::new(ConnectorDecodeLimits::try_new(8, 8, 8, 8, 8).unwrap());
        ledger.charge_raw(7).unwrap();
        let known = ledger.charge_raw(2).unwrap_err();
        let unknown = ConnectorCodecError::new(
            ConnectorFieldPath::root("payload").field("header"),
            ConnectorCodecErrorKind::Capacity,
            "pure compilation was cancelled",
        );
        let unsupported = ConnectorCodecError::new(
            ConnectorFieldPath::root("payload").field("header"),
            ConnectorCodecErrorKind::Unsupported,
            "dependency permission denied",
        );
        for original in [known, unknown, unsupported] {
            let fact = original.failure_fact();
            let error = wire_error("iceberg", original.clone());
            let protocol = error.protocol();
            assert_eq!(error.owner(), "iceberg");
            assert_eq!(protocol.path().to_string(), "connector_payload");
            assert!(matches!(protocol.kind(), ProtocolErrorKind::Domain(_)));
            assert_eq!(protocol.failure_fact(), fact);
            let shared = std::error::Error::source(protocol)
                .unwrap()
                .downcast_ref::<SharedFailureCause>()
                .unwrap();
            assert_eq!(
                shared.downcast_ref::<ConnectorCodecError>(),
                Some(&original)
            );
            if original.kind() == &ConnectorCodecErrorKind::Unsupported {
                assert_eq!(fact.class(), FailureClass::Unsupported);
                assert_eq!(fact.reason().code(), 166);
                assert!(fact.resource().is_none());
            } else {
                assert_eq!(fact.class(), FailureClass::Resource);
                assert_eq!(fact.reason().code(), 167);
                if let Some(resource) = fact.resource() {
                    assert_eq!(
                        (
                            resource.requested,
                            resource.required_growth,
                            resource.committed,
                            resource.limit,
                            resource.live
                        ),
                        (Some(2), Some(2), Some(7), Some(8), None)
                    );
                } else {
                    assert_eq!(original.path().to_string(), "payload.header");
                }
            }
        }
    }

    #[test]
    fn connector_control_adapter_preserves_exact_typed_cause() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let error = wire_error("paimon", ConnectorCodecError::from(cause.clone()));
            let outer_source = std::error::Error::source(&error).unwrap();
            assert_eq!(
                outer_source.downcast_ref::<ProtocolError>(),
                Some(error.protocol())
            );
            assert_eq!(
                error.protocol().kind(),
                &ProtocolErrorKind::CompileControl(cause.clone())
            );
            assert_eq!(
                std::error::Error::source(error.protocol())
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
        }
        use novarocks_execution_types::failure::{FailureProjection, SharedFailureCause};
        let original = ConnectorCodecError::new(
            novarocks_connector_types::ConnectorFieldPath::root("payload"),
            ConnectorCodecErrorKind::Capacity,
            "pure compilation was cancelled",
        );
        let diagnostic = wire_error("paimon", original.clone());
        assert!(matches!(
            diagnostic.protocol().kind(),
            ProtocolErrorKind::Domain(_)
        ));
        assert_eq!(
            diagnostic.protocol().failure_fact(),
            original.failure_fact()
        );
        assert!(diagnostic.protocol().failure_fact().resource().is_none());
        let source = std::error::Error::source(diagnostic.protocol())
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(
            source.downcast_ref::<ConnectorCodecError>(),
            Some(&original)
        );
    }
}
