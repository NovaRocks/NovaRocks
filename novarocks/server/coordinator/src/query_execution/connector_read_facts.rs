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

pub(crate) use novarocks_table_write::target_facts::observe_delete_target_on_ref;

#[cfg(test)]
use integration::*;
#[cfg(test)]
use novarocks_query::connector_read_facts::ConnectorReadError;
pub(crate) use novarocks_query::connector_read_facts::{
    CoordinatorConnectorReadFacts, request_control_for,
};
#[cfg(test)]
mod integration {
    pub(super) use novarocks_catalog::ConnectorControlHost;
    pub(super) use novarocks_connector_api::connector::*;
    pub(super) use novarocks_coordination::RuntimeSplitPlacement;
    pub(super) use novarocks_query::connector_read_facts::test_support::*;

    pub(super) use futures::task::AtomicWaker;

    pub(super) use std::{collections::BTreeMap, sync::Arc};

    pub(super) use novarocks_catalog_types::naming::TableIdentity;
    pub(super) use novarocks_connector_api::connector::read_stack::negotiation::{
        ReadNegotiated, ReadNegotiation, ReadPushdownDisposition, ReadPushdownOp,
        ReadPushdownOutcome,
    };

    pub(super) use novarocks_connector_api::connector::read_stack::runtime::ConnectorReadAssignment;
    pub(super) use novarocks_connector_api::connector::read_stack::{
        ConnectorReadColumnHandle, ConnectorReadConstraint, ConnectorReadMetadata,
        ConnectorReadPublicSchema, ConnectorReadRelationPurpose, ConnectorReadRequestControl,
        ConnectorReadTableHandle, ConnectorSession, SchemaTableName,
    };

    pub(super) use novarocks_connector_types::{
        ConnectorError, ConnectorReadDistribution, ConnectorReadNullOrdering,
        ConnectorReadProperties, ConnectorReadSortDirection, ConnectorValueType, Constraint,
        Domain, LocalConnectorBindingKey, Range, ValueSet,
    };

    pub(super) use novarocks_physical_plan::{NullOrdering, SortDirection};

    pub(super) use novarocks_query::preparation::ReadAccessSink;

    pub(super) use novarocks_sql::compiler::ScanFilterDecision;
    pub(super) use novarocks_sql::compiler::{
        ConnectorReadColumnNeed, ConnectorReadLimitFact, ConnectorReadNeed,
        ConnectorReadRelationNeed, ConnectorReadVersionNeed, ProjectedReadDistribution,
    };

    pub(super) use novarocks_sql::planning::catalog::MetadataTableKind;

    pub(super) use crate::catalog_application::query_bindings::QueryTableBindingStore;
    pub(super) use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
    pub(super) use novarocks_query::preparation::bindings::QueryFrozenReadInput;
}
#[cfg(test)]
mod late_deposit_tests;
#[cfg(test)]
mod tests;
