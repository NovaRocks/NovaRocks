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

//! Transport-neutral connector read runtime contracts.
//!
//! The public values in this module deliberately reveal only a binding and
//! neutral scheduling or planning facts.  Their connector payloads are private
//! to this crate.  A connector supplies concrete associated types to the
//! generic adapter in the sibling module; FE and BE consume only these values
//! and the service traits below.

use novarocks_connector_types::ConnectorReadRelationKind;
use novarocks_connector_types::ConnectorReadRelationVersion;
use novarocks_connector_types::{ConnectorExpression, Constraint, TupleDomain};
use novarocks_connector_types::{
    ConnectorReadBinding, ConnectorReadChangeWindow, ConnectorReadSourceProjection,
};
use std::any::Any;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Formatter};
use std::marker::PhantomData;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::connector::read_stack::ConnectorMvTargetPartitionSelection;
use crate::connector::read_stack::page_source::ConnectorPreparationStart;
use crate::connector::read_stack::{
    Assignment, ColumnHandle, ConnectorSession, ConnectorSplitBatch, ConnectorTurn, DynamicFilter,
    DynamicFilterSnapshot, HostAddress, OwnedConnectorPageStream, SchemaTableName, SplitWeight,
    SystemTableUnitHint,
};
use crate::connector::{
    ConnectorAttemptContext, ConnectorError, ConnectorExecutionResources, ConnectorPinnedFileSet,
    ConnectorPlanningContext, ConnectorRequestContext,
};

mod source_preparation;
pub use source_preparation::{
    ConnectorPreparedSourceRead, ConnectorPreparedSourceReadFuture,
    ConnectorReadSourcePreparationRequest, ConnectorReadSplitPreparation,
};

#[derive(Clone)]
struct OpaquePayload(Arc<dyn Any + Send + Sync>);

impl OpaquePayload {
    fn new<T: Send + Sync + 'static>(value: T) -> Self {
        Self(Arc::new(value))
    }

    fn downcast_ref<T: 'static>(&self) -> Option<&T> {
        self.0.downcast_ref()
    }
}

macro_rules! opaque_handle {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone)]
        pub struct $name {
            binding: ConnectorReadBinding,
            #[allow(dead_code)] // Transaction recovery is introduced by the codec boundary in T30.
            payload: OpaquePayload,
        }

        impl $name {
            pub const fn binding(&self) -> &ConnectorReadBinding {
                &self.binding
            }
        }

        impl Debug for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
                formatter
                    .debug_struct(stringify!($name))
                    .field("binding", &self.binding)
                    .finish_non_exhaustive()
            }
        }
    };
}

opaque_handle!(
    /// A connector-bound table handle whose payload is intentionally inaccessible.
    ///
    /// ```compile_fail
    /// use crate::connector::read_stack::ConnectorReadTableHandle;
    ///
    /// fn leak(handle: ConnectorReadTableHandle) {
    ///     let _ = handle.payload;
    /// }
    /// ```
    ConnectorReadTableHandle
);
opaque_handle!(ConnectorReadTransactionHandle);

#[derive(Clone)]
pub struct ConnectorReadSplit {
    binding: ConnectorReadBinding,
    facts: ConnectorReadSplitFacts,
    payload: OpaquePayload,
}

impl ConnectorReadSplit {
    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    pub const fn facts(&self) -> &ConnectorReadSplitFacts {
        &self.facts
    }
}

impl Debug for ConnectorReadSplit {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorReadSplit")
            .field("binding", &self.binding)
            .field("facts", &self.facts)
            .finish_non_exhaustive()
    }
}

/// A column's equality and ordering delegate to its connector's concrete
/// `ColumnHandle`, without exposing that payload outside the adapter.
#[derive(Clone)]
pub struct ConnectorReadColumnHandle {
    binding: ConnectorReadBinding,
    payload: OpaquePayload,
    comparison: Arc<dyn ErasedColumnComparison>,
}

/// Private connector-erased ordering for an opaque column payload. It is never
/// derived from wire bytes, pointer identity, or a role-visible token.
trait ErasedColumnComparison: Send + Sync {
    fn compare(&self, left: &OpaquePayload, right: &OpaquePayload) -> Option<Ordering>;
}

struct TypedColumnComparison<C>(PhantomData<fn() -> C>);

impl<C: ColumnHandle> ErasedColumnComparison for TypedColumnComparison<C> {
    fn compare(&self, left: &OpaquePayload, right: &OpaquePayload) -> Option<Ordering> {
        Some(left.downcast_ref::<C>()?.cmp(right.downcast_ref::<C>()?))
    }
}

impl ConnectorReadColumnHandle {
    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }
}

impl Debug for ConnectorReadColumnHandle {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorReadColumnHandle")
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

impl PartialEq for ConnectorReadColumnHandle {
    fn eq(&self, other: &Self) -> bool {
        self.binding == other.binding
            && self
                .comparison
                .compare(&self.payload, &other.payload)
                .is_some_and(Ordering::is_eq)
    }
}

impl Eq for ConnectorReadColumnHandle {}

impl PartialOrd for ConnectorReadColumnHandle {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ConnectorReadColumnHandle {
    fn cmp(&self, other: &Self) -> Ordering {
        (
            self.binding.connector_name().as_str(),
            self.binding.catalog_handle().catalog_name().as_str(),
            self.binding.catalog_handle().version().as_bytes(),
        )
            .cmp(&(
                other.binding.connector_name().as_str(),
                other.binding.catalog_handle().catalog_name().as_str(),
                other.binding.catalog_handle().version().as_bytes(),
            ))
            .then_with(|| {
                self.comparison
                    .compare(&self.payload, &other.payload)
                    .expect("same read binding must carry one concrete column family")
            })
    }
}

impl ColumnHandle for ConnectorReadColumnHandle {}

/// Neutral scheduling facts carried alongside a connector split.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadSplitFacts {
    remotely_accessible: bool,
    addresses: Arc<[HostAddress]>,
    affinity_key: Option<Arc<str>>,
    split_weight: SplitWeight,
    retained_size_in_bytes: u64,
}

impl ConnectorReadSplitFacts {
    pub fn new(
        remotely_accessible: bool,
        addresses: Vec<HostAddress>,
        affinity_key: Option<impl AsRef<str>>,
        split_weight: SplitWeight,
        retained_size_in_bytes: u64,
    ) -> Self {
        Self {
            remotely_accessible,
            addresses: Arc::from(addresses),
            affinity_key: affinity_key.map(|value| Arc::from(value.as_ref())),
            split_weight,
            retained_size_in_bytes,
        }
    }

    pub const fn remotely_accessible(&self) -> bool {
        self.remotely_accessible
    }

    pub fn addresses(&self) -> &[HostAddress] {
        &self.addresses
    }

    pub fn affinity_key(&self) -> Option<&str> {
        self.affinity_key.as_deref()
    }

    pub const fn split_weight(&self) -> SplitWeight {
        self.split_weight
    }

    pub const fn retained_size_in_bytes(&self) -> u64 {
        self.retained_size_in_bytes
    }
}

pub type ConnectorReadConstraint = Constraint<ConnectorReadColumnHandle>;
pub type ConnectorReadDynamicFilterSnapshot = DynamicFilterSnapshot<ConnectorReadColumnHandle>;
pub type ConnectorReadDynamicFilter = dyn DynamicFilter<ConnectorReadColumnHandle>;
pub type ConnectorReadAssignment = Assignment<ConnectorReadColumnHandle>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadColumnBinding {
    name: Arc<str>,
    column: ConnectorReadColumnHandle,
    hidden: bool,
}

impl ConnectorReadColumnBinding {
    pub fn new(name: impl AsRef<str>, column: ConnectorReadColumnHandle, hidden: bool) -> Self {
        Self {
            name: Arc::from(name.as_ref()),
            column,
            hidden,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn column(&self) -> &ConnectorReadColumnHandle {
        &self.column
    }

    pub const fn is_hidden(&self) -> bool {
        self.hidden
    }
}

#[derive(Clone, Debug)]
pub struct ConnectorReadFilterApplication {
    handle: ConnectorReadTableHandle,
    remaining_constraint: ConnectorReadConstraint,
    remaining_expression: Option<ConnectorExpression>,
}

impl ConnectorReadFilterApplication {
    pub const fn new(
        handle: ConnectorReadTableHandle,
        remaining_constraint: ConnectorReadConstraint,
        remaining_expression: Option<ConnectorExpression>,
    ) -> Self {
        Self {
            handle,
            remaining_constraint,
            remaining_expression,
        }
    }

    pub const fn handle(&self) -> &ConnectorReadTableHandle {
        &self.handle
    }

    pub fn into_handle(self) -> ConnectorReadTableHandle {
        self.handle
    }

    pub const fn remaining_constraint(&self) -> &ConnectorReadConstraint {
        &self.remaining_constraint
    }

    pub const fn remaining_expression(&self) -> Option<&ConnectorExpression> {
        self.remaining_expression.as_ref()
    }
}

#[derive(Clone, Debug)]
pub struct ConnectorReadLimitApplication {
    handle: ConnectorReadTableHandle,
    limit_guaranteed: bool,
}

impl ConnectorReadLimitApplication {
    pub const fn new(handle: ConnectorReadTableHandle, limit_guaranteed: bool) -> Self {
        Self {
            handle,
            limit_guaranteed,
        }
    }

    pub const fn handle(&self) -> &ConnectorReadTableHandle {
        &self.handle
    }

    pub fn into_handle(self) -> ConnectorReadTableHandle {
        self.handle
    }

    pub const fn limit_guaranteed(&self) -> bool {
        self.limit_guaranteed
    }
}

#[derive(Clone, Debug)]
pub struct ConnectorReadSystemTablePlan {
    handle: ConnectorReadTableHandle,
    unit_hint: SystemTableUnitHint,
}

impl ConnectorReadSystemTablePlan {
    pub const fn new(handle: ConnectorReadTableHandle, unit_hint: SystemTableUnitHint) -> Self {
        Self { handle, unit_hint }
    }

    pub const fn handle(&self) -> &ConnectorReadTableHandle {
        &self.handle
    }

    pub fn into_handle(self) -> ConnectorReadTableHandle {
        self.handle
    }

    pub const fn unit_hint(&self) -> SystemTableUnitHint {
        self.unit_hint
    }
}

#[derive(Clone, Debug)]
pub struct ConnectorReadRelation {
    kind: ConnectorReadRelationKind,
    table: ConnectorReadTableHandle,
    transaction: ConnectorReadTransactionHandle,
    execution: Option<ConnectorReadExecutionInput>,
    credential_set_id: Option<novarocks_connector_types::CredentialSetId>,
}

opaque_handle!(
    /// Immutable execution input authored for the exact read binding.
    ConnectorReadExecutionInput
);

pub(super) fn execution_input<T: Send + Sync + 'static>(
    binding: ConnectorReadBinding,
    input: T,
) -> ConnectorReadExecutionInput {
    ConnectorReadExecutionInput {
        binding,
        payload: OpaquePayload::new(input),
    }
}

pub(super) fn execution_value<T: 'static>(input: &ConnectorReadExecutionInput) -> Option<&T> {
    input.payload.downcast_ref()
}

impl ConnectorReadRelation {
    pub const fn new(
        kind: ConnectorReadRelationKind,
        table: ConnectorReadTableHandle,
        transaction: ConnectorReadTransactionHandle,
    ) -> Self {
        Self {
            kind,
            table,
            transaction,
            execution: None,
            credential_set_id: None,
        }
    }

    pub const fn kind(&self) -> ConnectorReadRelationKind {
        self.kind
    }

    pub const fn table(&self) -> &ConnectorReadTableHandle {
        &self.table
    }

    pub const fn transaction(&self) -> &ConnectorReadTransactionHandle {
        &self.transaction
    }

    pub const fn credential_set_id(&self) -> Option<novarocks_connector_types::CredentialSetId> {
        self.credential_set_id
    }

    pub(super) fn with_execution(
        mut self,
        execution: ConnectorReadExecutionInput,
        set_id: Option<novarocks_connector_types::CredentialSetId>,
    ) -> Self {
        self.credential_set_id = set_id;
        self.execution = Some(execution);
        self
    }

    pub const fn execution(&self) -> Option<&ConnectorReadExecutionInput> {
        self.execution.as_ref()
    }

    pub fn into_parts(
        self,
    ) -> (
        ConnectorReadRelationKind,
        ConnectorReadTableHandle,
        ConnectorReadTransactionHandle,
    ) {
        (self.kind, self.table, self.transaction)
    }
}

/// Original frozen selection, carried unchanged through physical observation.
#[derive(Clone, Debug)]
pub enum ConnectorReadRelationPreparationKind {
    Table {
        version: ConnectorReadRelationVersion,
        reference: Option<String>,
    },
    RowMutationCurrent(crate::connector::ConnectorRowMutationCurrent),
    RowMutationMatch {
        table: crate::connector::ConnectorTableHandle,
        original_source: crate::connector::ConnectorProcessLocalPayload,
        snapshot_id: Option<i64>,
        preparation_identity: crate::connector::ConnectorRowMutationPreparationIdentity,
        source_schema_digest: [u8; 32],
    },
    FrozenMvTarget {
        table: crate::connector::ConnectorTableHandle,
        original_source: crate::connector::ConnectorProcessLocalPayload,
        object_id: crate::connector::ConnectorTableObjectId,
        snapshot_id: Option<i64>,
        selection: Option<super::ConnectorMvTargetPartitionSelection>,
    },
    /// Full ordinary read of the exact frozen MV storage object, with
    /// content target integrity and required position identity.
    FrozenMvContentTarget {
        table: crate::connector::ConnectorTableHandle,
        original_source: crate::connector::ConnectorProcessLocalPayload,
        object_id: crate::connector::ConnectorTableObjectId,
        snapshot_id: i64,
    },
    Metadata {
        request: Option<novarocks_connector_types::ConnectorReadMetadataRequest>,
    },
    Delta {
        window: ConnectorReadChangeWindow,
    },
    TableFunction,
    /// File events within a strict snapshot window.
    TableChanges {
        window: ConnectorReadChangeWindow,
    },
    MvTarget {
        object_id: crate::connector::ConnectorTableObjectId,
        snapshot_id: Option<i64>,
    },
    MvTargetPartition {
        selection: super::ConnectorMvTargetPartitionSelection,
    },
    PinnedFileSet {
        pinned: crate::connector::ConnectorPinnedFileSet,
    },
}

/// The exact base-table metadata and read facts from one original observation.
#[derive(Clone, Debug)]
pub struct ConnectorReadOriginalTableObservation {
    pub table: crate::connector::ConnectorTableHandle,
    pub source: crate::connector::ConnectorProcessLocalPayload,
}

/// How the original statement will use this relation's file enumeration.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ConnectorReadRelationPurpose {
    #[default]
    FullObservation,
    /// An ordinary query needs all matching rows and permits a partial file inventory.
    OrdinaryBaseTableScan,
    /// An ordinary query that still needs a complete file inventory.
    OrdinaryFullTableScan,
}

#[derive(Clone, Debug)]
pub struct ConnectorReadRelationPreparationRequest {
    name: SchemaTableName,
    kind: ConnectorReadRelationPreparationKind,
    purpose: ConnectorReadRelationPurpose,
    filter_offer: bool,
    partition_filter: Option<novarocks_connector_types::PartitionFilter>,
    original_table: Option<ConnectorReadOriginalTableObservation>,
}
impl ConnectorReadRelationPreparationRequest {
    pub const fn new(name: SchemaTableName, kind: ConnectorReadRelationPreparationKind) -> Self {
        Self {
            name,
            kind,
            purpose: ConnectorReadRelationPurpose::FullObservation,
            filter_offer: false,
            partition_filter: None,
            original_table: None,
        }
    }
    pub const fn with_purpose(mut self, purpose: ConnectorReadRelationPurpose) -> Self {
        self.purpose = purpose;
        self
    }
    pub const fn purpose(&self) -> ConnectorReadRelationPurpose {
        self.purpose
    }
    pub fn with_partition_filter(
        mut self,
        filter: Option<novarocks_connector_types::PartitionFilter>,
    ) -> Self {
        self.partition_filter = filter;
        self
    }
    pub fn partition_filter(&self) -> Option<&novarocks_connector_types::PartitionFilter> {
        self.partition_filter.as_ref()
    }
    pub const fn with_filter_offer(mut self, filter_offer: bool) -> Self {
        self.filter_offer = filter_offer;
        self
    }
    pub const fn has_filter_offer(&self) -> bool {
        self.filter_offer
    }
    pub const fn name(&self) -> &SchemaTableName {
        &self.name
    }
    pub const fn kind(&self) -> &ConnectorReadRelationPreparationKind {
        &self.kind
    }
    pub fn with_original_table(mut self, original: ConnectorReadOriginalTableObservation) -> Self {
        self.original_table = Some(original);
        self
    }
    pub fn original_table(&self) -> Option<&ConnectorReadOriginalTableObservation> {
        self.original_table.as_ref()
    }
}

pub struct ConnectorReadOpenedRelation {
    handle: ConnectorReadTableHandle,
    unit_hint: Option<super::SystemTableUnitHint>,
}
impl ConnectorReadOpenedRelation {
    pub(crate) const fn new(
        handle: ConnectorReadTableHandle,
        unit_hint: Option<super::SystemTableUnitHint>,
    ) -> Self {
        Self { handle, unit_hint }
    }
    pub fn into_parts(self) -> (ConnectorReadTableHandle, Option<super::SystemTableUnitHint>) {
        (self.handle, self.unit_hint)
    }
}

/// One completed Connector relation observation, consumed by its exact original
/// adapter. No schema observer, executable callback, grant, or pending F lives
/// in this carrier. The original Connector/SDK backing has independent custody.
pub struct ConnectorReadRelationPreparation {
    binding: ConnectorReadBinding,
    facts: Box<dyn Any + Send + Sync>,
}
impl ConnectorReadRelationPreparation {
    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }
    pub(crate) fn new<T: Any + Send + Sync>(binding: ConnectorReadBinding, facts: T) -> Self {
        Self {
            binding,
            facts: Box::new(facts),
        }
    }
    pub(crate) fn into_facts<T: Any + Send + Sync>(
        self,
        binding: &ConnectorReadBinding,
    ) -> Result<T, ConnectorError> {
        if &self.binding != binding {
            return Err(binding_error());
        }
        self.facts
            .downcast::<T>()
            .map(|facts| *facts)
            .map_err(|_| type_error())
    }
}
impl Debug for ConnectorReadRelationPreparation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorReadRelationPreparation")
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}
pub type ConnectorReadRelationPreparationFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<Option<ConnectorReadRelationPreparation>, ConnectorError>,
            > + Send
            + 'a,
    >,
>;

/// Coordinator-facing read services. They are transport neutral and never
/// expose the concrete payload of a returned handle.
pub trait ConnectorReadMetadata: Send + Sync {
    /// Pure planning on previously authorized inputs. A refusal leaves all
    /// local operators in place and creates no execution binding.
    fn apply_relation(
        &self,
        _session: &ConnectorSession,
        _inputs: &[novarocks_connector_types::relation::RelationInput<
            '_,
            ConnectorReadTableHandle,
            ConnectorReadColumnHandle,
        >],
        _proposal: &novarocks_connector_types::relation::RelationProposal,
    ) -> Result<
        Option<
            novarocks_connector_types::relation::AppliedRelation<
                ConnectorReadTableHandle,
                ConnectorReadColumnHandle,
            >,
        >,
        ConnectorError,
    > {
        Ok(None)
    }

    fn prepare_source_read<'a>(
        &'a self,
        _session: &'a ConnectorSession,
        _request: &'a ConnectorReadSourcePreparationRequest,
        _cpu: &'a Arc<dyn crate::connector::ConnectorMetadataCpuPort>,
        _original: &'a crate::connector::ConnectorOriginalResultScope,
        _owner: &'a mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> ConnectorPreparedSourceReadFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "read generation does not prepare frozen source reads",
            ))
        })
    }

    fn project_prepared_source_read(
        &self,
        _session: &ConnectorSession,
        _source: &ConnectorPreparedSourceRead,
        _projection: ConnectorReadSourceProjection,
    ) -> Result<ConnectorReadTableHandle, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "read generation does not project frozen source reads",
        ))
    }

    fn prepare_relation<'a>(
        &'a self,
        _session: &'a ConnectorSession,
        _request: &'a ConnectorReadRelationPreparationRequest,
    ) -> ConnectorReadRelationPreparationFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "read generation does not support asynchronous relation preparation",
            ))
        })
    }
    fn create_prepared_relation(
        &self,
        _prepared: ConnectorReadRelationPreparation,
    ) -> Result<Option<ConnectorReadOpenedRelation>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "read generation does not support prepared relation creation",
        ))
    }

    /// Exact installed read generation served by this metadata view.
    fn binding(&self) -> &ConnectorReadBinding;

    /// Freeze an opaque table with the transaction of its exact installed
    /// connector binding.  Roles can retain the resulting relation but cannot
    /// inspect or manufacture its transaction payload.
    fn relation(
        &self,
        session: &ConnectorSession,
        kind: ConnectorReadRelationKind,
        table: ConnectorReadTableHandle,
    ) -> Result<ConnectorReadRelation, ConnectorError>;

    fn get_table_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        version: ConnectorReadRelationVersion,
        reference: Option<&str>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError>;

    /// Freeze the complete MV target at its admitted object and snapshot.
    /// A missing snapshot is not permission to select another version. `None`
    /// requires the target to remain empty. This is separate from historical
    /// table reads so connectors can use their current-ref observation scope.
    fn get_mv_target_handle(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _object_id: &crate::connector::ConnectorTableObjectId,
        _snapshot_id: Option<i64>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not support frozen MV target reads",
        ))
    }

    fn get_pinned_file_set_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        pinned: &ConnectorPinnedFileSet,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError>;

    /// Freeze a Known MV target partition selection on a connector-validated
    /// exact target and snapshot. Connectors that cannot prove file selection
    /// must return a snapshot-pinned unrestricted handle.
    fn get_mv_target_partition_handle(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _selection: &ConnectorMvTargetPartitionSelection,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not support MV target partition selection",
        ))
    }

    /// Validate one negotiated scan before its access is frozen. Columns come
    /// from this occurrence's static predicates, including engine residuals.
    fn validate_partition_filter(
        &self,
        _table: &ConnectorReadTableHandle,
        _columns: &[&ConnectorReadColumnHandle],
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "Connector does not support required partition filters",
        ))
    }

    /// Observe an already prepared selection, without repeating partition
    /// enumeration or changing the handle used by execution.
    fn selection_statistics<'a>(
        &'a self,
        _session: &'a ConnectorSession,
        _table: &'a ConnectorReadTableHandle,
        _columns: &'a [&'a ConnectorReadColumnHandle],
        _request: &'a ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        'a,
        Result<novarocks_connector_types::SelectionStatistics, ConnectorError>,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "Selection statistics are unavailable for this connector",
            ))
        })
    }

    /// Return fixed values for all requested columns of the prepared scan.
    /// Decline if any column is not covered or partition selection is partial.
    fn discrete_predicates(
        &self,
        _table: &ConnectorReadTableHandle,
        _columns: &[&ConnectorReadColumnHandle],
        _request: &ConnectorRequestContext,
    ) -> Result<Option<novarocks_connector_types::relation::DiscretePredicates>, ConnectorError>
    {
        Ok(None)
    }

    fn get_column_bindings(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
    ) -> Result<Vec<ConnectorReadColumnBinding>, ConnectorError>;

    /// Commit the negotiated read and publish its immutable facts.
    ///
    /// This is the counterpart to `negotiate` and the point where a read stops
    /// being negotiable. It happens once, enumerates no splits and returns no
    /// runtime capability. The answer carries what it froze so the caller can
    /// check it is the read it asked to commit; the facts are not reachable
    /// until it has.
    fn freeze(
        &self,
        _session: &ConnectorSession,
        _request: &super::negotiation::ReadFreezeRequest,
    ) -> Result<super::negotiation::ConnectorReadFrozen<ConnectorReadColumnHandle>, ConnectorError>
    {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not publish final static facts",
        ))
    }

    /// The exact public schema of a frozen read's assignment columns.
    ///
    /// Asked at freeze, with the frozen handle and the assignment columns in
    /// assignment order, repeats included. The answer has one field per column
    /// and is an immutable fact of that read: the connector's pure read compiler
    /// later checks the frozen public schema against this same author, so a
    /// caller carries it unchanged and never derives one from SQL names or
    /// engine types. Like `freeze`, this enumerates no splits and returns no
    /// runtime capability.
    fn read_public_schema(
        &self,
        _session: &ConnectorSession,
        _table: &ConnectorReadTableHandle,
        _columns: &[ConnectorReadColumnHandle],
        _creation: &mut super::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        super::ConnectorReadPublicSchema,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not publish a public read schema",
        )
        .into())
    }

    /// Offer a connector an ordered list of pushdowns and learn what it takes on.
    ///
    /// This is the one way a caller asks that question. It is pure and
    /// repeatable: the same offer against the same handle answers the same way
    /// and commits to nothing, so it can be asked while a decision is still
    /// open. Committing is a separate call - see `final_static_facts` - which
    /// happens once and freezes what was negotiated.
    fn negotiate(
        &self,
        session: &ConnectorSession,
        negotiation: &super::negotiation::ReadNegotiation,
    ) -> Result<super::negotiation::ReadNegotiated, ConnectorError>;

    fn get_system_table_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError>;

    /// Resolve a metadata relation while preserving its typed kind and version
    /// request. The legacy name-only method remains separate until its callers
    /// are retired; implementations must never infer missing request fields.
    fn get_system_table_plan_for_request(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _request: &novarocks_connector_types::ConnectorReadMetadataRequest,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not support typed metadata requests",
        ))
    }

    fn get_change_window_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        window: ConnectorReadChangeWindow,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError>;
}

/// One request-bound FE view of an exact connector read control generation.
/// The opaque request context never crosses a wire; it lets a connector bind
/// response-vended object-store access while preserving the generation-scoped
/// codec and registration lease.
#[derive(Clone)]
pub struct ConnectorReadRequestControl {
    metadata: Arc<dyn ConnectorReadMetadata>,
    splits: Arc<dyn ConnectorSplitManager>,
    binding: ConnectorReadBinding,
    attempt_access: ConnectorReadAttemptAccessMode,
}

#[derive(Clone)]
enum ConnectorReadAttemptAccessMode {
    Unsupported,
    Static(ConnectorReadBinding),
    Connector(Arc<dyn ConnectorReadAttemptAccessSealer>),
}

impl ConnectorReadRequestControl {
    /// Construct a request view that explicitly rejects attempt replacement.
    pub fn unsupported_attempt_access(
        metadata: Arc<dyn ConnectorReadMetadata>,
        splits: Arc<dyn ConnectorSplitManager>,
    ) -> Self {
        let binding = metadata.binding().clone();
        Self {
            metadata,
            splits,
            binding,
            attempt_access: ConnectorReadAttemptAccessMode::Unsupported,
        }
    }

    /// Construct a request view whose installed metadata and split services are
    /// sufficient for every attempt. This is an explicit connector contract;
    /// absence of a request factory does not imply static access.
    pub fn static_attempt_access(
        metadata: Arc<dyn ConnectorReadMetadata>,
        splits: Arc<dyn ConnectorSplitManager>,
        binding: ConnectorReadBinding,
    ) -> Self {
        Self {
            metadata,
            splits,
            binding: binding.clone(),
            attempt_access: ConnectorReadAttemptAccessMode::Static(binding),
        }
    }

    /// Construct a request view whose connector validates the final handle and
    /// reacquires the next attempt's request-scoped access.
    pub fn connector_reacquire_attempt_access(
        metadata: Arc<dyn ConnectorReadMetadata>,
        splits: Arc<dyn ConnectorSplitManager>,
        sealer: Arc<dyn ConnectorReadAttemptAccessSealer>,
    ) -> Self {
        let binding = metadata.binding().clone();
        Self {
            metadata,
            splits,
            binding,
            attempt_access: ConnectorReadAttemptAccessMode::Connector(sealer),
        }
    }

    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    pub fn metadata(&self) -> Arc<dyn ConnectorReadMetadata> {
        Arc::clone(&self.metadata)
    }

    pub fn splits(&self) -> Arc<dyn ConnectorSplitManager> {
        Arc::clone(&self.splits)
    }

    /// Seal the final rewritten-target predicate while this request still
    /// owns the matching connector sealer. The resulting fact carries no read
    /// authority and can outlive this request control.
    pub fn rewritten_target_fact(
        &self,
        frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorRewrittenTargetFact, ConnectorError> {
        if frozen.binding() != &self.binding {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "Rewritten-target predicate belongs to another read binding",
            ));
        }
        match &self.attempt_access {
            ConnectorReadAttemptAccessMode::Connector(sealer) => {
                sealer.rewritten_target_fact(frozen)
            }
            _ => Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "Connector read attempt access cannot seal rewritten-target predicates",
            )),
        }
    }

    /// Inspect only the original, already admitted DELETE target observation.
    pub fn observe_delete_target(
        &self,
        original: &ConnectorReadOriginalTableObservation,
    ) -> Result<Option<ConnectorDeleteTargetFacts>, ConnectorError> {
        self.observe_delete_target_on_ref(original, None)
    }

    /// Select a DELETE branch from the same original table observation.
    pub fn observe_delete_target_on_ref(
        &self,
        original: &ConnectorReadOriginalTableObservation,
        reference: Option<&str>,
    ) -> Result<Option<ConnectorDeleteTargetFacts>, ConnectorError> {
        match &self.attempt_access {
            ConnectorReadAttemptAccessMode::Connector(sealer) => {
                sealer.observe_delete_target(original, reference)
            }
            _ => Ok(None),
        }
    }

    /// Ask the original connector for the exact partition proof behind DELETE.
    pub async fn seal_delete_condition(
        &self,
        frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorDeleteConditionOutcome, ConnectorError> {
        if frozen.binding() != &self.binding {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "Delete predicate belongs to another read binding",
            ));
        }
        match &self.attempt_access {
            ConnectorReadAttemptAccessMode::Connector(sealer) => {
                sealer.seal_delete_condition(frozen).await
            }
            _ => Ok(ConnectorDeleteConditionOutcome::Refused {
                reason: "Connector read binding does not provide a delete predicate".into(),
            }),
        }
    }

    /// Seal the final, already-negotiated handle into a connector-owned
    /// per-attempt access source. Connectors without request-vended access use
    /// an exact static rebind to these same generation services.
    pub fn seal_attempt_access(
        &self,
        frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorReadAttemptAccessSource, ConnectorError> {
        if self.metadata.binding() != &self.binding
            || self.splits.binding() != &self.binding
            || frozen.binding() != &self.binding
        {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "Connector read attempt access received capabilities from different bindings",
            ));
        }
        match &self.attempt_access {
            ConnectorReadAttemptAccessMode::Connector(sealer) => {
                let seal = Arc::new(());
                let source = sealer.seal(
                    frozen,
                    ConnectorReadAttemptAccessMint {
                        frozen: frozen.clone(),
                        seal: Arc::clone(&seal),
                    },
                )?;
                if !Arc::ptr_eq(&seal, &source.seal) {
                    return Err(ConnectorError::new(
                        crate::connector::ConnectorErrorKind::InvalidRequest,
                        "Connector read attempt sealer returned a source from another seal",
                    ));
                }
                Ok(source)
            }
            ConnectorReadAttemptAccessMode::Static(binding) => {
                Ok(ConnectorReadAttemptAccessSource::new_private(
                    ConnectorReadAttemptAccessMint {
                        frozen: frozen.clone(),
                        seal: Arc::new(()),
                    },
                    Arc::new(StaticConnectorReadAttemptAccess {
                        splits: Arc::clone(&self.splits),
                        binding: binding.clone(),
                    }),
                ))
            }
            ConnectorReadAttemptAccessMode::Unsupported => Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "Connector read generation does not support per-attempt access reacquisition",
            )),
        }
    }
}

/// Connector-owned predicate evidence bound to an exact rewritten-target scan.
pub type ConnectorRewrittenTargetFact = crate::connector::ConnectorProcessLocalPayload;

/// Read-only facts from the exact admitted main DELETE observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorDeleteTargetFacts {
    pub snapshot_id: Option<i64>,
    pub row_delete_strategy: Option<crate::connector::ConnectorRowMutationStrategy>,
}

/// The connector's disposition after the fully offered predicate was negotiated.
#[derive(Clone, Debug)]
pub enum ConnectorDeleteConditionOutcome {
    Empty,
    Condition {
        payload: crate::connector::ConnectorProcessLocalPayload,
        digest: [u8; 32],
    },
    Refused {
        reason: Arc<str>,
    },
}

/// Connector-owned factory sealed against one exact, final read handle.
pub trait ConnectorReadAttemptAccessSealer: Send + Sync {
    fn seal(
        &self,
        frozen: &ConnectorReadTableHandle,
        mint: ConnectorReadAttemptAccessMint,
    ) -> Result<ConnectorReadAttemptAccessSource, ConnectorError>;

    fn observe_delete_target(
        &self,
        _original: &ConnectorReadOriginalTableObservation,
        _reference: Option<&str>,
    ) -> Result<Option<ConnectorDeleteTargetFacts>, ConnectorError> {
        Ok(None)
    }

    fn seal_delete_condition<'a>(
        &'a self,
        _frozen: &'a ConnectorReadTableHandle,
    ) -> futures::future::BoxFuture<'a, Result<ConnectorDeleteConditionOutcome, ConnectorError>>
    {
        Box::pin(async {
            Ok(ConnectorDeleteConditionOutcome::Refused {
                reason: "Connector read binding does not provide a delete predicate".into(),
            })
        })
    }

    /// Project the final predicate of an admitted row-mutation match scan.
    fn rewritten_target_fact(
        &self,
        _frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorRewrittenTargetFact, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "Connector does not supply rewritten-target predicate evidence",
        ))
    }
}

/// Authority issued only after a request control verifies one exact final
/// handle and installed generation. The connector may attach its private
/// reacquirer but cannot replace the frozen handle.
pub struct ConnectorReadAttemptAccessMint {
    frozen: ConnectorReadTableHandle,
    seal: Arc<()>,
}

impl ConnectorReadAttemptAccessMint {
    pub fn seal(
        self,
        reacquirer: Arc<dyn ConnectorReadAttemptAccessReacquirer>,
    ) -> ConnectorReadAttemptAccessSource {
        ConnectorReadAttemptAccessSource::new_private(self, reacquirer)
    }
}

/// Reacquires only request-scoped access for one immutable scan. It cannot
/// renegotiate projection, predicate, limit, snapshot, or relation identity.
pub trait ConnectorReadAttemptAccessReacquirer: Send + Sync {
    /// Fact sealed with this exact read, not inferred from its relation kind.
    /// Prepared-source reads need the original metadata CPU/scope packet;
    /// ordinary reads retain their existing execution preparation contract.
    fn requires_metadata_split_preparation(&self) -> bool {
        false
    }

    fn for_attempt<'a>(
        &'a self,
        request: &'a ConnectorAttemptContext,
    ) -> futures::future::BoxFuture<'a, Result<ConnectorReadAttemptRuntime, ConnectorError>>;
}

/// Attempt-local execution services for one already-negotiated scan.
///
/// Metadata is deliberately absent: reacquisition can refresh authorization
/// and build split sources for the frozen handle, but it cannot call planning
/// operations or return a replacement handle.
#[derive(Clone)]
pub struct ConnectorReadAttemptRuntime {
    splits: Arc<dyn ConnectorSplitManager>,
    binding: ConnectorReadBinding,
}

impl ConnectorReadAttemptRuntime {
    pub fn new(splits: Arc<dyn ConnectorSplitManager>) -> Self {
        let binding = splits.binding().clone();
        Self { splits, binding }
    }

    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    pub fn splits(&self) -> Arc<dyn ConnectorSplitManager> {
        Arc::clone(&self.splits)
    }
}

/// Opaque process-local access source paired with the exact final handle it
/// was sealed from. No credential or connector payload is exposed.
#[derive(Clone)]
pub struct ConnectorReadAttemptAccessSource {
    frozen: ConnectorReadTableHandle,
    seal: Arc<()>,
    reacquirer: Arc<dyn ConnectorReadAttemptAccessReacquirer>,
}

impl ConnectorReadAttemptAccessSource {
    fn new_private(
        mint: ConnectorReadAttemptAccessMint,
        reacquirer: Arc<dyn ConnectorReadAttemptAccessReacquirer>,
    ) -> Self {
        Self {
            frozen: mint.frozen,
            seal: mint.seal,
            reacquirer,
        }
    }

    pub const fn frozen(&self) -> &ConnectorReadTableHandle {
        &self.frozen
    }

    pub fn requires_metadata_split_preparation(&self) -> bool {
        self.reacquirer.requires_metadata_split_preparation()
    }

    pub(crate) async fn for_attempt(
        &self,
        request: &ConnectorAttemptContext,
    ) -> Result<ConnectorReadAttemptRuntime, ConnectorError> {
        check_attempt_request_active(request)?;
        let runtime = self.reacquirer.for_attempt(request).await?;
        if runtime.binding() != self.frozen.binding()
            || runtime.splits.binding() != self.frozen.binding()
        {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "Connector read attempt reacquirer returned another binding",
            ));
        }
        Ok(runtime)
    }
}

struct StaticConnectorReadAttemptAccess {
    splits: Arc<dyn ConnectorSplitManager>,
    binding: ConnectorReadBinding,
}

impl ConnectorReadAttemptAccessReacquirer for StaticConnectorReadAttemptAccess {
    fn for_attempt<'a>(
        &'a self,
        request: &'a ConnectorAttemptContext,
    ) -> futures::future::BoxFuture<'a, Result<ConnectorReadAttemptRuntime, ConnectorError>> {
        Box::pin(async move {
            check_attempt_request_active(request)?;
            if self.splits.binding() != &self.binding {
                return Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "Static Connector attempt access changed its installed binding",
                ));
            }
            Ok(ConnectorReadAttemptRuntime::new(Arc::clone(&self.splits)))
        })
    }
}

fn check_attempt_request_active(request: &ConnectorAttemptContext) -> Result<(), ConnectorError> {
    let request = request.request();
    if request.is_cancelled() {
        return Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Cancelled,
            "Connector read attempt access was cancelled",
        ));
    }
    if std::time::Instant::now() >= request.deadline() {
        return Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::DeadlineExceeded,
            "Connector read attempt access deadline elapsed",
        ));
    }
    Ok(())
}

/// Connector-owned factory for a request-bound coordinator read view. The
/// factory is retained by the exact installed control; a role can request a
/// view but cannot inspect or construct connector payloads.
pub trait ConnectorReadRequestControlFactory: Send + Sync {
    fn planning_io_geometry(
        &self,
    ) -> Result<crate::connector::ConnectorMetadataMaintenanceIoGeometry, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "read factory has no closed I/O geometry",
        ))
    }

    /// Pure selected-route facts from this exact installed read generation.
    /// Called after acquiring the original paid proposal position and before
    /// request-control construction or any physical preparation. A callback
    /// only appends facts to that same proposal; it grants no effect authority.
    fn visit_planning_dependencies(
        &self,
        _visit: &mut dyn FnMut(
            &novarocks_resource_api::SharedDependency,
        ) -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "read generation has no selected planning dependency author",
        ))
    }

    fn for_planning(
        &self,
        request: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, ConnectorError>;
}

pub trait ConnectorSplitSource: Send {
    fn profile_snapshot(&self) -> super::SplitSourceProfile {
        super::SplitSourceProfile::default()
    }

    /// Which of the requested columns this source can prune by, and how long
    /// its first batch may wait for them. The coordinator delivers no other
    /// column's filter, and answering must not read any data.
    fn dynamic_filter_targets(&self) -> super::DynamicFilterTargets<ConnectorReadColumnHandle> {
        super::DynamicFilterTargets::none()
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError>;

    /// Register for readiness when this source cannot return its next batch.
    /// The source owns any in-flight work across calls.
    fn poll_next_batch(
        &mut self,
        _context: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Poll<Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError>> {
        Poll::Ready(self.next_batch(max_size, dynamic_filter))
    }

    fn is_finished(&self) -> bool;

    fn close(&mut self) -> Result<(), ConnectorError>;

    /// Stop delivery, then drive any already-started work to actual exit.
    fn poll_close(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(self.close())
    }
}

/// Owned original open input. The stable initializer retains the returned F;
/// cancellation of a borrowing waiter does not discard its source construction.
pub struct ConnectorSplitOpenRequest {
    session: ConnectorSession,
    columns: Vec<ConnectorReadAssignment>,
    dynamic_filter_columns: BTreeSet<ConnectorReadColumnHandle>,
    constraint: ConnectorReadConstraint,
    table: ConnectorReadTableHandle,
    preparation: Option<ConnectorReadSplitPreparation>,
}
impl ConnectorSplitOpenRequest {
    pub const fn new(
        session: ConnectorSession,
        table: ConnectorReadTableHandle,
        columns: Vec<ConnectorReadAssignment>,
        dynamic_filter_columns: BTreeSet<ConnectorReadColumnHandle>,
        constraint: ConnectorReadConstraint,
    ) -> Self {
        Self {
            session,
            table,
            columns,
            dynamic_filter_columns,
            constraint,
            preparation: None,
        }
    }
    pub fn with_source_preparation(mut self, preparation: ConnectorReadSplitPreparation) -> Self {
        self.preparation = Some(preparation);
        self
    }
    pub(crate) fn into_parts(
        self,
    ) -> (
        ConnectorSession,
        ConnectorReadTableHandle,
        Vec<ConnectorReadAssignment>,
        BTreeSet<ConnectorReadColumnHandle>,
        ConnectorReadConstraint,
        Option<ConnectorReadSplitPreparation>,
    ) {
        (
            self.session,
            self.table,
            self.columns,
            self.dynamic_filter_columns,
            self.constraint,
            self.preparation,
        )
    }
}
pub type ConnectorSplitOpenFuture =
    futures::future::BoxFuture<'static, Result<Box<dyn ConnectorSplitSource>, ConnectorError>>;

pub trait ConnectorSplitManager: Send + Sync {
    fn binding(&self) -> &ConnectorReadBinding;
    /// Install any Connector opening source into the caller's stable slot
    /// before returning its borrowing Future. The caller retains that source
    /// through raw receipt, actual CPU/IO exit and foreign Future Drop.
    fn get_splits(
        &self,
        request: ConnectorSplitOpenRequest,
        original_owner: &mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> ConnectorSplitOpenFuture;
}

/// A role-local lease that keeps one exact read-control registration alive.
///
/// The connector that owns a control generation retains the strong lease with
/// its generation metadata.  Role registries retain only a weak reference, so
/// dropping the generation can remove exactly its local slot without turning
/// registry retirement into a Host or RPC operation.
///
/// This is deliberately a marker: it carries no connector payload, wire value,
/// or role authority.
pub trait ConnectorReadRegistrationPin: Send + Sync {}

pub trait ConnectorPageSourceProvider: Send + Sync {
    /// Opens one split as a page stream the host polls with `turn`.
    /// Opening must not wait for I/O: the
    /// stream opens its input when it is first polled.
    fn create_page_stream(
        &self,
        session: &ConnectorSession,
        relation: &ConnectorReadRelation,
        split: &ConnectorReadSplit,
        scheduled_split_sequence_id: u64,
        columns: &[ConnectorReadAssignment],
        dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError>;

    /// Optionally prepare an already scheduled future split without opening
    /// its page stream or advancing the scan's consumption position.
    fn prepare_page_source(
        &self,
        _session: &ConnectorSession,
        _relation: &ConnectorReadRelation,
        _split: &ConnectorReadSplit,
        _scheduled_split_sequence_id: u64,
        _columns: &[ConnectorReadAssignment],
        _dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
    ) -> Result<ConnectorPreparationStart, ConnectorError> {
        Ok(ConnectorPreparationStart::Unsupported)
    }
}

/// The backend factory contract after task admission. All reads
/// require the exact task's resource capability as an independent argument;
/// metadata callers cannot obtain one from a request context.
///
/// ```compile_fail
/// use crate::connector::read_stack::ConnectorPageSourceProviderFactory;
/// use crate::connector::ConnectorRequestContext;
/// let factory: &dyn ConnectorPageSourceProviderFactory = todo!();
/// let request: &ConnectorRequestContext = todo!();
/// let _ = factory.create_page_source_provider(request);
/// ```
///
/// ```compile_fail
/// use crate::connector::read_stack::ConnectorPageSourceProviderFactory;
/// use crate::connector::ConnectorRequestContext;
/// let factory: &dyn ConnectorPageSourceProviderFactory = todo!();
/// let request: &ConnectorRequestContext = todo!();
/// let _ = factory.create_page_source_provider(request, request.clone());
/// ```
pub trait ConnectorPageSourceProviderFactory: Send + Sync {
    /// Independent splits of one unordered table scan may share the provider.
    fn supports_parallel_table_scan(&self) -> bool {
        false
    }

    /// Exact catalog generation whose task-owned connector this factory opens.
    fn binding(&self) -> &ConnectorReadBinding;

    fn create_page_source_provider(
        &self,
        request: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn ConnectorPageSourceProvider>, ConnectorError>;
}

// These helpers are intentionally crate-private.  Concrete connectors use the
// generic adapter; no caller can obtain an `Any` payload or arbitrarily
// downcast an installed handle.
pub(crate) fn table_handle<T: Send + Sync + 'static>(
    binding: ConnectorReadBinding,
    value: T,
) -> ConnectorReadTableHandle {
    ConnectorReadTableHandle {
        binding,
        payload: OpaquePayload::new(value),
    }
}

pub(crate) fn transaction_handle<T: Send + Sync + 'static>(
    binding: ConnectorReadBinding,
    value: T,
) -> ConnectorReadTransactionHandle {
    ConnectorReadTransactionHandle {
        binding,
        payload: OpaquePayload::new(value),
    }
}

pub(crate) fn column_handle<T: ColumnHandle>(
    binding: ConnectorReadBinding,
    value: T,
) -> ConnectorReadColumnHandle {
    ConnectorReadColumnHandle {
        binding,
        payload: OpaquePayload::new(value),
        comparison: Arc::new(TypedColumnComparison::<T>(PhantomData)),
    }
}

pub(crate) fn split_handle<T: Send + Sync + 'static>(
    binding: ConnectorReadBinding,
    facts: ConnectorReadSplitFacts,
    value: T,
) -> ConnectorReadSplit {
    ConnectorReadSplit {
        binding,
        facts,
        payload: OpaquePayload::new(value),
    }
}

pub(crate) fn table_value<T: 'static>(handle: &ConnectorReadTableHandle) -> Option<&T> {
    handle.payload.downcast_ref()
}

pub(crate) fn shared_table_value<T: Send + Sync + 'static>(
    handle: &ConnectorReadTableHandle,
) -> Option<Arc<T>> {
    handle.payload.0.clone().downcast::<T>().ok()
}

pub(crate) fn transaction_value<T: 'static>(handle: &ConnectorReadTransactionHandle) -> Option<&T> {
    handle.payload.downcast_ref()
}

pub(crate) fn column_value<T: 'static>(handle: &ConnectorReadColumnHandle) -> Option<&T> {
    handle.payload.downcast_ref()
}

pub(crate) fn split_value<T: 'static>(handle: &ConnectorReadSplit) -> Option<&T> {
    handle.payload.downcast_ref()
}

pub(crate) fn binding_error() -> ConnectorError {
    ConnectorError::new(
        crate::connector::ConnectorErrorKind::InvalidRequest,
        "connector read handle belongs to another binding",
    )
}

pub(crate) fn type_error() -> ConnectorError {
    ConnectorError::new(
        crate::connector::ConnectorErrorKind::InvalidRequest,
        "connector read handle has an incompatible concrete type",
    )
}

pub(crate) fn map_constraint<C: Ord + Clone + Debug>(
    constraint: &ConnectorReadConstraint,
    mut map: impl FnMut(&ConnectorReadColumnHandle) -> Result<C, ConnectorError>,
) -> Result<Constraint<C>, ConnectorError> {
    let summary = map_tuple_domain(constraint.summary(), &mut map)?;
    let assignments = constraint
        .assignments()
        .iter()
        .map(|(name, column)| map(column).map(|column| (name.clone(), column)))
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    Constraint::try_new(summary, constraint.expression().clone(), assignments)
}

pub(crate) fn map_tuple_domain<C: Ord + Clone + Debug>(
    domain: &TupleDomain<ConnectorReadColumnHandle>,
    mut map: impl FnMut(&ConnectorReadColumnHandle) -> Result<C, ConnectorError>,
) -> Result<TupleDomain<C>, ConnectorError> {
    let Some(domains) = domain.domains() else {
        return Ok(TupleDomain::none());
    };
    let mapped = domains
        .iter()
        .map(|(column, domain)| map(column).map(|column| (column, domain.clone())))
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    TupleDomain::with_column_domains(mapped)
}
