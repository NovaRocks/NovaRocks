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

//! Generic, connector-side adapters for the transport-neutral read runtime.
//!
//! This is the sole SPI location that recovers a concrete value from an
//! opaque handle.  A connector implements the typed traits below; FE and BE
//! use only `ConnectorRead*` trait objects and therefore cannot downcast a
//! connector payload or acquire a typed accessor after installation.

use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::ConnectorReadRelationKind;
use novarocks_connector_types::ConnectorReadRelationVersion;
use novarocks_connector_types::{
    ConnectorExpression, ConnectorReadDistribution, ConnectorReadOrderingKey,
    ConnectorReadProperties, ConnectorReadStaticFacts, Constraint, TupleDomain,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::Stream;
use futures::future::BoxFuture;

use super::page_source::{
    ConnectorPreparationControl, ConnectorPreparationProgress, ConnectorPreparationStart,
    ConnectorPreparedPageSource,
};

use super::page_stream::{
    ConnectorPageStream, ConnectorTurn, FileReaderFirstBatch, OwnedConnectorPageStream,
};
use super::runtime::{
    ConnectorPageSourceProvider, ConnectorPageSourceProviderFactory, ConnectorReadColumnBinding,
    ConnectorReadColumnHandle, ConnectorReadConstraint, ConnectorReadDynamicFilter,
    ConnectorReadDynamicFilterSnapshot, ConnectorReadFilterApplication,
    ConnectorReadLimitApplication, ConnectorReadMetadata, ConnectorReadRelation,
    ConnectorReadSplit, ConnectorReadSplitFacts, ConnectorReadSystemTablePlan,
    ConnectorReadTableHandle, ConnectorReadTransactionHandle, ConnectorSplitManager,
    ConnectorSplitSource, binding_error, column_handle, column_value, execution_input,
    execution_value, map_constraint, map_tuple_domain, split_handle, split_value, table_handle,
    table_value, transaction_handle, transaction_value, type_error,
};
use super::{
    Assignment, BoundsMatch, ColumnHandle, ColumnValueBounds, ConnectorMvTargetPartitionSelection,
    ConnectorReadPublicSchema, ConnectorSession, ConnectorSplit, ConnectorSplitBatch,
    DynamicFilter, DynamicFilterSnapshot, DynamicFilterTargets, PageSourceMetrics, SchemaTableName,
    SourcePage, SystemTableUnitHint,
};
use crate::connector::{
    ConnectorError, ConnectorExecutionResources, ConnectorPinnedFileSet, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorReadChangeWindow;

/// One concrete connector type family.  The associated values never escape the
/// adapter: their only cross-role representation is an opaque SPI handle.
pub trait TypedConnectorReadRuntime: Send + Sync + 'static {
    type Table: Debug + Send + Sync + 'static;
    type Execution: Send + Sync + 'static;
    type Column: ColumnHandle;
    type Transaction: Clone + Debug + Send + Sync + 'static;
    type Split: ConnectorSplit;

    fn binding(&self) -> &ConnectorReadBinding;

    /// The transaction frozen with this exact connector binding.  It is copied
    /// only into an opaque relation at the connector-side creation boundary.
    fn transaction(&self) -> Self::Transaction;

    /// The storage grant belongs to this scan, including its delete files.
    fn credential_set_id(
        _input: &Self::Execution,
    ) -> Option<novarocks_connector_types::CredentialSetId> {
        None
    }

    fn freeze_read_execution(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
    ) -> Result<Option<Self::Execution>, ConnectorError> {
        Ok(None)
    }
}

#[derive(Clone, Debug)]
pub struct TypedConnectorReadColumnBinding<C> {
    name: Arc<str>,
    column: C,
    hidden: bool,
}

impl<C> TypedConnectorReadColumnBinding<C> {
    pub fn new(name: impl AsRef<str>, column: C, hidden: bool) -> Self {
        Self {
            name: Arc::from(name.as_ref()),
            column,
            hidden,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn column(&self) -> &C {
        &self.column
    }

    pub const fn hidden(&self) -> bool {
        self.hidden
    }
}

#[derive(Clone, Debug)]
pub struct TypedConnectorReadFilterApplication<T, C: Ord + Clone + Debug> {
    handle: T,
    remaining_constraint: Constraint<C>,
    remaining_expression: Option<ConnectorExpression>,
}

impl<T, C: Ord + Clone + Debug> TypedConnectorReadFilterApplication<T, C> {
    pub const fn new(
        handle: T,
        remaining_constraint: Constraint<C>,
        remaining_expression: Option<ConnectorExpression>,
    ) -> Self {
        Self {
            handle,
            remaining_constraint,
            remaining_expression,
        }
    }

    pub const fn handle(&self) -> &T {
        &self.handle
    }

    pub fn into_handle(self) -> T {
        self.handle
    }

    pub const fn remaining_constraint(&self) -> &Constraint<C> {
        &self.remaining_constraint
    }

    pub const fn remaining_expression(&self) -> Option<&ConnectorExpression> {
        self.remaining_expression.as_ref()
    }
}

pub type TypedConnectorReadFilterResult<T, C> =
    Result<Option<TypedConnectorReadFilterApplication<T, C>>, ConnectorError>;

#[derive(Clone, Debug)]
pub struct TypedConnectorReadLimitApplication<T> {
    handle: T,
    limit_guaranteed: bool,
}

impl<T> TypedConnectorReadLimitApplication<T> {
    pub const fn new(handle: T, limit_guaranteed: bool) -> Self {
        Self {
            handle,
            limit_guaranteed,
        }
    }

    pub const fn handle(&self) -> &T {
        &self.handle
    }

    pub fn into_handle(self) -> T {
        self.handle
    }

    pub const fn limit_guaranteed(&self) -> bool {
        self.limit_guaranteed
    }
}

#[derive(Clone, Debug)]
pub struct TypedConnectorReadSystemTablePlan<T> {
    handle: T,
    unit_hint: SystemTableUnitHint,
}

impl<T> TypedConnectorReadSystemTablePlan<T> {
    pub const fn new(handle: T, unit_hint: SystemTableUnitHint) -> Self {
        Self { handle, unit_hint }
    }

    pub const fn handle(&self) -> &T {
        &self.handle
    }

    pub fn into_handle(self) -> T {
        self.handle
    }

    pub const fn unit_hint(&self) -> SystemTableUnitHint {
        self.unit_hint
    }
}

/// No preparation value exists for a connector which does not implement the
/// frozen-source preparation contract.
pub enum UnsupportedPreparedSourceRead {}

pub struct TypedConnectorPreparedSourceRead<T> {
    source: T,
    append_only: bool,
    window_facts: Option<crate::connector::ConnectorChangeWindowFacts>,
    to_metadata: Arc<crate::connector::ConnectorTableMetadata>,
    exact_partition_slice: Option<novarocks_connector_types::ConnectorExactPartitionSliceOutcome>,
}

impl<T> TypedConnectorPreparedSourceRead<T> {
    pub const fn snapshot(
        source: T,
        to_metadata: Arc<crate::connector::ConnectorTableMetadata>,
    ) -> Self {
        Self {
            source,
            append_only: false,
            window_facts: None,
            to_metadata,
            exact_partition_slice: None,
        }
    }

    pub const fn exact_partition_slice(
        source: T,
        to_metadata: Arc<crate::connector::ConnectorTableMetadata>,
        outcome: novarocks_connector_types::ConnectorExactPartitionSliceOutcome,
    ) -> Self {
        Self {
            source,
            append_only: false,
            window_facts: None,
            to_metadata,
            exact_partition_slice: Some(outcome),
        }
    }

    /// An append scan supplies a positive Delta and the original To. It
    /// never opens From, which can have expired before preparation.
    pub const fn append_window(
        source: T,
        window_facts: crate::connector::ConnectorChangeWindowFacts,
        to_metadata: Arc<crate::connector::ConnectorTableMetadata>,
    ) -> Self {
        Self {
            source,
            append_only: true,
            window_facts: Some(window_facts),
            to_metadata,
            exact_partition_slice: None,
        }
    }

    pub const fn change_window(
        source: T,
        window_facts: crate::connector::ConnectorChangeWindowFacts,
        to_metadata: Arc<crate::connector::ConnectorTableMetadata>,
    ) -> Self {
        Self {
            source,
            append_only: false,
            window_facts: Some(window_facts),
            to_metadata,
            exact_partition_slice: None,
        }
    }
}

pub struct TypedConnectorReadOpenedRelation<T> {
    handle: T,
    unit_hint: Option<SystemTableUnitHint>,
}
impl<T> TypedConnectorReadOpenedRelation<T> {
    pub const fn new(handle: T, unit_hint: Option<SystemTableUnitHint>) -> Self {
        Self { handle, unit_hint }
    }
    pub fn into_parts(self) -> (T, Option<SystemTableUnitHint>) {
        (self.handle, self.unit_hint)
    }
}

pub type RelationApplication<T, C> =
    Result<Option<novarocks_connector_types::relation::AppliedRelation<T, C>>, ConnectorError>;

pub trait TypedConnectorReadMetadata: TypedConnectorReadRuntime {
    /// Pure planning on previously authorized inputs. A refusal leaves all
    /// local operators in place and creates no execution binding.
    fn apply_relation(
        &self,
        _session: &ConnectorSession,
        _inputs: &[novarocks_connector_types::relation::RelationInput<
            '_,
            Self::Table,
            Self::Column,
        >],
        _proposal: &novarocks_connector_types::relation::RelationProposal,
    ) -> RelationApplication<Self::Table, Self::Column> {
        Ok(None)
    }

    /// Completed resource-free facts own their retained data independently of
    /// the preparing request/connector. Projection borrows a current exact
    /// binding; a receipt does not keep the old request's live capabilities.
    type PreparedSourceRead: Send + Sync + 'static;

    fn prepare_source_read<'a>(
        &'a self,
        _session: &'a ConnectorSession,
        _request: &'a super::runtime::ConnectorReadSourcePreparationRequest,
        _cpu: &'a Arc<dyn crate::connector::ConnectorMetadataCpuPort>,
        _original: &'a crate::connector::ConnectorOriginalResultScope,
        _owner: &'a mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> BoxFuture<
        'a,
        Result<TypedConnectorPreparedSourceRead<Self::PreparedSourceRead>, ConnectorError>,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Unsupported,
                "connector does not prepare frozen source reads",
            ))
        })
    }

    fn project_prepared_source_read(
        &self,
        _session: &ConnectorSession,
        _request: &super::runtime::ConnectorReadSourcePreparationRequest,
        _source: &Self::PreparedSourceRead,
        _projection: novarocks_connector_types::ConnectorReadSourceProjection,
    ) -> Result<Self::Table, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector does not project frozen source reads",
        ))
    }

    type PreparedRelation: Send + Sync + 'static;
    fn prepare_relation<'a>(
        &'a self,
        session: &'a ConnectorSession,
        request: &'a super::runtime::ConnectorReadRelationPreparationRequest,
    ) -> BoxFuture<'a, Result<Option<Self::PreparedRelation>, ConnectorError>>;
    fn create_prepared_relation(
        &self,
        prepared: Self::PreparedRelation,
    ) -> Result<Option<TypedConnectorReadOpenedRelation<Self::Table>>, ConnectorError>;

    fn get_table_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        version: ConnectorReadRelationVersion,
        reference: Option<&str>,
    ) -> Result<Option<Self::Table>, ConnectorError>;

    fn get_mv_target_handle(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _object_id: &crate::connector::ConnectorTableObjectId,
        _snapshot_id: Option<i64>,
    ) -> Result<Option<Self::Table>, ConnectorError> {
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
    ) -> Result<Option<Self::Table>, ConnectorError>;

    fn get_mv_target_partition_handle(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _selection: &ConnectorMvTargetPartitionSelection,
    ) -> Result<Option<Self::Table>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not support MV target partition selection",
        ))
    }

    fn validate_partition_filter(
        &self,
        _table: &Self::Table,
        _columns: &[&Self::Column],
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
        _table: &'a Self::Table,
        _columns: &'a [&'a Self::Column],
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
        _table: &Self::Table,
        _columns: &[&Self::Column],
        _request: &ConnectorRequestContext,
    ) -> Result<Option<novarocks_connector_types::relation::DiscretePredicates>, ConnectorError>
    {
        Ok(None)
    }

    fn get_column_bindings(
        &self,
        session: &ConnectorSession,
        table: &Self::Table,
    ) -> Result<Vec<TypedConnectorReadColumnBinding<Self::Column>>, ConnectorError>;

    fn final_static_facts(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
    ) -> Result<ConnectorReadStaticFacts<Self::Column>, ConnectorError> {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not publish final static facts",
        ))
    }

    /// One public field per column, in the given order, authored by the same
    /// field derivation this connector's pure read compiler checks a frozen
    /// public schema against. A connector has exactly one such author; it never
    /// takes a field name from a SQL alias or a type from an engine type.
    fn read_public_schema(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
        _columns: &[&Self::Column],
        _creation: &mut super::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorReadPublicSchema,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(ConnectorError::new(
            crate::connector::ConnectorErrorKind::Unsupported,
            "connector read generation does not publish a public read schema",
        )
        .into())
    }

    fn apply_filter(
        &self,
        session: &ConnectorSession,
        table: &Self::Table,
        constraint: &Constraint<Self::Column>,
    ) -> TypedConnectorReadFilterResult<Self::Table, Self::Column>;

    fn apply_projection(
        &self,
        session: &ConnectorSession,
        table: &Self::Table,
        assignments: &[Assignment<Self::Column>],
    ) -> Result<Option<Self::Table>, ConnectorError>;

    fn apply_limit(
        &self,
        session: &ConnectorSession,
        table: &Self::Table,
        limit: u64,
    ) -> Result<Option<TypedConnectorReadLimitApplication<Self::Table>>, ConnectorError>;

    fn get_system_table_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
    ) -> Result<Option<TypedConnectorReadSystemTablePlan<Self::Table>>, ConnectorError>;

    fn get_system_table_plan_for_request(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _request: &novarocks_connector_types::ConnectorReadMetadataRequest,
    ) -> Result<Option<TypedConnectorReadSystemTablePlan<Self::Table>>, ConnectorError> {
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
    ) -> Result<Option<Self::Table>, ConnectorError>;
}

pub trait TypedConnectorSplitSource<P: TypedConnectorReadRuntime>: Send {
    fn profile_snapshot(&self) -> super::SplitSourceProfile {
        super::SplitSourceProfile::default()
    }

    /// See [`super::runtime::ConnectorSplitSource::dynamic_filter_targets`].
    fn dynamic_filter_targets(&self) -> DynamicFilterTargets<P::Column> {
        DynamicFilterTargets::none()
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<P::Column>,
    ) -> Result<ConnectorSplitBatch<P::Split>, ConnectorError>;

    fn poll_next_batch(
        &mut self,
        _context: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &DynamicFilterSnapshot<P::Column>,
    ) -> Poll<Result<ConnectorSplitBatch<P::Split>, ConnectorError>> {
        Poll::Ready(self.next_batch(max_size, dynamic_filter))
    }

    fn is_finished(&self) -> bool;
    fn close(&mut self) -> Result<(), ConnectorError>;

    fn poll_close(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(self.close())
    }
}

/// Original owned split inputs. Sharing an opaque table keeps its actual
/// concrete value without imposing Clone or re-creating Connector facts.
pub struct TypedConnectorSplitOpenRequest<P: TypedConnectorReadRuntime> {
    pub session: ConnectorSession,
    pub table: Arc<P::Table>,
    pub columns: Vec<Assignment<P::Column>>,
    pub dynamic_filter_columns: BTreeSet<P::Column>,
    pub constraint: Constraint<P::Column>,
    pub preparation: Option<super::runtime::ConnectorReadSplitPreparation>,
}

/// Driver returned after the original split-open source has been installed.
pub type TypedConnectorSplitOpenFuture<P> =
    BoxFuture<'static, Result<Box<dyn TypedConnectorSplitSource<P>>, ConnectorError>>;

pub trait TypedConnectorSplitManager: TypedConnectorReadRuntime {
    /// Prepared-source connectors install their closed original Source here,
    /// synchronously into the caller-owned slot before returning its driver.
    /// Ordinary reads retain their existing borrowed planning implementation.
    fn begin_get_splits(
        self: Arc<Self>,
        request: TypedConnectorSplitOpenRequest<Self>,
        original_owner: &mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> Result<TypedConnectorSplitOpenFuture<Self>, ConnectorError>
    where
        Self: Sized,
    {
        if original_owner.is_some() {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "split opening owner is occupied",
            ));
        }
        Ok(Box::pin(async move {
            self.get_splits(
                &request.session,
                &request.table,
                &request.columns,
                &request.dynamic_filter_columns,
                &request.constraint,
            )
            .await
        }))
    }

    fn get_splits<'a>(
        &'a self,
        session: &'a ConnectorSession,
        table: &'a Self::Table,
        columns: &'a [Assignment<Self::Column>],
        dynamic_filter_columns: &'a BTreeSet<Self::Column>,
        constraint: &'a Constraint<Self::Column>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, ConnectorError>>
    where
        Self: Sized;
}

pub trait TypedConnectorPageSourceProvider<P: TypedConnectorReadRuntime>: Send + Sync {
    /// Opens one split as a page stream the host polls with `turn`, the
    /// CPU turn it refills every turn; nested streams share it. Opening
    /// must not wait for I/O: the stream opens its input when first polled.
    fn create_page_stream(
        &self,
        session: &ConnectorSession,
        table: &P::Table,
        execution: Option<&P::Execution>,
        split: &P::Split,
        scheduled_split_sequence_id: u64,
        columns: &[Assignment<P::Column>],
        dynamic_filter: &Arc<dyn DynamicFilter<P::Column>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError>;

    /// Return `Unsupported` when this connector has no future-split preparation
    /// path. This must not open a page stream or construct a decoder.
    fn prepare_page_source(
        &self,
        _session: &ConnectorSession,
        _table: &P::Table,
        _execution: Option<&P::Execution>,
        _split: &P::Split,
        _scheduled_split_sequence_id: u64,
        _columns: &[Assignment<P::Column>],
        _dynamic_filter: &Arc<dyn DynamicFilter<P::Column>>,
    ) -> Result<TypedConnectorPreparationStart<P>, ConnectorError> {
        Ok(TypedConnectorPreparationStart::Unsupported)
    }
}

pub enum TypedConnectorPreparationStart<P: TypedConnectorReadRuntime> {
    Unsupported,
    Prepared(Box<dyn TypedConnectorPreparedPageSource<P>>),
}

/// Concrete connector input remains hidden behind the generic adapter.
pub trait TypedConnectorPreparedPageSource<P: TypedConnectorReadRuntime>: Send {
    fn advance(
        &mut self,
        remaining_input_bytes: u64,
    ) -> Result<ConnectorPreparationProgress, ConnectorError>;

    fn retained_input_bytes(&self) -> u64;

    fn control(&self) -> Arc<dyn ConnectorPreparationControl>;

    /// Transfers prepared input to a page stream polled with `turn`; see
    /// [`ConnectorPreparedPageSource::promote`].
    fn promote(
        self: Box<Self>,
        dynamic_filter: &Arc<dyn DynamicFilter<P::Column>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError>;
}

/// Concrete backend factory contract. The connector receives an admitted
/// resource capability separately from operation control and authorized I/O.
pub trait TypedConnectorPageSourceProviderFactory<P: TypedConnectorReadRuntime>:
    Send + Sync
{
    /// Whether independent table splits can be read concurrently on one provider.
    fn supports_parallel_table_scan(&self) -> bool {
        false
    }

    fn create_page_source_provider(
        &self,
        request: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<P>>, ConnectorError>;
}

/// The single generic bridge from connector-owned types to role-visible SPI.
pub struct ReadRuntimeAdapter<P> {
    connector: Arc<P>,
    binding: ConnectorReadBinding,
}

impl<P> Clone for ReadRuntimeAdapter<P> {
    fn clone(&self) -> Self {
        Self {
            connector: self.connector.clone(),
            binding: self.binding.clone(),
        }
    }
}

impl<P: TypedConnectorReadRuntime> ReadRuntimeAdapter<P> {
    pub fn new(connector: Arc<P>) -> Self {
        let binding = connector.binding().clone();
        Self { connector, binding }
    }

    pub const fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    /// Wrap a connector transaction at a connector-owned codec or service
    /// boundary. Roles receive only the opaque result.
    pub fn wrap_transaction(&self, transaction: P::Transaction) -> ConnectorReadTransactionHandle {
        transaction_handle(self.binding.clone(), transaction)
    }

    /// Pair a connector-bound table with this adapter's frozen transaction.
    ///
    /// Coordinator code uses the returned neutral relation through planning and
    /// lets the exact installed codec serialize it at fragment egress.  It
    /// cannot observe or construct a transaction payload itself.
    pub fn relation(
        &self,
        session: &ConnectorSession,
        kind: ConnectorReadRelationKind,
        table: ConnectorReadTableHandle,
    ) -> Result<ConnectorReadRelation, ConnectorError> {
        let execution = self
            .connector
            .freeze_read_execution(session, self.table(&table)?)?;
        let relation = ConnectorReadRelation::new(
            kind,
            table,
            self.wrap_transaction(self.connector.transaction()),
        );
        match execution {
            Some(execution) => self.bind_read_execution(relation, execution),
            None => Ok(relation),
        }
    }

    pub fn bind_read_execution(
        &self,
        relation: ConnectorReadRelation,
        input: P::Execution,
    ) -> Result<ConnectorReadRelation, ConnectorError> {
        if relation.execution().is_some() {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "connector read execution is already frozen",
            ));
        }
        self.table(relation.table())?;
        self.transaction(relation.transaction())?;
        let set_id = P::credential_set_id(&input);
        Ok(relation.with_execution(execution_input(self.binding.clone(), input), set_id))
    }

    pub fn read_execution<'a>(
        &self,
        relation: &'a ConnectorReadRelation,
    ) -> Result<Option<&'a P::Execution>, ConnectorError> {
        relation
            .execution()
            .map(|input| {
                if input.binding() != &self.binding {
                    return Err(binding_error());
                }
                execution_value(input).ok_or_else(type_error)
            })
            .transpose()
    }

    /// Wrap a connector table at a connector-owned codec or service boundary.
    pub fn wrap_table(&self, table: P::Table) -> ConnectorReadTableHandle {
        table_handle(self.binding.clone(), table)
    }

    /// Wrap a connector column at a connector-owned codec or service boundary.
    pub fn wrap_column(&self, column: P::Column) -> ConnectorReadColumnHandle {
        column_handle(self.binding.clone(), column)
    }

    /// Wrap a connector split at a connector-owned codec or service boundary.
    pub fn wrap_split(&self, split: P::Split) -> ConnectorReadSplit {
        let facts = ConnectorReadSplitFacts::new(
            split.is_remotely_accessible(),
            split.addresses().to_vec(),
            split.affinity_key(),
            split.split_weight(),
            split.retained_size_in_bytes(),
        );
        split_handle(self.binding.clone(), facts, split)
    }

    /// Recover a connector table only through this adapter's exact binding.
    ///
    /// A codec keeps the adapter privately.  No installed role service exposes
    /// an adapter, an erased payload, or a generic downcast operation.
    pub fn table<'a>(
        &self,
        handle: &'a ConnectorReadTableHandle,
    ) -> Result<&'a P::Table, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        table_value(handle).ok_or_else(type_error)
    }

    /// Recover a connector column only through this adapter's exact binding.
    pub fn column<'a>(
        &self,
        handle: &'a ConnectorReadColumnHandle,
    ) -> Result<&'a P::Column, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        column_value(handle).ok_or_else(type_error)
    }

    /// Recover a connector split only through this adapter's exact binding.
    pub fn split<'a>(
        &self,
        handle: &'a ConnectorReadSplit,
    ) -> Result<&'a P::Split, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        split_value(handle).ok_or_else(type_error)
    }

    /// Recover a connector transaction only through this adapter's exact binding.
    pub fn transaction<'a>(
        &self,
        handle: &'a ConnectorReadTransactionHandle,
    ) -> Result<&'a P::Transaction, ConnectorError> {
        if handle.binding() != &self.binding {
            return Err(binding_error());
        }
        transaction_value(handle).ok_or_else(type_error)
    }

    fn typed_constraint(
        &self,
        constraint: &ConnectorReadConstraint,
    ) -> Result<Constraint<P::Column>, ConnectorError> {
        map_constraint(constraint, |column| self.column(column).cloned())
    }

    fn typed_assignments(
        &self,
        assignments: &[Assignment<ConnectorReadColumnHandle>],
    ) -> Result<Vec<Assignment<P::Column>>, ConnectorError> {
        assignments
            .iter()
            .map(|assignment| {
                Assignment::try_new(
                    assignment.variable(),
                    self.column(assignment.column())?.clone(),
                    assignment.value_type(),
                )
                .map(|a| a.with_row_paths(assignment.row_paths()))
            })
            .collect()
    }

    fn role_constraint(&self, constraint: &Constraint<P::Column>) -> ConnectorReadConstraint {
        let summary = constraint
            .summary()
            .transform_keys(|column| Some(self.wrap_column(column.clone())));
        let assignments = constraint
            .assignments()
            .iter()
            .map(|(name, column)| (name.clone(), self.wrap_column(column.clone())))
            .collect();
        Constraint::try_new(summary, constraint.expression().clone(), assignments)
            .expect("connector returned a valid constraint")
    }
}

impl<P: TypedConnectorReadMetadata> ReadRuntimeAdapter<P> {
    fn bridge_filter(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
        constraint: &ConnectorReadConstraint,
    ) -> Result<Option<ConnectorReadFilterApplication>, ConnectorError> {
        let table = self.table(table)?;
        let constraint = self.typed_constraint(constraint)?;
        self.connector
            .apply_filter(session, table, &constraint)
            .map(|result| {
                result.map(|result| {
                    let remaining_constraint = self.role_constraint(result.remaining_constraint());
                    let remaining_expression = result.remaining_expression().cloned();
                    let handle = result.into_handle();
                    ConnectorReadFilterApplication::new(
                        self.wrap_table(handle),
                        remaining_constraint,
                        remaining_expression,
                    )
                })
            })
    }

    fn bridge_projection(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
        assignments: &[Assignment<ConnectorReadColumnHandle>],
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        let table = self.table(table)?;
        let assignments = self.typed_assignments(assignments)?;
        self.connector
            .apply_projection(session, table, &assignments)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }

    fn bridge_limit(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
        limit: u64,
    ) -> Result<Option<ConnectorReadLimitApplication>, ConnectorError> {
        let table = self.table(table)?;
        self.connector
            .apply_limit(session, table, limit)
            .map(|result| {
                result.map(|result| {
                    let limit_guaranteed = result.limit_guaranteed();
                    let handle = result.into_handle();
                    ConnectorReadLimitApplication::new(self.wrap_table(handle), limit_guaranteed)
                })
            })
    }
}

struct BoundRelationPreparation<P: TypedConnectorReadMetadata> {
    facts: P::PreparedRelation,
    connector: Arc<P>,
}

struct BoundSourcePreparation<P: TypedConnectorReadMetadata> {
    facts: P::PreparedSourceRead,
}

impl<P: TypedConnectorReadMetadata> ConnectorReadMetadata for ReadRuntimeAdapter<P> {
    fn apply_relation(
        &self,
        session: &ConnectorSession,
        inputs: &[novarocks_connector_types::relation::RelationInput<
            '_,
            ConnectorReadTableHandle,
            ConnectorReadColumnHandle,
        >],
        proposal: &novarocks_connector_types::relation::RelationProposal,
    ) -> Result<
        Option<
            novarocks_connector_types::relation::AppliedRelation<
                ConnectorReadTableHandle,
                ConnectorReadColumnHandle,
            >,
        >,
        ConnectorError,
    > {
        use novarocks_connector_types::relation::{AppliedRelation, RelationInput};
        let inputs = inputs
            .iter()
            .map(|input| {
                Ok(RelationInput {
                    table: self.table(input.table)?,
                    columns: input
                        .columns
                        .iter()
                        .map(|c| self.column(c))
                        .collect::<Result<Vec<_>, _>>()?,
                    types: input.types,
                    estimate: input.estimate,
                })
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?;
        Ok(self
            .connector
            .apply_relation(session, &inputs, proposal)?
            .map(|r| AppliedRelation {
                table: self.wrap_table(r.table),
                columns: r.columns.into_iter().map(|c| self.wrap_column(c)).collect(),
                types: r.types,
                guarantee: r.guarantee,
                estimate: r.estimate,
            }))
    }

    fn prepare_source_read<'a>(
        &'a self,
        session: &'a ConnectorSession,
        request: &'a super::runtime::ConnectorReadSourcePreparationRequest,
        cpu: &'a Arc<dyn crate::connector::ConnectorMetadataCpuPort>,
        original: &'a crate::connector::ConnectorOriginalResultScope,
        owner: &'a mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> super::runtime::ConnectorPreparedSourceReadFuture<'a> {
        Box::pin(async move {
            if request.observed_table().owner() != self.binding.catalog_handle().catalog_name() {
                return Err(binding_error());
            }
            let prepared = self
                .connector
                .prepare_source_read(session, request, cpu, original, owner)
                .await?;
            let is_window = matches!(
                request.selection(),
                novarocks_connector_types::ConnectorReadSourceSelection::ChangeWindow(_)
            );
            if is_window != prepared.window_facts.is_some() {
                return Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "connector source preparation window facts differ from its selection",
                ));
            }
            if request.exact_partition_slice().is_some() != prepared.exact_partition_slice.is_some()
            {
                return Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "connector source preparation did not prove its exact partition slice",
                ));
            }
            Ok(super::runtime::ConnectorPreparedSourceRead::new(
                self.binding.clone(),
                request.clone(),
                prepared.window_facts,
                prepared.to_metadata,
                prepared.exact_partition_slice,
                prepared.append_only,
                BoundSourcePreparation::<P> {
                    facts: prepared.source,
                },
            ))
        })
    }

    fn project_prepared_source_read(
        &self,
        session: &ConnectorSession,
        source: &super::runtime::ConnectorPreparedSourceRead,
        projection: novarocks_connector_types::ConnectorReadSourceProjection,
    ) -> Result<ConnectorReadTableHandle, ConnectorError> {
        if source.binding() != &self.binding {
            return Err(binding_error());
        }
        if !source.permits(projection) {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "prepared source does not permit the requested read projection",
            ));
        }
        let prepared = source
            .facts::<BoundSourcePreparation<P>>()
            .ok_or_else(type_error)?;
        self.connector
            .project_prepared_source_read(session, source.request(), &prepared.facts, projection)
            .map(|table| self.wrap_table(table))
    }

    fn prepare_relation<'a>(
        &'a self,
        session: &'a ConnectorSession,
        request: &'a super::runtime::ConnectorReadRelationPreparationRequest,
    ) -> super::runtime::ConnectorReadRelationPreparationFuture<'a> {
        Box::pin(async move {
            self.connector
                .prepare_relation(session, request)
                .await
                .map(|facts| {
                    facts.map(|facts| {
                        super::runtime::ConnectorReadRelationPreparation::new(
                            self.binding.clone(),
                            BoundRelationPreparation::<P> {
                                facts,
                                connector: Arc::clone(&self.connector),
                            },
                        )
                    })
                })
        })
    }
    fn create_prepared_relation(
        &self,
        prepared: super::runtime::ConnectorReadRelationPreparation,
    ) -> Result<Option<super::runtime::ConnectorReadOpenedRelation>, ConnectorError> {
        let original = prepared.into_facts::<BoundRelationPreparation<P>>(&self.binding)?;
        if !Arc::ptr_eq(&original.connector, &self.connector) {
            return Err(binding_error());
        }
        self.connector
            .create_prepared_relation(original.facts)
            .map(|relation| {
                relation.map(|relation| {
                    let (handle, hint) = relation.into_parts();
                    super::runtime::ConnectorReadOpenedRelation::new(self.wrap_table(handle), hint)
                })
            })
    }

    fn negotiate(
        &self,
        session: &ConnectorSession,
        negotiation: &crate::connector::read_stack::negotiation::ReadNegotiation,
    ) -> Result<crate::connector::read_stack::negotiation::ReadNegotiated, ConnectorError> {
        use crate::connector::read_stack::negotiation::{
            ReadNegotiated, ReadPushdownDisposition, ReadPushdownOp, ReadPushdownOutcome,
        };

        // Operations apply in the order they were offered, each against the
        // handle the previous one produced. A declined operation leaves the
        // handle where it was, so the rest of the list still means what the
        // caller intended.
        let mut handle = negotiation.handle.clone();
        let mut outcomes = Vec::with_capacity(negotiation.ops.len());
        let mut changed = false;
        for op in &negotiation.ops {
            let outcome = match op {
                ReadPushdownOp::Projection { assignments } => {
                    match self.bridge_projection(session, &handle, assignments)? {
                        Some(narrowed) => {
                            handle = narrowed;
                            changed = true;
                            ReadPushdownOutcome::exact()
                        }
                        None => ReadPushdownOutcome::declined(),
                    }
                }
                ReadPushdownOp::Filter { constraint } => {
                    match self.bridge_filter(session, &handle, constraint)? {
                        Some(application) => {
                            let remaining = application.remaining_constraint().clone();
                            // A connector that hands back nothing to evaluate has
                            // guaranteed the predicate; anything left over is a
                            // pruning answer with the residual named.
                            let exact = remaining.summary().is_all()
                                && remaining.expression().is_constant_true();
                            handle = application.into_handle();
                            changed = true;
                            ReadPushdownOutcome {
                                disposition: if exact {
                                    ReadPushdownDisposition::Exact
                                } else {
                                    ReadPushdownDisposition::PruningOnly
                                },
                                residual: Some(remaining),
                            }
                        }
                        None => ReadPushdownOutcome::declined(),
                    }
                }
                ReadPushdownOp::Limit { rows } => {
                    match self.bridge_limit(session, &handle, *rows)? {
                        Some(application) => {
                            let guaranteed = application.limit_guaranteed();
                            handle = application.into_handle();
                            changed = true;
                            ReadPushdownOutcome {
                                disposition: if guaranteed {
                                    ReadPushdownDisposition::Exact
                                } else {
                                    ReadPushdownDisposition::PruningOnly
                                },
                                residual: None,
                            }
                        }
                        None => ReadPushdownOutcome::declined(),
                    }
                }
            };
            outcomes.push(outcome);
        }
        Ok(ReadNegotiated {
            handle,
            outcomes,
            changed,
        })
    }

    fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    fn relation(
        &self,
        session: &ConnectorSession,
        kind: ConnectorReadRelationKind,
        table: ConnectorReadTableHandle,
    ) -> Result<super::runtime::ConnectorReadRelation, ConnectorError> {
        ReadRuntimeAdapter::relation(self, session, kind, table)
    }

    fn get_table_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        version: ConnectorReadRelationVersion,
        reference: Option<&str>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.connector
            .get_table_handle(session, name, version, reference)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }

    fn get_mv_target_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        object_id: &crate::connector::ConnectorTableObjectId,
        snapshot_id: Option<i64>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.connector
            .get_mv_target_handle(session, name, object_id, snapshot_id)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }

    fn get_pinned_file_set_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        pinned: &ConnectorPinnedFileSet,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.connector
            .get_pinned_file_set_handle(session, name, pinned)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }

    fn get_mv_target_partition_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        selection: &ConnectorMvTargetPartitionSelection,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.connector
            .get_mv_target_partition_handle(session, name, selection)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }

    fn validate_partition_filter(
        &self,
        table: &ConnectorReadTableHandle,
        columns: &[&ConnectorReadColumnHandle],
    ) -> Result<(), ConnectorError> {
        let columns = columns
            .iter()
            .map(|c| self.column(c))
            .collect::<Result<Vec<_>, _>>()?;
        self.connector
            .validate_partition_filter(self.table(table)?, &columns)
    }

    fn selection_statistics<'a>(
        &'a self,
        session: &'a ConnectorSession,
        table: &'a ConnectorReadTableHandle,
        columns: &'a [&'a ConnectorReadColumnHandle],
        request: &'a ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        'a,
        Result<novarocks_connector_types::SelectionStatistics, ConnectorError>,
    > {
        Box::pin(async move {
            let columns = columns
                .iter()
                .map(|c| self.column(c))
                .collect::<Result<Vec<_>, _>>()?;
            self.connector
                .selection_statistics(session, self.table(table)?, &columns, request)
                .await
        })
    }

    fn discrete_predicates(
        &self,
        table: &ConnectorReadTableHandle,
        columns: &[&ConnectorReadColumnHandle],
        request: &ConnectorRequestContext,
    ) -> Result<Option<novarocks_connector_types::relation::DiscretePredicates>, ConnectorError>
    {
        let columns = columns
            .iter()
            .map(|c| self.column(c))
            .collect::<Result<Vec<_>, _>>()?;
        self.connector
            .discrete_predicates(self.table(table)?, &columns, request)
    }

    fn get_column_bindings(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
    ) -> Result<Vec<ConnectorReadColumnBinding>, ConnectorError> {
        let table = self.table(table)?;
        self.connector
            .get_column_bindings(session, table)
            .map(|columns| {
                columns
                    .into_iter()
                    .map(|column| {
                        let TypedConnectorReadColumnBinding {
                            name,
                            column,
                            hidden,
                        } = column;
                        ConnectorReadColumnBinding::new(name, self.wrap_column(column), hidden)
                    })
                    .collect()
            })
    }

    fn freeze(
        &self,
        session: &ConnectorSession,
        request: &crate::connector::read_stack::negotiation::ReadFreezeRequest,
    ) -> Result<
        crate::connector::read_stack::negotiation::ConnectorReadFrozen<ConnectorReadColumnHandle>,
        ConnectorError,
    > {
        let table = self.table(&request.handle)?;
        let facts = self.connector.final_static_facts(session, table)?;
        let distribution = match facts.properties().distribution() {
            ConnectorReadDistribution::Unconstrained => ConnectorReadDistribution::Unconstrained,
            ConnectorReadDistribution::Singleton => ConnectorReadDistribution::Singleton,
            ConnectorReadDistribution::RoundRobin => ConnectorReadDistribution::RoundRobin,
            ConnectorReadDistribution::Hash {
                keys,
                partition_space,
                admissible,
                algorithm,
            } => ConnectorReadDistribution::Hash {
                keys: keys
                    .iter()
                    .cloned()
                    .map(|column| self.wrap_column(column))
                    .collect::<Vec<_>>()
                    .into(),
                partition_space: *partition_space,
                admissible: *admissible,
                algorithm: *algorithm,
            },
            ConnectorReadDistribution::BucketShuffle {
                keys,
                partition_space,
                bucket_count,
                hash,
                layout,
                ordinal_domain_evidence,
            } => ConnectorReadDistribution::BucketShuffle {
                keys: keys
                    .iter()
                    .cloned()
                    .map(|column| self.wrap_column(column))
                    .collect::<Vec<_>>()
                    .into(),
                partition_space: *partition_space,
                bucket_count: *bucket_count,
                hash: *hash,
                layout: *layout,
                ordinal_domain_evidence: *ordinal_domain_evidence,
            },
        };
        let ordering = facts
            .properties()
            .ordering()
            .iter()
            .map(|key| {
                ConnectorReadOrderingKey::new(
                    self.wrap_column(key.column().clone()),
                    key.direction(),
                    key.null_ordering(),
                )
            })
            .collect::<Vec<_>>();
        let properties = ConnectorReadProperties::try_new(distribution, ordering)?;
        let facts = ConnectorReadStaticFacts::try_new(
            facts.input_version().clone(),
            facts.selection_digest(),
            properties,
            facts.artifact_coverage().clone(),
            Arc::<[u8]>::from(facts.coverage_evidence()),
        )?;
        // Carry back what was frozen, so the caller can establish it is the
        // read it asked to commit before it can reach the facts at all.
        Ok(
            crate::connector::read_stack::negotiation::ConnectorReadFrozen::new(
                facts,
                request.relation_kind,
                request.handle.binding().clone(),
            ),
        )
    }

    fn read_public_schema(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
        columns: &[ConnectorReadColumnHandle],
        creation: &mut super::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorReadPublicSchema,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        creation.work(1)?;
        let table = self.table(table)?;
        let layout = std::alloc::Layout::array::<&P::Column>(columns.len()).map_err(|_| {
            ConnectorError::new(
                crate::connector::ConnectorErrorKind::ResourceExhausted,
                "public schema source reference extent exceeds address space",
            )
        })?;
        if layout.size() != 0 {
            creation.request(layout)?;
        }
        let mut borrowed = Vec::new();
        borrowed.try_reserve_exact(columns.len()).map_err(|_| {
            ConnectorError::new(
                crate::connector::ConnectorErrorKind::ResourceExhausted,
                "public schema source reference allocation was refused",
            )
        })?;
        for column in columns {
            creation.work(1)?;
            borrowed.push(self.column(column)?);
        }
        let schema = self
            .connector
            .read_public_schema(session, table, &borrowed, creation)?;
        // The fields are positional facts of the columns asked about. An answer
        // of any other arity cannot be paired back with them, so it is refused
        // here rather than left for a later ordinal check to misattribute.
        if schema.schema().fields().len() != columns.len() {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                format!(
                    "connector published {} public read fields for {} columns",
                    schema.schema().fields().len(),
                    columns.len()
                ),
            )
            .into());
        }
        creation.work(1)?;
        if schema.execution_schema().is_none() || schema.source_schema_facts().is_none() {
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::InvalidRequest,
                "connector public schema lacks complete execution/source declarations",
            )
            .into());
        }
        Ok(schema)
    }

    fn get_system_table_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError> {
        self.connector
            .get_system_table_plan(session, name)
            .map(|result| {
                result.map(|result| {
                    let unit_hint = result.unit_hint();
                    let handle = result.into_handle();
                    ConnectorReadSystemTablePlan::new(self.wrap_table(handle), unit_hint)
                })
            })
    }

    fn get_system_table_plan_for_request(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        request: &novarocks_connector_types::ConnectorReadMetadataRequest,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError> {
        self.connector
            .get_system_table_plan_for_request(session, name, request)
            .map(|result| {
                result.map(|result| {
                    let unit_hint = result.unit_hint();
                    let handle = result.into_handle();
                    ConnectorReadSystemTablePlan::new(self.wrap_table(handle), unit_hint)
                })
            })
    }

    fn get_change_window_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        window: ConnectorReadChangeWindow,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.connector
            .get_change_window_plan(session, name, window)
            .map(|value| value.map(|table| self.wrap_table(table)))
    }
}

impl<P: TypedConnectorSplitManager> ConnectorSplitManager for ReadRuntimeAdapter<P> {
    fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }

    fn get_splits(
        &self,
        request: super::runtime::ConnectorSplitOpenRequest,
        original_owner: &mut Option<crate::connector::ConnectorProcessLocalPayload>,
    ) -> super::runtime::ConnectorSplitOpenFuture {
        let adapter = self.clone();
        // Typed input and the Connector Source are received before an async
        // borrower can poll or unwind. A pending driver never owns this slot.
        let opening = (|| {
            if original_owner.is_some() {
                return Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "split opening owner is occupied",
                ));
            }
            let (session, table, columns, dynamic_filter_columns, constraint, preparation) =
                request.into_parts();
            adapter.table(&table)?;
            let table =
                super::runtime::shared_table_value::<P::Table>(&table).ok_or_else(type_error)?;
            let typed_filter_columns = dynamic_filter_columns
                .into_iter()
                .map(|column| Ok((adapter.column(&column)?.clone(), column)))
                .collect::<Result<Vec<_>, ConnectorError>>()?;
            let request = TypedConnectorSplitOpenRequest::<P> {
                session,
                table,
                columns: adapter.typed_assignments(&columns)?,
                dynamic_filter_columns: typed_filter_columns
                    .iter()
                    .map(|(typed, _)| typed.clone())
                    .collect(),
                constraint: adapter.typed_constraint(&constraint)?,
                preparation,
            };
            let source =
                Arc::clone(&adapter.connector).begin_get_splits(request, original_owner)?;
            Ok((source, typed_filter_columns))
        })();
        Box::pin(async move {
            let (source, dynamic_filter_columns) = opening?;
            Ok(Box::new(AdapterSplitSource {
                source: source.await?,
                dynamic_filter_columns,
                adapter,
            }) as Box<dyn ConnectorSplitSource>)
        })
    }
}

struct AdapterSplitSource<P: TypedConnectorReadRuntime> {
    source: Box<dyn TypedConnectorSplitSource<P>>,
    /// The columns this source was opened with, next to their handles.
    dynamic_filter_columns: Vec<(P::Column, ConnectorReadColumnHandle)>,
    adapter: ReadRuntimeAdapter<P>,
}

impl<P: TypedConnectorReadRuntime> AdapterSplitSource<P> {
    fn connector_filter(
        &self,
        filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<DynamicFilterSnapshot<P::Column>, ConnectorError> {
        if filter.is_empty_content_demand() {
            return Ok(DynamicFilterSnapshot::empty_content_demand());
        }
        let domain = map_tuple_domain(filter.current_predicate(), |column| {
            self.adapter.column(column).cloned()
        })?;
        Ok(DynamicFilterSnapshot::new(domain, filter.is_complete()))
    }
}

impl<P: TypedConnectorReadRuntime> ConnectorSplitSource for AdapterSplitSource<P> {
    fn profile_snapshot(&self) -> super::SplitSourceProfile {
        self.source.profile_snapshot()
    }

    fn dynamic_filter_targets(&self) -> DynamicFilterTargets<ConnectorReadColumnHandle> {
        let DynamicFilterTargets { columns, wait } = self.source.dynamic_filter_targets();
        DynamicFilterTargets {
            columns: self
                .dynamic_filter_columns
                .iter()
                .filter(|(typed, _)| columns.contains(typed))
                .map(|(_, column)| column.clone())
                .collect(),
            wait,
        }
    }

    fn next_batch(
        &mut self,
        max_size: usize,
        dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        let dynamic_filter = self.connector_filter(dynamic_filter)?;
        self.source
            .next_batch(max_size, &dynamic_filter)
            .map(|batch| batch.map_splits(|split| self.adapter.wrap_split(split)))
    }

    fn poll_next_batch(
        &mut self,
        context: &mut Context<'_>,
        max_size: usize,
        dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Poll<Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError>> {
        let dynamic_filter = self.connector_filter(dynamic_filter)?;
        self.source
            .poll_next_batch(context, max_size, &dynamic_filter)
            .map_ok(|batch| batch.map_splits(|split| self.adapter.wrap_split(split)))
    }

    fn is_finished(&self) -> bool {
        self.source.is_finished()
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.source.close()
    }

    fn poll_close(&mut self, context: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.source.poll_close(context)
    }
}

/// A live filter mapping.  Any mapping violation is latched and converted to a
/// connector error at the next Result-returning source boundary.
pub struct TypedConnectorDynamicFilter<P: TypedConnectorReadRuntime> {
    inner: Arc<ConnectorReadDynamicFilter>,
    covered: BTreeSet<P::Column>,
    reverse: BTreeMap<P::Column, ConnectorReadColumnHandle>,
    adapter: ReadRuntimeAdapter<P>,
    error: Mutex<Option<ConnectorError>>,
}

impl<P: TypedConnectorReadRuntime> TypedConnectorDynamicFilter<P> {
    fn new(
        adapter: ReadRuntimeAdapter<P>,
        inner: Arc<ConnectorReadDynamicFilter>,
    ) -> Result<Self, ConnectorError> {
        let mut covered = BTreeSet::new();
        let mut reverse = BTreeMap::new();
        for column in inner.columns_covered() {
            let mapped = adapter.column(column)?.clone();
            if reverse.insert(mapped.clone(), column.clone()).is_some() {
                return Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "connector dynamic filter maps multiple columns to one connector column",
                ));
            }
            covered.insert(mapped);
        }
        Ok(Self {
            inner,
            covered,
            reverse,
            adapter,
            error: Mutex::new(None),
        })
    }

    fn latch(&self, error: ConnectorError) {
        let mut guard = self
            .error
            .lock()
            .expect("dynamic filter error latch is not poisoned");
        if guard.is_none() {
            *guard = Some(error);
        }
    }

    fn check(&self) -> Result<(), ConnectorError> {
        self.error
            .lock()
            .expect("dynamic filter error latch is not poisoned")
            .clone()
            .map_or(Ok(()), Err)
    }
}

impl<P: TypedConnectorReadRuntime> DynamicFilter<P::Column> for TypedConnectorDynamicFilter<P> {
    fn columns_covered(&self) -> &BTreeSet<P::Column> {
        &self.covered
    }

    fn current_predicate(&self) -> TupleDomain<P::Column> {
        self.snapshot().into_current_predicate()
    }

    fn snapshot(&self) -> DynamicFilterSnapshot<P::Column> {
        // Do not pair a predicate from one poll with completion from a later one.
        let observed = self.inner.snapshot();
        if observed.is_empty_content_demand() {
            return DynamicFilterSnapshot::empty_content_demand();
        }
        match map_tuple_domain(observed.current_predicate(), |column| {
            self.adapter.column(column).cloned()
        }) {
            Ok(domain) => DynamicFilterSnapshot::new(domain, observed.is_complete()),
            Err(error) => {
                self.latch(error);
                DynamicFilterSnapshot::all_complete()
            }
        }
    }

    fn is_complete(&self) -> bool {
        self.inner.is_complete()
    }

    fn is_awaitable(&self) -> bool {
        self.inner.is_awaitable()
    }

    fn is_blocked(&self) -> bool {
        self.inner.is_blocked()
    }

    fn bounds_may_match(&self, column: &P::Column, bounds: &ColumnValueBounds) -> BoundsMatch {
        match self.reverse.get(column) {
            Some(column) => self.inner.bounds_may_match(column, bounds),
            None => {
                self.latch(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::InvalidRequest,
                    "connector dynamic filter queried a column outside its covered set",
                ));
                BoundsMatch::Unknown
            }
        }
    }
}

/// A connector page stream behind the adapter's dynamic-filter binding checks,
/// made before and after every connector callback. A failed check ends the
/// stream with its error; the host then closes it.
struct CheckedPageStream<P: TypedConnectorReadRuntime> {
    stream: OwnedConnectorPageStream,
    dynamic_filter: Arc<TypedConnectorDynamicFilter<P>>,
}

impl<P: TypedConnectorReadRuntime> Stream for CheckedPageStream<P> {
    type Item = Result<SourcePage, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Err(error) = this.dynamic_filter.check() {
            return Poll::Ready(Some(Err(error)));
        }
        match this.stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(page))) => {
                Poll::Ready(Some(this.dynamic_filter.check().map(|()| page)))
            }
            other => other,
        }
    }
}

impl<P: TypedConnectorReadRuntime> ConnectorPageStream for CheckedPageStream<P> {
    fn metrics(&self) -> PageSourceMetrics {
        self.stream.metrics()
    }

    fn first_file_batch(&self) -> Option<FileReaderFirstBatch> {
        self.stream.first_file_batch()
    }

    fn memory_usage_bytes(&self) -> u64 {
        self.stream.memory_usage_bytes()
    }

    fn advance_successor_preparation(
        self: Pin<&mut Self>,
        remaining_input_bytes: u64,
        remaining_candidates: usize,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        let this = self.get_mut();
        let stop_successors = |stream: &OwnedConnectorPageStream| {
            if let Some(control) = stream.successor_preparation_control() {
                control.request_stop();
            }
        };
        if let Err(error) = this.dynamic_filter.check() {
            stop_successors(&this.stream);
            return Err(error);
        }
        let retained_before = this.stream.successor_preparation_input_bytes();
        let candidates_before = this.stream.successor_preparation_candidate_count();
        let progress = match this
            .stream
            .as_mut()
            .advance_successor_preparation(remaining_input_bytes, remaining_candidates)
        {
            Ok(progress) => progress,
            Err(error) => {
                stop_successors(&this.stream);
                return Err(error);
            }
        };
        if this
            .stream
            .successor_preparation_input_bytes()
            .saturating_sub(retained_before)
            > remaining_input_bytes
            || this
                .stream
                .successor_preparation_candidate_count()
                .saturating_sub(candidates_before)
                > remaining_candidates
        {
            stop_successors(&this.stream);
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Internal,
                "connector successor preparation exceeded its supplied capacity",
            ));
        }
        if let Err(error) = this.dynamic_filter.check() {
            stop_successors(&this.stream);
            return Err(error);
        }
        Ok(progress)
    }

    fn successor_preparation_input_bytes(&self) -> u64 {
        self.stream.successor_preparation_input_bytes()
    }

    fn successor_preparation_candidate_count(&self) -> usize {
        self.stream.successor_preparation_candidate_count()
    }

    fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
        self.stream.successor_preparation_control()
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        let this = *Pin::into_inner(self);
        this.stream.close()
    }
}

struct AdapterPageSourceProvider<P: TypedConnectorReadRuntime> {
    provider: Arc<dyn TypedConnectorPageSourceProvider<P>>,
    adapter: ReadRuntimeAdapter<P>,
}

struct AdapterPreparedPageSource<P: TypedConnectorReadRuntime> {
    prepared: Box<dyn TypedConnectorPreparedPageSource<P>>,
    adapter: ReadRuntimeAdapter<P>,
    binding: ConnectorReadBinding,
    preparation_filter: Arc<TypedConnectorDynamicFilter<P>>,
}

impl<P: TypedConnectorReadRuntime> ConnectorPreparedPageSource for AdapterPreparedPageSource<P> {
    fn advance(
        &mut self,
        remaining_input_bytes: u64,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        if self.adapter.binding() != &self.binding {
            self.prepared.control().request_stop();
            return Err(binding_error());
        }
        if let Err(error) = self.preparation_filter.check() {
            self.prepared.control().request_stop();
            return Err(error);
        }
        let retained_before = self.prepared.retained_input_bytes();
        let progress = match self.prepared.advance(remaining_input_bytes) {
            Ok(progress) => progress,
            Err(error) => {
                self.prepared.control().request_stop();
                return Err(error);
            }
        };
        if self
            .prepared
            .retained_input_bytes()
            .saturating_sub(retained_before)
            > remaining_input_bytes
        {
            self.prepared.control().request_stop();
            return Err(ConnectorError::new(
                crate::connector::ConnectorErrorKind::Internal,
                "connector preparation exceeded the supplied input capacity",
            ));
        }
        if let Err(error) = self.preparation_filter.check() {
            self.prepared.control().request_stop();
            return Err(error);
        }
        Ok(progress)
    }

    fn retained_input_bytes(&self) -> u64 {
        self.prepared.retained_input_bytes()
    }

    fn control(&self) -> Arc<dyn ConnectorPreparationControl> {
        self.prepared.control()
    }

    fn promote(
        self: Box<Self>,
        dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError> {
        if self.adapter.binding() != &self.binding {
            self.prepared.control().request_stop();
            return Err(binding_error());
        }
        if let Err(error) = self.preparation_filter.check() {
            self.prepared.control().request_stop();
            return Err(error);
        }
        let live_filter =
            match TypedConnectorDynamicFilter::new(self.adapter.clone(), dynamic_filter.clone()) {
                Ok(filter) => Arc::new(filter),
                Err(error) => {
                    self.prepared.control().request_stop();
                    return Err(error);
                }
            };
        if let Err(error) = live_filter.check() {
            self.prepared.control().request_stop();
            return Err(error);
        }
        let typed_filter: Arc<dyn DynamicFilter<P::Column>> = live_filter.clone();
        let control = self.prepared.control();
        let stream = match self.prepared.promote(&typed_filter, turn) {
            Ok(stream) => stream,
            Err(error) => {
                control.request_stop();
                return Err(error);
            }
        };
        if let Err(error) = live_filter.check() {
            // Closing seals the stream's operations; the task source observes
            // their exit.
            drop(stream.close());
            return Err(error);
        }
        Ok(Box::pin(CheckedPageStream {
            stream,
            dynamic_filter: live_filter,
        }))
    }
}

impl<P: TypedConnectorReadRuntime> ConnectorPageSourceProvider for AdapterPageSourceProvider<P> {
    fn create_page_stream(
        &self,
        session: &ConnectorSession,
        relation: &ConnectorReadRelation,
        split: &ConnectorReadSplit,
        scheduled_split_sequence_id: u64,
        columns: &[Assignment<ConnectorReadColumnHandle>],
        dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError> {
        let table = self.adapter.table(relation.table())?;
        let execution = self.adapter.read_execution(relation)?;
        let split = self.adapter.split(split)?;
        let columns = self.adapter.typed_assignments(columns)?;
        let dynamic_filter = Arc::new(TypedConnectorDynamicFilter::new(
            self.adapter.clone(),
            dynamic_filter.clone(),
        )?);
        dynamic_filter.check()?;
        let typed_filter: Arc<dyn DynamicFilter<P::Column>> = dynamic_filter.clone();
        let stream = self.provider.create_page_stream(
            session,
            table,
            execution,
            split,
            scheduled_split_sequence_id,
            &columns,
            &typed_filter,
            turn,
        )?;
        if let Err(error) = dynamic_filter.check() {
            // Closing seals the stream's operations; the task source observes
            // their exit.
            drop(stream.close());
            return Err(error);
        }
        Ok(Box::pin(CheckedPageStream {
            stream,
            dynamic_filter,
        }))
    }

    fn prepare_page_source(
        &self,
        session: &ConnectorSession,
        relation: &ConnectorReadRelation,
        split: &ConnectorReadSplit,
        scheduled_split_sequence_id: u64,
        columns: &[Assignment<ConnectorReadColumnHandle>],
        dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
    ) -> Result<ConnectorPreparationStart, ConnectorError> {
        let table = self.adapter.table(relation.table())?;
        let execution = self.adapter.read_execution(relation)?;
        let split = self.adapter.split(split)?;
        let columns = self.adapter.typed_assignments(columns)?;
        let preparation_filter = Arc::new(TypedConnectorDynamicFilter::new(
            self.adapter.clone(),
            dynamic_filter.clone(),
        )?);
        preparation_filter.check()?;
        let typed_filter: Arc<dyn DynamicFilter<P::Column>> = preparation_filter.clone();
        match self.provider.prepare_page_source(
            session,
            table,
            execution,
            split,
            scheduled_split_sequence_id,
            &columns,
            &typed_filter,
        )? {
            TypedConnectorPreparationStart::Unsupported => {
                preparation_filter.check()?;
                Ok(ConnectorPreparationStart::Unsupported)
            }
            TypedConnectorPreparationStart::Prepared(prepared) => {
                if let Err(error) = preparation_filter.check() {
                    prepared.control().request_stop();
                    return Err(error);
                }
                Ok(ConnectorPreparationStart::Prepared(Box::new(
                    AdapterPreparedPageSource {
                        prepared,
                        adapter: self.adapter.clone(),
                        binding: self.adapter.binding().clone(),
                        preparation_filter,
                    },
                )))
            }
        }
    }
}

/// Combines a connector-owned execution factory with the separately-owned
/// metadata type adapter. It is constructed by the concrete connector's
/// exact-key bundle factory and never exposed as a typed accessor to a role.
pub struct PageSourceProviderFactoryAdapter<
    P: TypedConnectorReadRuntime,
    F: TypedConnectorPageSourceProviderFactory<P>,
> {
    factory: Arc<F>,
    adapter: ReadRuntimeAdapter<P>,
}

impl<P: TypedConnectorReadRuntime, F: TypedConnectorPageSourceProviderFactory<P>>
    PageSourceProviderFactoryAdapter<P, F>
{
    pub fn new(adapter: ReadRuntimeAdapter<P>, factory: Arc<F>) -> Self {
        Self { factory, adapter }
    }
}

impl<P, F> ConnectorPageSourceProviderFactory for PageSourceProviderFactoryAdapter<P, F>
where
    P: TypedConnectorReadRuntime,
    F: TypedConnectorPageSourceProviderFactory<P>,
{
    fn supports_parallel_table_scan(&self) -> bool {
        self.factory.supports_parallel_table_scan()
    }

    fn binding(&self) -> &ConnectorReadBinding {
        self.adapter.binding()
    }

    fn create_page_source_provider(
        &self,
        request: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn ConnectorPageSourceProvider>, ConnectorError> {
        Ok(Arc::new(AdapterPageSourceProvider {
            provider: TypedConnectorPageSourceProviderFactory::create_page_source_provider(
                self.factory.as_ref(),
                request,
                resources,
            )?,
            adapter: ReadRuntimeAdapter::clone(&self.adapter),
        }))
    }
}

#[cfg(test)]
mod tests {
    use novarocks_connector_types::CatalogHandle;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::SystemTime;

    use super::*;
    use crate::connector::read_stack::{
        ConnectorReadAttemptAccessMint, ConnectorReadAttemptAccessReacquirer,
        ConnectorReadAttemptAccessSealer, ConnectorReadAttemptAccessSource,
        ConnectorReadAttemptRuntime, ConnectorReadRequestControl, PageSourceMetrics, SourcePage,
    };
    use crate::connector::{CatalogName, ConnectorErrorKind, ConnectorName};

    #[derive(Clone, Debug)]
    struct Table;
    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct Column(u8);
    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct WrongColumn;
    #[derive(Debug)]
    struct Split;

    impl ColumnHandle for Column {}
    impl ColumnHandle for WrongColumn {}
    impl ConnectorSplit for Split {
        fn retained_size_in_bytes(&self) -> u64 {
            0
        }
    }

    const PUBLIC_SCHEMA_EXTRA_FIELD: u8 = 99;

    struct SourceDropWitness(Arc<AtomicU64>);
    impl Drop for SourceDropWitness {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct ProbeSourceFacts {
        ordinal: usize,
        _retention: Option<SourceDropWitness>,
    }

    struct Probe {
        // Representative connector-private request inventory. It must not be
        // retained merely because a completed fact receipt has aliases.
        _source_request_inventory: Option<SourceDropWitness>,
        binding: ConnectorReadBinding,
        public_schema_calls: AtomicU64,
        preparation_gate: std::sync::Mutex<Option<futures::channel::oneshot::Receiver<()>>>,
        prepared_calls: AtomicU64,
        created_calls: AtomicU64,
        split_gate: std::sync::Mutex<Option<futures::channel::oneshot::Receiver<()>>>,
        split_calls: AtomicU64,
    }

    impl Probe {
        fn new() -> Self {
            Self {
                _source_request_inventory: None,
                binding: ConnectorReadBinding::new(
                    CatalogHandle::new(
                        CatalogName::parse("catalog").expect("catalog name"),
                        crate::connector::CatalogVersion::from_bytes([3; 32]),
                    ),
                    ConnectorName::parse("probe").expect("connector name"),
                ),
                public_schema_calls: AtomicU64::new(0),
                preparation_gate: std::sync::Mutex::new(None),
                prepared_calls: AtomicU64::new(0),
                created_calls: AtomicU64::new(0),
                split_gate: std::sync::Mutex::new(None),
                split_calls: AtomicU64::new(0),
            }
        }
    }

    impl TypedConnectorReadRuntime for Probe {
        type Table = Table;
        type Execution = ();
        type Column = Column;
        type Transaction = ();
        type Split = Split;

        fn binding(&self) -> &ConnectorReadBinding {
            &self.binding
        }

        fn transaction(&self) -> Self::Transaction {}
    }

    impl TypedConnectorReadMetadata for Probe {
        type PreparedSourceRead = ProbeSourceFacts;

        fn project_prepared_source_read(
            &self,
            _session: &ConnectorSession,
            _request: &super::super::ConnectorReadSourcePreparationRequest,
            source: &Self::PreparedSourceRead,
            _projection: novarocks_connector_types::ConnectorReadSourceProjection,
        ) -> Result<Self::Table, ConnectorError> {
            assert_eq!(source.ordinal, 41);
            self.created_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Table)
        }

        type PreparedRelation = (
            Self::Table,
            Option<crate::connector::read_stack::SystemTableUnitHint>,
        );
        fn prepare_relation<'a>(
            &'a self,
            session: &'a crate::connector::read_stack::ConnectorSession,
            request: &'a crate::connector::read_stack::ConnectorReadRelationPreparationRequest,
        ) -> futures::future::BoxFuture<
            'a,
            Result<Option<Self::PreparedRelation>, crate::connector::ConnectorError>,
        > {
            Box::pin(async move {
                self.prepared_calls.fetch_add(1, Ordering::SeqCst);
                let gate = self.preparation_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.await.expect("preparation gate");
                }
                use crate::connector::read_stack::ConnectorReadRelationPreparationKind as K;
                let name = request.name();
                match request.kind() {
                    K::Table { version, reference } => self
                        .get_table_handle(session, name, *version, reference.as_deref())
                        .map(|v| v.map(|v| (v, None))),
                    K::Metadata { request } => match request {
                        Some(request) => {
                            self.get_system_table_plan_for_request(session, name, request)
                        }
                        None => self.get_system_table_plan(session, name),
                    }
                    .map(|v| {
                        v.map(|v| {
                            let hint = v.unit_hint();
                            (v.into_handle(), Some(hint))
                        })
                    }),
                    K::Delta { window } => self
                        .get_change_window_plan(session, name, *window)
                        .map(|v| v.map(|v| (v, None))),
                    K::TableFunction | K::TableChanges { .. } => {
                        Err(crate::connector::ConnectorError::new(
                            crate::connector::ConnectorErrorKind::Unsupported,
                            "fixture has no file event relation",
                        ))
                    }
                    K::RowMutationCurrent(_)
                    | K::RowMutationMatch { .. }
                    | K::FrozenMvTarget { .. }
                    | K::FrozenMvContentTarget { .. } => {
                        Err(crate::connector::ConnectorError::new(
                            crate::connector::ConnectorErrorKind::Unsupported,
                            "fixture has no original write-target observation",
                        ))
                    }
                    K::MvTarget {
                        object_id,
                        snapshot_id,
                    } => self
                        .get_mv_target_handle(session, name, object_id, *snapshot_id)
                        .map(|v| v.map(|v| (v, None))),
                    K::MvTargetPartition { selection } => self
                        .get_mv_target_partition_handle(session, name, selection)
                        .map(|v| v.map(|v| (v, None))),
                    K::PinnedFileSet { pinned } => self
                        .get_pinned_file_set_handle(session, name, pinned)
                        .map(|v| v.map(|v| (v, None))),
                }
            })
        }
        fn create_prepared_relation(
            &self,
            prepared: Self::PreparedRelation,
        ) -> Result<
            Option<
                crate::connector::read_stack::adapter::TypedConnectorReadOpenedRelation<
                    Self::Table,
                >,
            >,
            crate::connector::ConnectorError,
        > {
            self.created_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(
                crate::connector::read_stack::adapter::TypedConnectorReadOpenedRelation::new(
                    prepared.0, prepared.1,
                ),
            ))
        }

        fn get_table_handle(
            &self,
            _session: &ConnectorSession,
            _name: &SchemaTableName,
            _version: ConnectorReadRelationVersion,
            _reference: Option<&str>,
        ) -> Result<Option<Self::Table>, ConnectorError> {
            Ok(Some(Table))
        }

        fn get_pinned_file_set_handle(
            &self,
            _session: &ConnectorSession,
            _name: &SchemaTableName,
            _pinned: &ConnectorPinnedFileSet,
        ) -> Result<Option<Self::Table>, ConnectorError> {
            Ok(Some(Table))
        }

        fn get_column_bindings(
            &self,
            _session: &ConnectorSession,
            _table: &Self::Table,
        ) -> Result<Vec<TypedConnectorReadColumnBinding<Self::Column>>, ConnectorError> {
            Ok(Vec::new())
        }

        /// One field per column named after it; the column numbered
        /// `PUBLIC_SCHEMA_EXTRA_FIELD` answers with a field too many.
        fn read_public_schema(
            &self,
            _session: &ConnectorSession,
            _table: &Self::Table,
            columns: &[&Self::Column],
            creation: &mut super::super::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorReadPublicSchema,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            self.public_schema_calls.fetch_add(1, Ordering::SeqCst);
            let mut fields = columns
                .iter()
                .map(|column| {
                    arrow_schema::Field::new(
                        format!("c{}", column.0),
                        arrow_schema::DataType::Int64,
                        true,
                    )
                })
                .collect::<Vec<_>>();
            if columns
                .iter()
                .any(|column| column.0 == PUBLIC_SCHEMA_EXTRA_FIELD)
            {
                fields.push(arrow_schema::Field::new(
                    "extra",
                    arrow_schema::DataType::Int64,
                    true,
                ));
            }
            let schema = Arc::new(arrow_schema::Schema::new(fields));
            let storage = creation.storage();
            let bindings = schema
                .fields()
                .iter()
                .map(|_| {
                    // Explicit fixture declaration; source annotations do not
                    // author even this test connector's value identity.
                    let semantic = novarocks_scalar_types::ValueTypeRef::try_new(
                        novarocks_scalar_types::ValueKind::Scalar(arrow_schema::DataType::Int64),
                        true,
                        storage.clone(),
                    )
                    .unwrap();
                    let layout = novarocks_scalar_types::ValueLayout::try_from_normalized_arrow(
                        arrow_schema::DataType::Int64,
                        storage.clone(),
                    )
                    .unwrap();
                    novarocks_scalar_types::FunctionValueType::try_from_value(semantic, layout)
                        .unwrap()
                })
                .collect::<Box<[_]>>();
            let execution = novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
                schema.clone(),
                bindings,
                storage.clone(),
            )?;
            let shape = novarocks_connector_types::ConnectorSourceSchemaShape::try_new(
                schema,
                storage.clone(),
            )?;
            let source = novarocks_connector_types::ConnectorSourceSchemaFacts::try_new(
                shape,
                std::collections::HashMap::new(),
                Box::new([]),
                storage.clone(),
            )?;
            let (request, work) = creation.observers();
            ConnectorReadPublicSchema::try_new_typed_observed(
                &execution,
                &source,
                storage,
                |layout| {
                    request(layout)
                        .map_err(novarocks_connector_types::PureConnectorCompileError::Control)
                },
                |units| {
                    work(units)
                        .map_err(novarocks_connector_types::PureConnectorCompileError::Control)
                },
            )
        }

        fn apply_filter(
            &self,
            _session: &ConnectorSession,
            _table: &Self::Table,
            _constraint: &Constraint<Self::Column>,
        ) -> TypedConnectorReadFilterResult<Self::Table, Self::Column> {
            Ok(None)
        }

        fn apply_projection(
            &self,
            _session: &ConnectorSession,
            _table: &Self::Table,
            _assignments: &[Assignment<Self::Column>],
        ) -> Result<Option<Self::Table>, ConnectorError> {
            Ok(None)
        }

        fn apply_limit(
            &self,
            _session: &ConnectorSession,
            _table: &Self::Table,
            _limit: u64,
        ) -> Result<Option<TypedConnectorReadLimitApplication<Self::Table>>, ConnectorError>
        {
            Ok(None)
        }

        fn get_system_table_plan(
            &self,
            _session: &ConnectorSession,
            _name: &SchemaTableName,
        ) -> Result<Option<TypedConnectorReadSystemTablePlan<Self::Table>>, ConnectorError>
        {
            Ok(None)
        }

        fn get_change_window_plan(
            &self,
            _session: &ConnectorSession,
            _name: &SchemaTableName,
            _window: ConnectorReadChangeWindow,
        ) -> Result<Option<Self::Table>, ConnectorError> {
            Ok(None)
        }
    }

    impl TypedConnectorSplitManager for Probe {
        fn get_splits<'a>(
            &'a self,
            _session: &'a ConnectorSession,
            _table: &'a Self::Table,
            _columns: &'a [Assignment<Self::Column>],
            _dynamic_filter_columns: &'a BTreeSet<Self::Column>,
            _constraint: &'a Constraint<Self::Column>,
        ) -> futures::future::BoxFuture<
            'a,
            Result<Box<dyn TypedConnectorSplitSource<Self>>, ConnectorError>,
        > {
            Box::pin(async move {
                self.split_calls.fetch_add(1, Ordering::SeqCst);
                let gate = self.split_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.await.expect("split open gate");
                }
                Err(ConnectorError::new(
                    crate::connector::ConnectorErrorKind::Unsupported,
                    "attempt-access test connector does not enumerate splits",
                ))
            })
        }
    }

    struct BadFilter {
        covered: BTreeSet<ConnectorReadColumnHandle>,
        bad: ConnectorReadColumnHandle,
    }

    impl DynamicFilter<ConnectorReadColumnHandle> for BadFilter {
        fn columns_covered(&self) -> &BTreeSet<ConnectorReadColumnHandle> {
            &self.covered
        }

        fn current_predicate(&self) -> TupleDomain<ConnectorReadColumnHandle> {
            TupleDomain::with_column_domains(BTreeMap::from([(
                self.bad.clone(),
                novarocks_connector_types::Domain::single_value(
                    novarocks_connector_types::ConnectorValue::BigInt(9),
                )
                .expect("valid test domain"),
            )]))
            .expect("bounded test predicate")
        }

        fn is_complete(&self) -> bool {
            false
        }

        fn is_awaitable(&self) -> bool {
            true
        }
    }

    struct TestPageStream {
        dynamic_filter: Option<Arc<dyn DynamicFilter<Column>>>,
        close_called: Arc<AtomicBool>,
    }

    impl Stream for TestPageStream {
        type Item = Result<SourcePage, ConnectorError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(dynamic_filter) = &self.dynamic_filter {
                let _ = dynamic_filter.current_predicate();
            }
            Poll::Ready(Some(Ok(SourcePage::zero_channel(1))))
        }
    }

    impl ConnectorPageStream for TestPageStream {
        fn metrics(&self) -> PageSourceMetrics {
            PageSourceMetrics::default()
        }

        fn memory_usage_bytes(&self) -> u64 {
            0
        }

        fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
            self.close_called.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    struct TestProvider {
        trigger_during_create: bool,
        close_called: Arc<AtomicBool>,
    }

    impl TypedConnectorPageSourceProvider<Probe> for TestProvider {
        fn create_page_stream(
            &self,
            _session: &ConnectorSession,
            _table: &Table,
            _execution: Option<&()>,
            _split: &Split,
            _scheduled_split_sequence_id: u64,
            _columns: &[Assignment<Column>],
            dynamic_filter: &Arc<dyn DynamicFilter<Column>>,
            _budget: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            if self.trigger_during_create {
                let _ = dynamic_filter.current_predicate();
            }
            Ok(Box::pin(TestPageStream {
                dynamic_filter: (!self.trigger_during_create).then(|| dynamic_filter.clone()),
                close_called: self.close_called.clone(),
            }))
        }
    }

    fn session() -> ConnectorSession {
        ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH)
            .expect("session")
    }

    fn prepared_source_metadata(
        adapter: &ReadRuntimeAdapter<Probe>,
    ) -> Arc<crate::connector::ConnectorTableMetadata> {
        use crate::connector::{
            ConnectorTableDefinitionFacts, ConnectorTableIdentity, ConnectorTableMetadata,
            ConnectorTableMetadataHeader, ConnectorTablePlanningFacts,
        };
        let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
        let schema = Arc::new(arrow_schema::Schema::empty());
        let execution = novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            Vec::new().into_boxed_slice(),
            storage.clone(),
        )
        .unwrap();
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation =
            super::super::ConnectorReadSchemaCreation::new(storage, &mut request, &mut work);
        Arc::new(
            ConnectorTableMetadata::try_new_typed(
                ConnectorTableMetadataHeader {
                    identity: ConnectorTableIdentity {
                        catalog_name: adapter
                            .connector
                            .binding
                            .catalog_handle()
                            .catalog_name()
                            .clone(),
                        namespace: "db".into(),
                        table: "source".into(),
                    },
                    planning_facts: ConnectorTablePlanningFacts::empty(),
                    definition_facts: ConnectorTableDefinitionFacts::empty(),
                    version: None,
                    statistics_data_version: None,
                    table: crate::connector::ConnectorTableHandle::try_new(
                        adapter
                            .connector
                            .binding
                            .catalog_handle()
                            .catalog_name()
                            .clone(),
                        bytes::Bytes::from_static(b"prepared-source"),
                    )
                    .unwrap(),
                },
                schema,
                execution,
                &mut creation,
            )
            .unwrap(),
        )
    }

    fn prepared_source(
        adapter: &ReadRuntimeAdapter<Probe>,
        window_facts: Option<crate::connector::ConnectorChangeWindowFacts>,
    ) -> super::super::ConnectorPreparedSourceRead {
        prepared_source_with_facts(
            adapter,
            window_facts,
            ProbeSourceFacts {
                ordinal: 41,
                _retention: None,
            },
        )
    }

    fn prepared_source_with_facts(
        adapter: &ReadRuntimeAdapter<Probe>,
        window_facts: Option<crate::connector::ConnectorChangeWindowFacts>,
        facts: ProbeSourceFacts,
    ) -> super::super::ConnectorPreparedSourceRead {
        use crate::connector::read_stack::ConnectorReadSourcePreparationRequest;
        use novarocks_connector_types::ConnectorReadChangeWindow;
        let object = crate::connector::ConnectorTableObjectId::try_new(bytes::Bytes::from_static(
            b"source-object",
        ))
        .unwrap();
        let revision = |snapshot| {
            crate::connector::ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                adapter.connector.binding.connector_name().clone(),
                &object,
                Some(snapshot),
            )
            .unwrap()
        };
        let name = SchemaTableName::try_new("db", "source").unwrap();
        let observation = crate::connector::ConnectorProcessLocalPayload::new(
            crate::connector::LocalConnectorBindingKey {
                catalog_name: adapter
                    .connector
                    .binding
                    .catalog_handle()
                    .catalog_name()
                    .clone(),
                incarnation: crate::connector::LocalConnectorBindingEpoch::from_bytes([1; 16]),
            },
            Arc::new(41_i64),
        );
        let request = if window_facts.is_some() {
            ConnectorReadSourcePreparationRequest::current_change_window(
                name,
                prepared_source_metadata(adapter).table.clone(),
                observation,
                object.clone(),
                ConnectorReadChangeWindow::new(40, 41),
                revision(40),
                revision(41),
            )
        } else {
            ConnectorReadSourcePreparationRequest::snapshot(
                name,
                prepared_source_metadata(adapter).table.clone(),
                observation,
                object.clone(),
                41,
                revision(41),
            )
        };
        super::super::ConnectorPreparedSourceRead::new(
            adapter.binding.clone(),
            request,
            window_facts,
            prepared_source_metadata(adapter),
            None,
            false,
            BoundSourcePreparation::<Probe> { facts },
        )
    }

    #[test]
    fn prepared_source_projects_only_the_capabilities_of_its_closed_decision() {
        use crate::connector::ConnectorChangeWindowFacts as A;
        use novarocks_connector_types::ConnectorReadSourceProjection as P;
        let connector = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        use crate::connector::{
            ConnectorChangeWindowNegativeWeight, ConnectorChangeWindowNetZeroBasis,
            ConnectorChangeWindowNotIncrementalReason, ConnectorChangeWindowPartitionImpact,
            ConnectorChangeWindowVolume,
        };
        for (window_facts, permits_from, permits_delta) in [
            (None, false, false),
            (
                Some(A::NetZero(ConnectorChangeWindowNetZeroBasis::SameSnapshot)),
                false,
                true,
            ),
            (
                Some(A::NotIncremental(
                    ConnectorChangeWindowNotIncrementalReason::FromProjectionUnavailable {
                        from_snapshot_id: 40,
                    },
                )),
                false,
                false,
            ),
            (
                Some(A::NotIncremental(
                    ConnectorChangeWindowNotIncrementalReason::SnapshotAncestryBroken {
                        from_snapshot_id: 40,
                    },
                )),
                false,
                false,
            ),
            (
                Some(A::Difference {
                    negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                    partition_impact: ConnectorChangeWindowPartitionImpact::Unpartitioned,
                    volume: ConnectorChangeWindowVolume {
                        source_event_rows_upper_bound: 3,
                        source_data_file_bytes: 128,
                    },
                }),
                true,
                true,
            ),
        ] {
            let source = prepared_source(&adapter, window_facts);
            assert_eq!(
                source.request().uses_current_schema(),
                source.window_facts().is_some()
            );
            for projection in [P::To, P::From, P::Delta] {
                let before = connector.created_calls.load(Ordering::SeqCst);
                let result = adapter.project_prepared_source_read(&session(), &source, projection);
                let permitted = match projection {
                    P::To => true,
                    P::From => permits_from,
                    P::Delta => permits_delta,
                };
                assert_eq!(result.is_ok(), permitted);
                assert_eq!(
                    connector.created_calls.load(Ordering::SeqCst),
                    before + u64::from(permitted),
                );
                if let Err(error) = result {
                    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
                }
            }
        }
        assert_eq!(connector.prepared_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn unaligned_partition_replacement_never_projects_an_unrestricted_source() {
        use novarocks_connector_types::ConnectorReadSourceProjection as P;
        use novarocks_connector_types::{
            ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
        };
        use novarocks_connector_types::{
            ConnectorExactPartitionSliceOutcome, ConnectorExactSourcePartitionField,
            ConnectorExactSourcePartitionSlice,
        };

        let connector = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        let original = prepared_source(&adapter, None);
        let request = original
            .request()
            .clone()
            .with_exact_partition_slice(
                ConnectorExactSourcePartitionSlice::try_new(
                    vec![ConnectorExactSourcePartitionField {
                        source_field_id: bytes::Bytes::from_static(b"field"),
                        transform: ConnectorChangePartitionTransform::Identity,
                    }],
                    vec![vec![ConnectorChangePartitionValue::Null]].into(),
                )
                .unwrap(),
            )
            .unwrap();
        let unaligned = super::super::ConnectorPreparedSourceRead::new(
            adapter.binding.clone(),
            request,
            None,
            prepared_source_metadata(&adapter),
            Some(ConnectorExactPartitionSliceOutcome::NotAligned),
            false,
            BoundSourcePreparation::<Probe> {
                facts: ProbeSourceFacts {
                    ordinal: 41,
                    _retention: None,
                },
            },
        );
        assert!(unaligned.exact_partition_slice_volume().is_none());
        let before = connector.created_calls.load(Ordering::SeqCst);
        let error = adapter
            .project_prepared_source_read(&session(), &unaligned, P::To)
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(connector.created_calls.load(Ordering::SeqCst), before);
    }

    #[test]
    fn prepared_source_rejects_foreign_bindings_and_payloads_before_projection() {
        use novarocks_connector_types::ConnectorReadSourceProjection as P;
        let connector = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        let mut foreign = Probe::new();
        foreign.binding = ConnectorReadBinding::new(
            CatalogHandle::new(
                foreign.binding.catalog_handle().catalog_name().clone(),
                crate::connector::CatalogVersion::from_bytes([4; 32]),
            ),
            foreign.binding.connector_name().clone(),
        );
        let foreign = ReadRuntimeAdapter::new(Arc::new(foreign));
        let source = prepared_source(&adapter, None);
        assert!(
            foreign
                .project_prepared_source_read(&session(), &source, P::To)
                .is_err()
        );
        let wrong_type = super::super::ConnectorPreparedSourceRead::new(
            adapter.binding.clone(),
            source.request().clone(),
            None,
            prepared_source_metadata(&adapter),
            None,
            false,
            41_usize,
        );
        assert!(
            adapter
                .project_prepared_source_read(&session(), &wrong_type, P::To)
                .is_err()
        );
        assert_eq!(connector.created_calls.load(Ordering::SeqCst), 0);
        assert_eq!(foreign.connector.created_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn prepared_source_projects_into_another_request_of_the_same_exact_binding() {
        use novarocks_connector_types::ConnectorReadSourceProjection;
        let original = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let request = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let source = prepared_source(&original, None);
        let alias = source.clone();
        assert!(std::ptr::eq(source.to_metadata(), alias.to_metadata()));
        request
            .project_prepared_source_read(&session(), &source, ConnectorReadSourceProjection::To)
            .unwrap();
        assert_eq!(original.connector.created_calls.load(Ordering::SeqCst), 0);
        assert_eq!(request.connector.created_calls.load(Ordering::SeqCst), 1);
        assert_eq!(request.connector.prepared_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn prepared_source_aliases_retain_facts_without_the_original_request_inventory() {
        use novarocks_connector_types::ConnectorReadSourceProjection;
        let inventory_drops = Arc::new(AtomicU64::new(0));
        let facts_drops = Arc::new(AtomicU64::new(0));
        let connector = Arc::new(Probe {
            _source_request_inventory: Some(SourceDropWitness(inventory_drops.clone())),
            ..Probe::new()
        });
        let old_request = Arc::downgrade(&connector);
        let adapter = ReadRuntimeAdapter::new(connector.clone());
        let source = prepared_source_with_facts(
            &adapter,
            None,
            ProbeSourceFacts {
                ordinal: 41,
                _retention: Some(SourceDropWitness(facts_drops.clone())),
            },
        );
        let alias = source.clone();
        drop(adapter);
        drop(connector);
        assert!(old_request.upgrade().is_none());
        assert_eq!(inventory_drops.load(Ordering::SeqCst), 1);
        assert_eq!(facts_drops.load(Ordering::SeqCst), 0);

        // A different request of the same exact binding consumes retained
        // facts after the preparing connector and its inventory actually drop.
        let request = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        request
            .project_prepared_source_read(&session(), &alias, ConnectorReadSourceProjection::To)
            .unwrap();
        assert_eq!(request.connector.created_calls.load(Ordering::SeqCst), 1);
        assert_eq!(request.connector.prepared_calls.load(Ordering::SeqCst), 0);
        drop(source);
        assert_eq!(facts_drops.load(Ordering::SeqCst), 0);
        drop(alias);
        assert_eq!(facts_drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn frozen_mv_target_requires_connector_support_without_generic_fallback() {
        let connector = Arc::new(Probe::new());
        let name = SchemaTableName::try_new("db", "orders").unwrap();
        let object = crate::connector::ConnectorTableObjectId::try_new(bytes::Bytes::from_static(
            b"opaque-target-object",
        ))
        .unwrap();
        let direct = TypedConnectorReadMetadata::get_mv_target_handle(
            connector.as_ref(),
            &session(),
            &name,
            &object,
            Some(41),
        )
        .unwrap_err();
        assert_eq!(direct.kind(), ConnectorErrorKind::Unsupported);
        let adapter = ReadRuntimeAdapter::new(connector);
        for snapshot in [Some(41), None] {
            let erased = ConnectorReadMetadata::get_mv_target_handle(
                &adapter,
                &session(),
                &name,
                &object,
                snapshot,
            )
            .unwrap_err();
            assert_eq!(erased.kind(), ConnectorErrorKind::Unsupported);
        }
        assert!(
            ConnectorReadMetadata::get_table_handle(
                &adapter,
                &session(),
                &name,
                ConnectorReadRelationVersion::SnapshotId(41),
                None,
            )
            .unwrap()
            .is_some()
        );
    }

    fn adapter_and_filter() -> (
        ReadRuntimeAdapter<Probe>,
        Arc<ConnectorReadDynamicFilter>,
        ConnectorReadTableHandle,
        ConnectorReadSplit,
    ) {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let valid = adapter.wrap_column(Column(1));
        let bad = column_handle(adapter.binding().clone(), WrongColumn);
        let filter: Arc<ConnectorReadDynamicFilter> = Arc::new(BadFilter {
            covered: BTreeSet::from([valid]),
            bad,
        });
        let table = adapter.wrap_table(Table);
        let split = adapter.wrap_split(Split);
        (adapter, filter, table, split)
    }

    #[test]
    fn a_typed_snapshot_projects_one_observation_even_during_publication() {
        struct Live(BTreeSet<ConnectorReadColumnHandle>);
        impl DynamicFilter<ConnectorReadColumnHandle> for Live {
            fn columns_covered(&self) -> &BTreeSet<ConnectorReadColumnHandle> {
                &self.0
            }
            fn current_predicate(&self) -> TupleDomain<ConnectorReadColumnHandle> {
                panic!("read the complete observation")
            }
            fn is_complete(&self) -> bool {
                panic!("completion cannot be resampled")
            }
            fn is_awaitable(&self) -> bool {
                false
            }
            fn snapshot(&self) -> DynamicFilterSnapshot<ConnectorReadColumnHandle> {
                DynamicFilterSnapshot::new(TupleDomain::none(), false)
            }
        }
        let (adapter, filter, _, _) = adapter_and_filter();
        let live = Live(filter.columns_covered().clone());
        let typed = TypedConnectorDynamicFilter::new(adapter, Arc::new(live)).unwrap();
        let observed = typed.snapshot();
        assert!(observed.current_predicate().is_none());
        assert!(!observed.is_complete());
    }

    fn test_session() -> ConnectorSession {
        ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH)
            .expect("session")
    }

    fn current_relation_request(
        name: SchemaTableName,
    ) -> crate::connector::read_stack::ConnectorReadRelationPreparationRequest {
        use crate::connector::read_stack::{
            ConnectorReadRelationPreparationKind as K, ConnectorReadRelationPreparationRequest as R,
        };
        R::new(
            name,
            K::Table {
                version: ConnectorReadRelationVersion::Current,
                reference: None,
            },
        )
    }

    #[tokio::test]
    async fn relation_preparation_waits_before_the_exact_author_creates_a_handle() {
        use futures::FutureExt;
        let (release, gate) = futures::channel::oneshot::channel();
        let probe = Probe::new();
        *probe.preparation_gate.lock().unwrap() = Some(gate);
        let connector = Arc::new(probe);
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        let session = test_session();
        let name = SchemaTableName::try_new("db", "t").unwrap();
        let request = current_relation_request(name);
        let mut preparing = adapter.prepare_relation(&session, &request);
        assert!(preparing.as_mut().now_or_never().is_none());
        assert_eq!(connector.prepared_calls.load(Ordering::SeqCst), 1);
        assert_eq!(connector.created_calls.load(Ordering::SeqCst), 0);
        release.send(()).unwrap();
        let prepared = preparing.await.unwrap().unwrap();
        assert_eq!(prepared.binding(), adapter.binding());
        let (table, _) = adapter
            .create_prepared_relation(prepared)
            .unwrap()
            .unwrap()
            .into_parts();
        assert_eq!(table.binding(), adapter.binding());
        assert_eq!(connector.created_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn prepared_relation_cannot_cross_equal_catalog_bindings_with_distinct_authors() {
        let original = Arc::new(Probe::new());
        let replacement = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&original));
        let other = ReadRuntimeAdapter::new(Arc::clone(&replacement));
        assert_eq!(adapter.binding(), other.binding());
        let session = test_session();
        let name = SchemaTableName::try_new("db", "t").unwrap();
        let request = current_relation_request(name);
        let prepared = adapter
            .prepare_relation(&session, &request)
            .await
            .unwrap()
            .unwrap();
        let error = other.create_prepared_relation(prepared).err().unwrap();
        assert_eq!(error.kind(), binding_error().kind());
        assert_eq!(original.created_calls.load(Ordering::SeqCst), 0);
        assert_eq!(replacement.created_calls.load(Ordering::SeqCst), 0);
        let prepared = adapter
            .prepare_relation(&session, &request)
            .await
            .unwrap()
            .unwrap();
        adapter.create_prepared_relation(prepared).unwrap().unwrap();
        assert_eq!(original.created_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn full_relation_preparation_keeps_original_author_and_selection() {
        use crate::connector::read_stack::{
            ConnectorReadRelationPreparationKind as K, ConnectorReadRelationPreparationRequest as R,
        };
        let connector = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        let other = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let session = test_session();
        let request = R::new(
            SchemaTableName::try_new("db", "t").unwrap(),
            K::Table {
                version: ConnectorReadRelationVersion::SnapshotId(41),
                reference: Some("branch".into()),
            },
        );
        let prepared = adapter
            .prepare_relation(&session, &request)
            .await
            .unwrap()
            .unwrap();
        let error = other.create_prepared_relation(prepared).err().unwrap();
        assert_eq!(error.kind(), binding_error().kind());
        assert_eq!(connector.created_calls.load(Ordering::SeqCst), 0);
        let prepared = adapter
            .prepare_relation(&session, &request)
            .await
            .unwrap()
            .unwrap();
        let (table, hint) = adapter
            .create_prepared_relation(prepared)
            .unwrap()
            .unwrap()
            .into_parts();
        assert_eq!(table.binding(), adapter.binding());
        assert!(hint.is_none());
        assert_eq!(connector.prepared_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn owned_split_future_keeps_the_same_author_after_borrowing_wait_is_cancelled() {
        use crate::connector::read_stack::ConnectorSplitOpenRequest;
        use futures::FutureExt;
        let (release, gate) = futures::channel::oneshot::channel();
        let connector = Arc::new(Probe::new());
        *connector.split_gate.lock().unwrap() = Some(gate);
        let original = Arc::downgrade(&connector);
        let adapter = ReadRuntimeAdapter::new(Arc::clone(&connector));
        let table = adapter.wrap_table(Table);
        let mut original_owner = None;
        let mut opening = adapter.get_splits(
            ConnectorSplitOpenRequest::new(
                test_session(),
                table,
                Vec::new(),
                BTreeSet::new(),
                Constraint::of_summary(TupleDomain::all()),
            ),
            &mut original_owner,
        );
        assert!(opening.as_mut().now_or_never().is_none());
        assert_eq!(connector.split_calls.load(Ordering::SeqCst), 1);
        drop(adapter);
        drop(connector);
        assert!(original.upgrade().is_some());
        // Dropping the temporary borrowing poll did not drop the stable F.
        release.send(()).unwrap();
        let error = opening.await.err().unwrap();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(original.upgrade().is_none());
    }

    #[tokio::test]
    async fn occupied_split_owner_refuses_before_connector_and_preserves_original() {
        let connector = Arc::new(Probe::new());
        let adapter = ReadRuntimeAdapter::new(connector.clone());
        let retained = Arc::new(41_i64);
        let weak = Arc::downgrade(&retained);
        let mut owner = Some(crate::connector::ConnectorProcessLocalPayload::new(
            crate::connector::LocalConnectorBindingKey {
                catalog_name: connector.binding.catalog_handle().catalog_name().clone(),
                incarnation: crate::connector::LocalConnectorBindingEpoch::from_bytes([1; 16]),
            },
            retained,
        ));
        let error = adapter
            .get_splits(
                super::super::ConnectorSplitOpenRequest::new(
                    test_session(),
                    adapter.wrap_table(Table),
                    Vec::new(),
                    BTreeSet::new(),
                    Constraint::of_summary(TupleDomain::all()),
                ),
                &mut owner,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.kind(),
            crate::connector::ConnectorErrorKind::InvalidRequest
        );
        assert_eq!(connector.split_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            **owner.as_ref().unwrap().value::<i64>("catalog").unwrap(),
            41
        );
        assert!(weak.upgrade().is_some());
        drop(owner);
        assert!(weak.upgrade().is_none());
    }

    fn probe_public_schema(
        adapter: &ReadRuntimeAdapter<Probe>,
        table: &ConnectorReadTableHandle,
        columns: &[ConnectorReadColumnHandle],
    ) -> Result<
        ConnectorReadPublicSchema,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = super::super::ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        ConnectorReadMetadata::read_public_schema(
            adapter,
            &test_session(),
            table,
            columns,
            &mut creation,
        )
    }

    #[test]
    fn public_read_schema_answers_the_frozen_columns_in_assignment_order() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let table = adapter.wrap_table(Table);
        let columns = [2, 1, 2].map(|id| adapter.wrap_column(Column(id)));
        let schema = probe_public_schema(&adapter, &table, &columns).expect("public schema");
        assert_eq!(
            schema
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["c2", "c1", "c2"]
        );
        assert_eq!(
            schema.logical_types(),
            [novarocks_scalar_types::ValueLogicalType::Physical; 3]
        );
    }

    #[test]
    fn public_read_schema_refuses_an_answer_that_cannot_be_paired_with_its_columns() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let table = adapter.wrap_table(Table);
        let columns = [adapter.wrap_column(Column(PUBLIC_SCHEMA_EXTRA_FIELD))];
        let error = probe_public_schema(&adapter, &table, &columns)
            .expect_err("one field too many is refused");
        assert!(
            matches!(error, novarocks_connector_types::PureConnectorCompileError::Connector(error)
            if error.kind() == ConnectorErrorKind::InvalidRequest)
        );
    }

    #[test]
    fn public_read_schema_refuses_a_column_of_another_generation() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let mut other = Probe::new();
        other.binding = ConnectorReadBinding::new(
            CatalogHandle::new(
                CatalogName::parse("catalog").expect("catalog name"),
                crate::connector::CatalogVersion::from_bytes([4; 32]),
            ),
            other.binding.connector_name().clone(),
        );
        let other = ReadRuntimeAdapter::new(Arc::new(other));
        let table = adapter.wrap_table(Table);
        let foreign = [other.wrap_column(Column(1))];
        let error = probe_public_schema(&adapter, &table, &foreign)
            .expect_err("a column of another admitted generation is refused");
        assert!(
            matches!(error, novarocks_connector_types::PureConnectorCompileError::Connector(error)
            if error.kind() == ConnectorErrorKind::InvalidRequest)
        );
    }

    #[test]
    fn public_read_schema_preserves_original_creation_refusal_before_connector_entry() {
        use novarocks_connector_types::PureConnectorCompileError;
        use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for stop_at_request in [false, true] {
                let probe = Arc::new(Probe::new());
                let adapter = ReadRuntimeAdapter::new(probe.clone());
                let table = adapter.wrap_table(Table);
                let columns = [adapter.wrap_column(Column(1))];
                let requests = std::cell::RefCell::new(Vec::new());
                let steps = std::cell::RefCell::new(Vec::new());
                let mut request = |layout| {
                    requests.borrow_mut().push(layout);
                    Err(cause.clone())
                };
                let mut work = |units| {
                    steps.borrow_mut().push(units);
                    if stop_at_request {
                        Ok(())
                    } else {
                        Err(cause.clone())
                    }
                };
                let mut creation = super::super::ConnectorReadSchemaCreation::new(
                    ValueTypeStorageLifetime::pure(),
                    &mut request,
                    &mut work,
                );
                let result = ConnectorReadMetadata::read_public_schema(
                    &adapter,
                    &test_session(),
                    &table,
                    &columns,
                    &mut creation,
                );
                assert!(
                    matches!(result, Err(PureConnectorCompileError::Control(actual)) if actual == cause)
                );
                assert_eq!(probe.public_schema_calls.load(Ordering::SeqCst), 0);
                assert_eq!(*steps.borrow(), [1]);
                if stop_at_request {
                    assert_eq!(
                        *requests.borrow(),
                        [std::alloc::Layout::array::<&Column>(1).unwrap()]
                    );
                } else {
                    assert!(requests.borrow().is_empty());
                }
            }
        }
    }

    #[test]
    fn relation_freezes_the_connector_transaction_without_exposing_payloads() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let relation = adapter
            .relation(
                &session(),
                ConnectorReadRelationKind::Table,
                adapter.wrap_table(Table),
            )
            .expect("same-binding table forms a relation");
        assert_eq!(relation.kind(), ConnectorReadRelationKind::Table);
        assert_eq!(
            adapter
                .transaction(relation.transaction())
                .expect("transaction"),
            &()
        );
    }

    #[test]
    fn static_attempt_access_requires_explicit_mode_and_exact_binding() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let table = adapter.wrap_table(Table);
        let unsupported = ConnectorReadRequestControl::unsupported_attempt_access(
            Arc::new(adapter.clone()),
            Arc::new(adapter.clone()),
        );
        let error = match unsupported.seal_attempt_access(&table) {
            Ok(_) => panic!("absence of an explicit access mode must fail closed"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);

        let static_control = ConnectorReadRequestControl::static_attempt_access(
            Arc::new(adapter.clone()),
            Arc::new(adapter.clone()),
            adapter.binding().clone(),
        );
        let source = static_control
            .seal_attempt_access(&table)
            .expect("static access is explicitly declared");
        let attempt = crate::connector::ConnectorAttemptContext::from_admitted_request(
            crate::connector::ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(1),
                novarocks_resource_api::stop::StopSource::new().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .expect("attempt request context"),
        );
        futures::executor::block_on(source.for_attempt(&attempt))
            .expect("same static binding rebinds for a new attempt");

        let foreign_adapter = ReadRuntimeAdapter::new(Arc::new(Probe {
            public_schema_calls: AtomicU64::new(0),
            binding: ConnectorReadBinding::new(
                CatalogHandle::new(
                    CatalogName::parse("other").expect("catalog name"),
                    crate::connector::CatalogVersion::from_bytes([4; 32]),
                ),
                ConnectorName::parse("probe").expect("connector name"),
            ),

            ..Probe::new()
        }));
        let error = match static_control.seal_attempt_access(&foreign_adapter.wrap_table(Table)) {
            Ok(_) => panic!("a foreign generation cannot enter the static access source"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[test]
    fn connector_attempt_access_rejects_foreign_returned_generation() {
        struct ReturnRuntime(ConnectorReadAttemptRuntime);
        impl ConnectorReadAttemptAccessReacquirer for ReturnRuntime {
            fn for_attempt<'a>(
                &'a self,
                _request: &'a crate::connector::ConnectorAttemptContext,
            ) -> futures::future::BoxFuture<'a, Result<ConnectorReadAttemptRuntime, ConnectorError>>
            {
                Box::pin(async move { Ok(self.0.clone()) })
            }
        }

        struct SealWith(Arc<dyn ConnectorReadAttemptAccessReacquirer>);
        impl ConnectorReadAttemptAccessSealer for SealWith {
            fn seal(
                &self,
                _frozen: &ConnectorReadTableHandle,
                mint: ConnectorReadAttemptAccessMint,
            ) -> Result<ConnectorReadAttemptAccessSource, ConnectorError> {
                Ok(mint.seal(Arc::clone(&self.0)))
            }
        }

        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let foreign_adapter = ReadRuntimeAdapter::new(Arc::new(Probe {
            public_schema_calls: AtomicU64::new(0),
            binding: ConnectorReadBinding::new(
                CatalogHandle::new(
                    CatalogName::parse("foreign").expect("catalog name"),
                    crate::connector::CatalogVersion::from_bytes([9; 32]),
                ),
                ConnectorName::parse("probe").expect("connector name"),
            ),

            ..Probe::new()
        }));
        let foreign = ConnectorReadAttemptRuntime::new(Arc::new(foreign_adapter.clone()));
        let control = ConnectorReadRequestControl::connector_reacquire_attempt_access(
            Arc::new(adapter.clone()),
            Arc::new(adapter.clone()),
            Arc::new(SealWith(Arc::new(ReturnRuntime(foreign)))),
        );
        let source = control
            .seal_attempt_access(&adapter.wrap_table(Table))
            .expect("same-generation handle seals");
        let request = crate::connector::ConnectorAttemptContext::from_admitted_request(
            crate::connector::ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(1),
                novarocks_resource_api::stop::StopSource::new().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .expect("attempt request context"),
        );
        let error = match futures::executor::block_on(source.for_attempt(&request)) {
            Ok(_) => panic!("reacquirer must not replace the sealed generation"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[test]
    fn connector_sealer_cannot_replay_a_source_from_an_earlier_seal() {
        struct ReturnRuntime(ConnectorReadAttemptRuntime);
        impl ConnectorReadAttemptAccessReacquirer for ReturnRuntime {
            fn for_attempt<'a>(
                &'a self,
                _request: &'a crate::connector::ConnectorAttemptContext,
            ) -> futures::future::BoxFuture<'a, Result<ConnectorReadAttemptRuntime, ConnectorError>>
            {
                Box::pin(async move { Ok(self.0.clone()) })
            }
        }

        struct ReplaySource {
            prior: Mutex<Option<ConnectorReadAttemptAccessSource>>,
            reacquirer: Arc<dyn ConnectorReadAttemptAccessReacquirer>,
        }
        impl ConnectorReadAttemptAccessSealer for ReplaySource {
            fn seal(
                &self,
                _frozen: &ConnectorReadTableHandle,
                mint: ConnectorReadAttemptAccessMint,
            ) -> Result<ConnectorReadAttemptAccessSource, ConnectorError> {
                let mut prior = self.prior.lock().expect("prior source lock");
                if let Some(source) = prior.as_ref() {
                    return Ok(source.clone());
                }
                let source = mint.seal(Arc::clone(&self.reacquirer));
                *prior = Some(source.clone());
                Ok(source)
            }
        }

        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let returned = ConnectorReadAttemptRuntime::new(Arc::new(adapter.clone()));
        let control = ConnectorReadRequestControl::connector_reacquire_attempt_access(
            Arc::new(adapter.clone()),
            Arc::new(adapter.clone()),
            Arc::new(ReplaySource {
                prior: Mutex::new(None),
                reacquirer: Arc::new(ReturnRuntime(returned)),
            }),
        );
        control
            .seal_attempt_access(&adapter.wrap_table(Table))
            .expect("first seal owns its mint");
        let error = match control.seal_attempt_access(&adapter.wrap_table(Table)) {
            Ok(_) => panic!("a prior source must not satisfy another seal"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[test]
    fn attempt_access_rejects_mixed_metadata_and_split_generations() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let foreign_adapter = ReadRuntimeAdapter::new(Arc::new(Probe {
            public_schema_calls: AtomicU64::new(0),
            binding: ConnectorReadBinding::new(
                CatalogHandle::new(
                    CatalogName::parse("foreign").expect("catalog name"),
                    crate::connector::CatalogVersion::from_bytes([8; 32]),
                ),
                ConnectorName::parse("probe").expect("connector name"),
            ),

            ..Probe::new()
        }));
        let control = ConnectorReadRequestControl::static_attempt_access(
            Arc::new(adapter.clone()),
            Arc::new(foreign_adapter),
            adapter.binding().clone(),
        );
        let error = match control.seal_attempt_access(&adapter.wrap_table(Table)) {
            Ok(_) => panic!("mixed request services must fail closed"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    #[test]
    fn creation_time_filter_contract_error_closes_the_unpublished_stream() {
        let (adapter, filter, table, split) = adapter_and_filter();
        let close_called = Arc::new(AtomicBool::new(false));
        let relation = adapter
            .relation(&session(), ConnectorReadRelationKind::Table, table)
            .unwrap();
        let provider = AdapterPageSourceProvider {
            provider: Arc::new(TestProvider {
                trigger_during_create: true,
                close_called: close_called.clone(),
            }),
            adapter,
        };

        let error = match provider.create_page_stream(
            &session(),
            &relation,
            &split,
            1,
            &[],
            &filter,
            &crate::connector::read_stack::testkit::ConnectorTurnTestControl::new().1,
        ) {
            Ok(_) => panic!("latching during creation must reject the stream"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(close_called.load(Ordering::SeqCst));
    }

    #[test]
    fn poll_time_filter_contract_error_wins_over_the_same_poll_page() {
        use futures::StreamExt;

        let (adapter, filter, table, split) = adapter_and_filter();
        let close_called = Arc::new(AtomicBool::new(false));
        let relation = adapter
            .relation(&session(), ConnectorReadRelationKind::Table, table)
            .unwrap();
        let provider = AdapterPageSourceProvider {
            provider: Arc::new(TestProvider {
                trigger_during_create: false,
                close_called: close_called.clone(),
            }),
            adapter,
        };
        let mut stream = provider
            .create_page_stream(
                &session(),
                &relation,
                &split,
                1,
                &[],
                &filter,
                &crate::connector::read_stack::testkit::ConnectorTurnTestControl::new().1,
            )
            .expect("stream is valid before its first connector callback");

        let error = futures::executor::block_on(stream.next())
            .expect("an item")
            .expect_err("latched error must win over a same-poll page");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        futures::executor::block_on(stream.close()).expect("the host closes the ended stream");
        assert!(close_called.load(Ordering::SeqCst));
    }

    #[derive(Default)]
    struct TestPreparationControl {
        paused: AtomicBool,
        stopped: AtomicBool,
        retained: AtomicU64,
        changed: futures::task::AtomicWaker,
    }

    impl ConnectorPreparationControl for TestPreparationControl {
        fn request_pause(&self) {
            self.paused.store(true, Ordering::SeqCst);
        }

        fn request_resume(&self) {
            self.paused.store(false, Ordering::SeqCst);
        }

        fn request_reclaim(&self) {
            self.retained.store(0, Ordering::SeqCst);
        }

        fn request_stop(&self) {
            self.stopped.store(true, Ordering::SeqCst);
            self.retained.store(0, Ordering::SeqCst);
            self.changed.wake();
        }

        fn retained_input_bytes(&self) -> u64 {
            self.retained.load(Ordering::SeqCst)
        }

        fn is_drained(&self) -> bool {
            self.stopped.load(Ordering::SeqCst)
        }

        fn wait_drained(
            &self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), ConnectorError>> + Send + '_>,
        > {
            Box::pin(futures::future::poll_fn(move |cx| {
                self.changed.register(cx.waker());
                if self.is_drained() {
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }))
        }
    }

    struct TestPrepared {
        control: Arc<TestPreparationControl>,
        filter: Arc<dyn DynamicFilter<Column>>,
        close_called: Arc<AtomicBool>,
    }

    impl TypedConnectorPreparedPageSource<Probe> for TestPrepared {
        fn advance(
            &mut self,
            remaining_input_bytes: u64,
        ) -> Result<ConnectorPreparationProgress, ConnectorError> {
            let _ = self.filter.current_predicate();
            if remaining_input_bytes < 4 {
                return Ok(ConnectorPreparationProgress::Deferred);
            }
            self.control.retained.store(4, Ordering::SeqCst);
            Ok(ConnectorPreparationProgress::Ready)
        }

        fn retained_input_bytes(&self) -> u64 {
            self.control.retained_input_bytes()
        }

        fn control(&self) -> Arc<dyn ConnectorPreparationControl> {
            self.control.clone()
        }

        fn promote(
            self: Box<Self>,
            dynamic_filter: &Arc<dyn DynamicFilter<Column>>,
            _budget: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            let _ = dynamic_filter.current_predicate();
            Ok(Box::pin(TestPageStream {
                dynamic_filter: None,
                close_called: self.close_called.clone(),
            }))
        }
    }

    struct TestPreparationProvider {
        control: Arc<TestPreparationControl>,
        close_called: Arc<AtomicBool>,
        created: Arc<AtomicBool>,
        supports_preparation: bool,
    }

    impl TypedConnectorPageSourceProvider<Probe> for TestPreparationProvider {
        fn create_page_stream(
            &self,
            _session: &ConnectorSession,
            _table: &Table,
            _execution: Option<&()>,
            _split: &Split,
            _scheduled_split_sequence_id: u64,
            _columns: &[Assignment<Column>],
            _dynamic_filter: &Arc<dyn DynamicFilter<Column>>,
            _budget: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            self.created.store(true, Ordering::SeqCst);
            Ok(Box::pin(TestPageStream {
                dynamic_filter: None,
                close_called: self.close_called.clone(),
            }))
        }

        fn prepare_page_source(
            &self,
            _session: &ConnectorSession,
            _table: &Table,
            _execution: Option<&()>,
            _split: &Split,
            _scheduled_split_sequence_id: u64,
            _columns: &[Assignment<Column>],
            dynamic_filter: &Arc<dyn DynamicFilter<Column>>,
        ) -> Result<TypedConnectorPreparationStart<Probe>, ConnectorError> {
            if !self.supports_preparation {
                return Ok(TypedConnectorPreparationStart::Unsupported);
            }
            Ok(TypedConnectorPreparationStart::Prepared(Box::new(
                TestPrepared {
                    control: self.control.clone(),
                    filter: dynamic_filter.clone(),
                    close_called: self.close_called.clone(),
                },
            )))
        }
    }

    #[test]
    fn unsupported_preparation_never_opens_a_page_stream() {
        let (adapter, filter, table, split) = adapter_and_filter();
        let created = Arc::new(AtomicBool::new(false));
        let relation = adapter
            .relation(&session(), ConnectorReadRelationKind::Table, table)
            .unwrap();
        let provider = AdapterPageSourceProvider {
            provider: Arc::new(TestPreparationProvider {
                control: Arc::default(),
                close_called: Arc::new(AtomicBool::new(false)),
                created: created.clone(),
                supports_preparation: false,
            }),
            adapter,
        };
        assert!(matches!(
            provider
                .prepare_page_source(&session(), &relation, &split, 1, &[], &filter)
                .expect("unsupported is an explicit verdict"),
            ConnectorPreparationStart::Unsupported
        ));
        assert!(!created.load(Ordering::SeqCst));
    }

    #[test]
    fn prepared_input_obeys_capacity_and_live_filter_on_promotion() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let column = adapter.wrap_column(Column(1));
        let initial_filter: Arc<ConnectorReadDynamicFilter> =
            Arc::new(crate::connector::read_stack::CompleteAllDynamicFilter::new(
                BTreeSet::from([column.clone()]),
            ));
        let later_filter: Arc<ConnectorReadDynamicFilter> = Arc::new(BadFilter {
            covered: BTreeSet::from([column]),
            bad: column_handle(adapter.binding().clone(), WrongColumn),
        });
        let table = adapter.wrap_table(Table);
        let split = adapter.wrap_split(Split);
        let control = Arc::new(TestPreparationControl::default());
        let close_called = Arc::new(AtomicBool::new(false));
        let created = Arc::new(AtomicBool::new(false));
        let relation = adapter
            .relation(&session(), ConnectorReadRelationKind::Table, table)
            .unwrap();
        let provider = AdapterPageSourceProvider {
            provider: Arc::new(TestPreparationProvider {
                control: control.clone(),
                close_called: close_called.clone(),
                created: created.clone(),
                supports_preparation: true,
            }),
            adapter,
        };
        let ConnectorPreparationStart::Prepared(mut prepared) = provider
            .prepare_page_source(&session(), &relation, &split, 1, &[], &initial_filter)
            .expect("preparation starts")
        else {
            panic!("connector supports preparation");
        };
        assert!(!created.load(Ordering::SeqCst));
        assert_eq!(
            prepared.advance(3).expect("bounded step"),
            ConnectorPreparationProgress::Deferred
        );
        assert_eq!(prepared.retained_input_bytes(), 0);
        assert_eq!(
            prepared.advance(4).expect("bounded step"),
            ConnectorPreparationProgress::Ready
        );
        assert_eq!(prepared.control().retained_input_bytes(), 4);
        let error = match prepared.promote(
            &later_filter,
            &crate::connector::read_stack::testkit::ConnectorTurnTestControl::new().1,
        ) {
            Ok(_) => panic!("invalid live filter cannot publish a stream"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(close_called.load(Ordering::SeqCst));
    }

    struct TestSuccessorStream {
        control: Arc<TestPreparationControl>,
        candidates: usize,
        over_budget: bool,
    }

    impl Stream for TestSuccessorStream {
        type Item = Result<SourcePage, ConnectorError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl ConnectorPageStream for TestSuccessorStream {
        fn advance_successor_preparation(
            self: Pin<&mut Self>,
            remaining_input_bytes: u64,
            remaining_candidates: usize,
        ) -> Result<ConnectorPreparationProgress, ConnectorError> {
            let this = self.get_mut();
            if remaining_input_bytes < 2 || remaining_candidates == 0 {
                return Ok(ConnectorPreparationProgress::Deferred);
            }
            let bytes = if this.over_budget { 3 } else { 2 };
            this.control.retained.store(bytes, Ordering::SeqCst);
            this.candidates += 1;
            Ok(ConnectorPreparationProgress::Ready)
        }

        fn successor_preparation_input_bytes(&self) -> u64 {
            self.control.retained_input_bytes()
        }

        fn successor_preparation_candidate_count(&self) -> usize {
            self.candidates
        }

        fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
            Some(self.control.clone())
        }

        fn metrics(&self) -> PageSourceMetrics {
            PageSourceMetrics::default()
        }

        fn memory_usage_bytes(&self) -> u64 {
            0
        }

        fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn checked_stream_forwards_successor_control_and_enforces_capacity() {
        let adapter = ReadRuntimeAdapter::new(Arc::new(Probe::new()));
        let filter: Arc<ConnectorReadDynamicFilter> = Arc::new(
            crate::connector::read_stack::CompleteAllDynamicFilter::new(BTreeSet::new()),
        );
        let checked_filter = Arc::new(
            TypedConnectorDynamicFilter::new(adapter, filter).expect("valid filter binding"),
        );
        let control = Arc::new(TestPreparationControl::default());
        let mut stream = Box::pin(CheckedPageStream::<Probe> {
            stream: Box::pin(TestSuccessorStream {
                control: control.clone(),
                candidates: 0,
                over_budget: false,
            }),
            dynamic_filter: checked_filter.clone(),
        });
        assert_eq!(
            stream
                .as_mut()
                .advance_successor_preparation(1, 1)
                .expect("deferred"),
            ConnectorPreparationProgress::Deferred
        );
        stream
            .successor_preparation_control()
            .expect("independent control")
            .request_pause();
        assert!(control.paused.load(Ordering::SeqCst));
        stream
            .successor_preparation_control()
            .expect("independent control")
            .request_resume();
        assert_eq!(
            stream
                .as_mut()
                .advance_successor_preparation(2, 1)
                .expect("ready"),
            ConnectorPreparationProgress::Ready
        );
        assert_eq!(stream.successor_preparation_input_bytes(), 2);
        assert_eq!(stream.successor_preparation_candidate_count(), 1);

        let violating_control = Arc::new(TestPreparationControl::default());
        let mut violating = Box::pin(CheckedPageStream::<Probe> {
            stream: Box::pin(TestSuccessorStream {
                control: violating_control.clone(),
                candidates: 0,
                over_budget: true,
            }),
            dynamic_filter: checked_filter,
        });
        assert_eq!(
            violating
                .as_mut()
                .advance_successor_preparation(2, 1)
                .expect_err("over-turn input must fail")
                .kind(),
            ConnectorErrorKind::Internal
        );
        assert!(violating_control.stopped.load(Ordering::SeqCst));
    }
}
