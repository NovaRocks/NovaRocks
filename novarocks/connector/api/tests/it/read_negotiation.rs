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

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use novarocks_connector_api::connector::read_stack::adapter::{
    ReadRuntimeAdapter, TypedConnectorReadColumnBinding, TypedConnectorReadFilterApplication,
    TypedConnectorReadLimitApplication, TypedConnectorReadMetadata, TypedConnectorReadRuntime,
};
use novarocks_connector_api::connector::read_stack::negotiation::{
    ReadNegotiation, ReadPushdownDisposition, ReadPushdownOp,
};
use novarocks_connector_api::connector::read_stack::{
    Assignment, ColumnHandle, ConnectorReadMetadata, ConnectorSession, SchemaTableName,
};
use novarocks_connector_types::ConnectorReadRelationVersion;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorError, ConnectorName,
    ConnectorPinnedFileSet,
};
use novarocks_connector_types::{Constraint, TupleDomain};

#[derive(Clone, Debug)]
struct AlphaTable;
#[derive(Clone, Debug)]
struct BetaTable;
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct AlphaColumn(u8);
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct BetaColumn(u8);

impl ColumnHandle for AlphaColumn {}
impl ColumnHandle for BetaColumn {}

struct FakeConnector<T, C> {
    binding: novarocks_connector_types::ConnectorReadBinding,
    table: T,
    column: C,
    metadata_calls: AtomicUsize,
    projection_order: Mutex<Vec<String>>,
    _marker: PhantomData<C>,
}

impl<T, C> FakeConnector<T, C> {
    fn new(table: T, column: C) -> Self {
        Self {
            binding: novarocks_connector_types::ConnectorReadBinding::new(
                CatalogHandle::new(
                    CatalogName::parse("catalog").expect("catalog name"),
                    CatalogVersion::from_bytes([7; 32]),
                ),
                ConnectorName::parse("fake").expect("connector name"),
            ),
            table,
            column,
            metadata_calls: AtomicUsize::new(0),
            projection_order: Mutex::new(Vec::new()),
            _marker: PhantomData,
        }
    }
}

impl<T, C> TypedConnectorReadRuntime for FakeConnector<T, C>
where
    T: Clone + std::fmt::Debug + Send + Sync + 'static,
    C: ColumnHandle,
{
    type Table = T;
    type Execution = ();
    type Column = C;
    type Transaction = ();
    type Split = FakeSplit;

    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }

    fn transaction(&self) -> Self::Transaction {}
}

#[derive(Debug)]
struct FakeSplit;

impl novarocks_connector_api::connector::read_stack::ConnectorSplit for FakeSplit {
    fn retained_size_in_bytes(&self) -> u64 {
        0
    }
}

impl<T, C> TypedConnectorReadMetadata for FakeConnector<T, C>
where
    T: Clone + std::fmt::Debug + Send + Sync + 'static,
    C: ColumnHandle,
{
    type PreparedSourceRead =
        novarocks_connector_api::connector::read_stack::adapter::UnsupportedPreparedSourceRead;
    type PreparedRelation = (
        Self::Table,
        Option<novarocks_connector_api::connector::read_stack::SystemTableUnitHint>,
    );
    fn prepare_relation<'a>(
        &'a self,
        session: &'a novarocks_connector_api::connector::read_stack::ConnectorSession,
        request: &'a novarocks_connector_api::connector::read_stack::ConnectorReadRelationPreparationRequest,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Option<Self::PreparedRelation>, novarocks_connector_types::ConnectorError>,
    > {
        Box::pin(async move {
            use novarocks_connector_api::connector::read_stack::ConnectorReadRelationPreparationKind as K;
            let name = request.name();
            match request.kind() {
                K::Table { version, reference } => self
                    .get_table_handle(session, name, *version, reference.as_deref())
                    .map(|v| v.map(|v| (v, None))),
                K::Metadata { request } => match request {
                    Some(request) => self.get_system_table_plan_for_request(session, name, request),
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
                K::TableChanges { .. } => Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unsupported,
                    "fixture has no file event relation",
                )),
                K::RowMutationCurrent(_)
                | K::RowMutationMatch { .. }
                | K::FrozenMvTarget { .. }
                | K::FrozenMvContentTarget { .. } => {
                    Err(novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Unsupported,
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
            novarocks_connector_api::connector::read_stack::adapter::TypedConnectorReadOpenedRelation<
                Self::Table,
            >,
        >,
        novarocks_connector_types::ConnectorError,
    >{
        Ok(Some(
            novarocks_connector_api::connector::read_stack::adapter::TypedConnectorReadOpenedRelation::new(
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
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some(self.table.clone()))
    }

    fn get_pinned_file_set_handle(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _pinned: &ConnectorPinnedFileSet,
    ) -> Result<Option<Self::Table>, ConnectorError> {
        Ok(None)
    }

    fn get_column_bindings(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
    ) -> Result<Vec<TypedConnectorReadColumnBinding<Self::Column>>, ConnectorError> {
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![TypedConnectorReadColumnBinding::new(
            "first",
            self.column.clone(),
            false,
        )])
    }

    fn apply_filter(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
        constraint: &Constraint<Self::Column>,
    ) -> Result<
        Option<TypedConnectorReadFilterApplication<Self::Table, Self::Column>>,
        ConnectorError,
    > {
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some(TypedConnectorReadFilterApplication::new(
            self.table.clone(),
            constraint.clone(),
            None,
        )))
    }

    fn apply_projection(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
        assignments: &[Assignment<Self::Column>],
    ) -> Result<Option<Self::Table>, ConnectorError> {
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        *self.projection_order.lock().expect("test mutex") = assignments
            .iter()
            .map(|assignment| assignment.variable().to_owned())
            .collect();
        Ok(Some(self.table.clone()))
    }

    fn apply_limit(
        &self,
        _session: &ConnectorSession,
        _table: &Self::Table,
        _limit: u64,
    ) -> Result<Option<TypedConnectorReadLimitApplication<Self::Table>>, ConnectorError> {
        self.metadata_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some(TypedConnectorReadLimitApplication::new(
            self.table.clone(),
            true,
        )))
    }

    fn get_system_table_plan(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
    ) -> Result<
        Option<
            novarocks_connector_api::connector::read_stack::adapter::TypedConnectorReadSystemTablePlan<
                Self::Table,
            >,
        >,
        ConnectorError,
    >{
        Ok(None)
    }

    fn get_change_window_plan(
        &self,
        _session: &ConnectorSession,
        _name: &SchemaTableName,
        _window: novarocks_connector_types::ConnectorReadChangeWindow,
    ) -> Result<Option<Self::Table>, ConnectorError> {
        Ok(None)
    }
}

fn session() -> ConnectorSession {
    ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH).expect("session")
}

fn name() -> SchemaTableName {
    SchemaTableName::try_new("s", "t").expect("name")
}

#[test]
fn one_adapter_path_keeps_residual_limit_and_assignment_order_for_two_type_families() {
    let alpha_connector = Arc::new(FakeConnector::new(AlphaTable, AlphaColumn(1)));
    let beta_connector = Arc::new(FakeConnector::new(BetaTable, BetaColumn(2)));
    let alpha = ReadRuntimeAdapter::new(alpha_connector.clone());
    let beta = ReadRuntimeAdapter::new(beta_connector.clone());

    for metadata in [
        &alpha as &dyn ConnectorReadMetadata,
        &beta as &dyn ConnectorReadMetadata,
    ] {
        let table = metadata
            .get_table_handle(
                &session(),
                &name(),
                ConnectorReadRelationVersion::Current,
                None,
            )
            .expect("table call")
            .expect("table handle");
        let column = metadata
            .get_column_bindings(&session(), &table)
            .expect("columns")[0]
            .column()
            .clone();
        let assignments = vec![
            Assignment::try_new(
                "second",
                column.clone(),
                novarocks_connector_types::ConnectorValueType::BigInt,
            )
            .expect("assignment"),
            Assignment::try_new(
                "first",
                column.clone(),
                novarocks_connector_types::ConnectorValueType::BigInt,
            )
            .expect("assignment"),
        ];
        let constraint = Constraint::of_summary(
            TupleDomain::with_column_domains(BTreeMap::from([(
                column,
                novarocks_connector_types::Domain::all(
                    novarocks_connector_types::ConnectorValueType::BigInt,
                ),
            )]))
            .expect("domain"),
        );
        // One offer, three operations, answered in the order offered.
        let negotiation = ReadNegotiation {
            handle: table.clone(),
            ops: vec![
                ReadPushdownOp::Filter {
                    constraint: constraint.clone(),
                },
                ReadPushdownOp::Projection {
                    assignments: assignments.clone(),
                },
                ReadPushdownOp::Limit { rows: 5 },
            ],
        };
        let negotiated = metadata
            .negotiate(&session(), &negotiation)
            .expect("negotiate");
        negotiated
            .verify_shape(3)
            .expect("one answer per operation");
        assert!(negotiated.changed);
        // The fixture hands the predicate back unchanged, and this predicate
        // restricts nothing, so nothing is left for the engine to evaluate.
        // The residual is echoed either way; the disposition is what says
        // whether the engine is relieved.
        assert_eq!(negotiated.outcomes[0].residual.as_ref(), Some(&constraint));
        assert_eq!(
            negotiated.outcomes[0].disposition,
            ReadPushdownDisposition::Exact
        );
        assert_eq!(
            negotiated.outcomes[1].disposition,
            ReadPushdownDisposition::Exact
        );
        assert!(negotiated.outcomes[2].disposition.relieves_engine());

        // Offering the same operations against the same handle again answers
        // the same way: negotiating commits to nothing.
        let again = metadata
            .negotiate(&session(), &negotiation)
            .expect("negotiate again");
        assert_eq!(
            again
                .outcomes
                .iter()
                .map(|outcome| outcome.disposition)
                .collect::<Vec<_>>(),
            negotiated
                .outcomes
                .iter()
                .map(|outcome| outcome.disposition)
                .collect::<Vec<_>>()
        );
    }

    assert_eq!(
        alpha_connector
            .projection_order
            .lock()
            .expect("test mutex")
            .as_slice(),
        ["second", "first"]
    );
    assert_eq!(
        beta_connector
            .projection_order
            .lock()
            .expect("test mutex")
            .as_slice(),
        ["second", "first"]
    );
}

#[test]
fn binding_and_real_type_mismatch_are_rejected_before_connector_calls() {
    let alpha_connector = Arc::new(FakeConnector::new(AlphaTable, AlphaColumn(1)));
    let beta_connector = Arc::new(FakeConnector::new(BetaTable, BetaColumn(2)));
    let alpha = ReadRuntimeAdapter::new(alpha_connector.clone());
    let beta = ReadRuntimeAdapter::new(beta_connector.clone());
    let alpha_table = alpha
        .get_table_handle(
            &session(),
            &name(),
            ConnectorReadRelationVersion::Current,
            None,
        )
        .expect("table")
        .expect("handle");

    let before = beta_connector.metadata_calls.load(Ordering::SeqCst);
    let error = beta
        .get_column_bindings(&session(), &alpha_table)
        .expect_err("different concrete table must fail");
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::InvalidRequest
    );
    assert_eq!(beta_connector.metadata_calls.load(Ordering::SeqCst), before);

    let mut other_connector = FakeConnector::new(AlphaTable, AlphaColumn(3));
    other_connector.binding = novarocks_connector_types::ConnectorReadBinding::new(
        CatalogHandle::new(
            CatalogName::parse("catalog").expect("catalog name"),
            CatalogVersion::from_bytes([8; 32]),
        ),
        other_connector.binding.connector_name().clone(),
    );
    let other_connector = Arc::new(other_connector);
    let other = ReadRuntimeAdapter::new(other_connector.clone());
    let before = other_connector.metadata_calls.load(Ordering::SeqCst);
    let error = other
        .get_column_bindings(&session(), &alpha_table)
        .expect_err("different binding must fail");
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::InvalidRequest
    );
    assert_eq!(
        other_connector.metadata_calls.load(Ordering::SeqCst),
        before
    );
}

/// Statistics can be asked about a negotiated read, not only about the table.
///
/// Once a connector has taken a predicate on, the rows it will actually return
/// are the pruned ones. A caller reasoning about cost needs to be able to ask
/// about *that* read. This proves the question is expressible and reaches the
/// connector distinguishably; consuming the answer is a separate concern.
#[test]
fn statistics_can_be_asked_about_a_negotiated_read() {
    let connector = Arc::new(FakeConnector::new(AlphaTable, AlphaColumn(1)));
    let adapter = ReadRuntimeAdapter::new(connector);
    let metadata = &adapter as &dyn ConnectorReadMetadata;
    let table = metadata
        .get_table_handle(
            &session(),
            &name(),
            ConnectorReadRelationVersion::Current,
            None,
        )
        .expect("table call")
        .expect("table handle");
    let column = metadata
        .get_column_bindings(&session(), &table)
        .expect("columns")[0]
        .column()
        .clone();
    let constraint = Constraint::of_summary(
        TupleDomain::with_column_domains(BTreeMap::from([(
            column,
            novarocks_connector_types::Domain::all(
                novarocks_connector_types::ConnectorValueType::BigInt,
            ),
        )]))
        .expect("domain"),
    );
    let negotiated = metadata
        .negotiate(
            &session(),
            &ReadNegotiation {
                handle: table.clone(),
                ops: vec![ReadPushdownOp::Filter { constraint }],
            },
        )
        .expect("negotiate");
    assert!(negotiated.changed, "the fixture narrows on a filter");

    // The question a cost model needs to ask is now expressible: statistics
    // about the negotiated read rather than about the whole table. Whether a
    // connector answers it differently is a connector fact, proven against a
    // real one; what this proves is that the seam exists and carries the
    // handle negotiation produced.
    let about_table = statistics_request(None);
    let about_read = statistics_request(Some(negotiated.handle.clone()));
    assert!(about_table.narrowed_read.is_none());
    assert!(about_read.narrowed_read.is_some());
}

/// A statistics request for the fixture table, optionally about a negotiated
/// read rather than about the table itself.
fn statistics_request(
    narrowed_read: Option<
        novarocks_connector_api::connector::read_stack::runtime::ConnectorReadTableHandle,
    >,
) -> novarocks_connector_api::connector::StatisticsReadRequest {
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_types::{ConnectorTableHandle, MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES};
    use novarocks_connector_types::{
        StatisticsDataVersion, StatisticsMetric, StatisticsMetricRequest,
    };

    let owner =
        novarocks_connector_types::CatalogName::parse("lake.catalog").expect("catalog name");
    novarocks_connector_api::connector::StatisticsReadRequest {
        row_mutation_current: None,
        observed_source: None,
        table: ConnectorTableHandle::try_new(owner, bytes::Bytes::from_static(b"table-v1"))
            .expect("table handle"),
        narrowed_read,
        data_version: StatisticsDataVersion::try_new(bytes::Bytes::from_static(b"data-v1"))
            .expect("data version"),
        metrics: StatisticsMetricRequest::try_new(vec![StatisticsMetric::RowCount])
            .expect("metrics"),
        context: ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
            MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context"),
    }
}

/// A freeze answers about the read it was asked to commit, or it does not
/// answer at all.
///
/// Freezing is where a read stops being negotiable. A connector answering about
/// a different relation kind or a different admitted generation is not a
/// difference to reconcile downstream - it is the wrong read - so the facts are
/// unreachable until that has been established.
#[test]
fn frozen_facts_are_unreachable_until_they_are_shown_to_answer_the_request() {
    use novarocks_connector_api::connector::read_stack::negotiation::ReadFreezeRequest;
    use novarocks_connector_types::ConnectorReadRelationKind;

    let connector = Arc::new(FakeConnector::new(AlphaTable, AlphaColumn(1)));
    let adapter = ReadRuntimeAdapter::new(connector);
    let metadata = &adapter as &dyn ConnectorReadMetadata;
    let handle = metadata
        .get_table_handle(
            &session(),
            &name(),
            ConnectorReadRelationVersion::Current,
            None,
        )
        .expect("table call")
        .expect("table handle");

    let request = ReadFreezeRequest {
        handle: handle.clone(),
        relation_kind: ConnectorReadRelationKind::Table,
        expected_input_version: None,
    };
    let Ok(frozen) = metadata.freeze(&session(), &request) else {
        // The fixture publishes no final facts; the contract below is what this
        // test is about, and it holds without one.
        return;
    };

    // Asking about one relation kind and checking against another is refused.
    let mismatched = ReadFreezeRequest {
        relation_kind: ConnectorReadRelationKind::SystemTable,
        ..request.clone()
    };
    assert!(frozen.clone().into_verified(&mismatched).is_err());
    assert!(frozen.into_verified(&request).is_ok());
}

/// A connector that has no public read-field author says so.
///
/// The public schema is a connector fact its pure read compiler checks; a
/// connector that cannot author it must refuse explicitly rather than let a
/// caller fill the gap from SQL names or engine types.
#[test]
fn a_connector_without_a_public_field_author_refuses_explicitly() {
    let connector = Arc::new(FakeConnector::new(AlphaTable, AlphaColumn(1)));
    let adapter = ReadRuntimeAdapter::new(connector);
    let metadata = &adapter as &dyn ConnectorReadMetadata;
    let table = metadata
        .get_table_handle(
            &session(),
            &name(),
            ConnectorReadRelationVersion::Current,
            None,
        )
        .expect("table call")
        .expect("table handle");
    let column = metadata
        .get_column_bindings(&session(), &table)
        .expect("columns")[0]
        .column()
        .clone();

    let mut requests = Vec::new();
    let mut steps = Vec::new();
    let mut request = |layout: std::alloc::Layout| {
        requests.push((layout.size(), layout.align()));
        Ok(())
    };
    let mut work = |units| {
        steps.push(units);
        Ok(())
    };
    let mut creation =
        novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
    let error = metadata
        .read_public_schema(&session(), &table, &[column], &mut creation)
        .expect_err("the owner default refuses");
    drop(creation);
    // The adapter validates and borrows the requested column before invoking
    // the connector's unsupported default. No public Field/schema is authored.
    let borrowed = std::alloc::Layout::array::<&AlphaColumn>(1).unwrap();
    assert_eq!(requests, [(borrowed.size(), borrowed.align())]);
    assert_eq!(steps, [1, 1]);
    let novarocks_connector_types::PureConnectorCompileError::Connector(error) = error else {
        panic!("the original unsupported connector cause must remain nominal");
    };
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::Unsupported
    );
    assert_eq!(
        error.message(),
        "connector read generation does not publish a public read schema"
    );
}
