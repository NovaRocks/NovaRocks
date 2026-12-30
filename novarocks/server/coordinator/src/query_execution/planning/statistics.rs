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

//! Exercises statistics against the role's installed catalog and original CPU and I/O.
use crate::catalog_application::query_bindings::QueryTableBindingStore;
use novarocks_connector_types::StatisticsMetricRequest;
use novarocks_query::preparation::{
    bindings::{QueryTableBinding, QueryTableBindingAdmission},
    statistics::{project_binding_statistics_for_metrics_async, project_statistics_evidence_async},
    unified_statistics::UnifiedStatisticsResolver,
};
use novarocks_sql::planning::dml::DmlStatisticsEvidence;
use std::sync::Arc;
#[cfg(test)]
mod unified_tests {
    mod held_port_tests;

    use std::num::NonZeroU64;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use arrow::datatypes::DataType;
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorControlBinding, ConnectorControlPlanningPin, ConnectorExecutionDistribution,
        ConnectorMetadata, ConnectorRequestContext, ConnectorScan, ConnectorScanPlanning,
        ConnectorStatistics, ConnectorTableMetadata, ConnectorTableRequest, StatisticsReadRequest,
        StatisticsReader,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName,
        ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding,
        LocalConnectorBindingEpoch,
    };
    use novarocks_connector_types::{StatisticsDataVersion, StatisticsEvidence, StatisticsMetric};

    use super::*;

    fn temporal_columns() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
        use novarocks_catalog_types::schema::{ColumnDef, SqlType};
        use novarocks_scalar_types::{TemporalPrecision, TemporalType};
        let temporal = |name: &str, t: TemporalType| ColumnDef {
            name: name.into(),
            data_type: t.carrier(),
            logical_type: Some(SqlType::Temporal(t)),
            nullable: true,
            write_default: None,
        };
        vec![
            ColumnDef {
                name: "k".into(),
                data_type: DataType::Int64,
                logical_type: None,
                nullable: true,
                write_default: None,
            },
            ColumnDef {
                name: "d".into(),
                data_type: DataType::Date32,
                logical_type: Some(SqlType::Date),
                nullable: true,
                write_default: None,
            },
            temporal(
                "ts",
                TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
            ),
            temporal(
                "tz",
                TemporalType::TimestampWithTimeZone(TemporalPrecision::MICROSECONDS),
            ),
        ]
    }
    fn expected_read_metrics() -> Vec<StatisticsMetric> {
        use StatisticsMetric::*;
        let mut metrics = vec![RowCount];
        for name in ["k", "d", "ts", "tz"] {
            metrics.extend([
                NullCount {
                    column: name.into(),
                },
                Minimum {
                    column: name.into(),
                },
                Maximum {
                    column: name.into(),
                },
                AverageSize {
                    column: name.into(),
                },
                ThetaNdv {
                    column: name.into(),
                },
            ]);
        }
        metrics
    }
    fn local_binding(catalog: &str, namespace: &str, table: &str, seed: u64) -> QueryTableBinding {
        let mut allocator = novarocks_sql::binding::SqlTableBindingAllocator::try_new_for_test(
            NonZeroU64::new(seed).expect("non-zero fixture scope"),
        )
        .expect("binding allocator");
        let binding = allocator.allocate().expect("binding token");
        let resolved = novarocks_sql::planning::catalog::materialize_connector_read_table(
            novarocks_sql::planning::catalog::ConnectorReadTableFacts {
                catalog: catalog.to_string(),
                namespace: namespace.to_string(),
                table: table.to_string(),
                columns: temporal_columns(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                schema: Arc::new(arrow::datatypes::Schema::new(
                    temporal_columns()
                        .into_iter()
                        .map(|c| arrow::datatypes::Field::new(c.name, c.data_type, c.nullable))
                        .collect::<Vec<_>>(),
                )),
                binding,
                selector: novarocks_connector_types::ConnectorReadSelector::Current,
                planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
            },
        )
        .expect("local materialization")
        .into_resolved_table();
        QueryTableBinding::local(resolved, binding)
    }

    struct ContextObservingConnector {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        reads: AtomicUsize,
        requested_metrics: Mutex<Vec<Vec<StatisticsMetric>>>,
        async_reads: AtomicUsize,
        refusal: Mutex<Option<ConnectorError>>,
        return_evidence: bool,
    }

    impl ContextObservingConnector {
        fn unsupported() -> ConnectorError {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "statistics context fixture only supports statistics reads",
            )
        }
    }

    impl ConnectorMetadata for ContextObservingConnector {
        fn catalog_name(&self) -> &CatalogName {
            &self.descriptor.catalog_name
        }

        fn namespace_exists(
            &self,
            _request: novarocks_connector_api::connector::ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            Err(Self::unsupported())
        }

        fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            Err(Self::unsupported())
        }

        fn list_tables(
            &self,
            _request: novarocks_connector_api::connector::ConnectorListTablesRequest,
        ) -> Result<Vec<novarocks_connector_types::ConnectorTableIdentity>, ConnectorError>
        {
            Err(Self::unsupported())
        }

        fn load_table(
            &self,
            _request: ConnectorTableRequest,
            _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            Err(Self::unsupported().into())
        }
    }

    impl ConnectorScanPlanning for ContextObservingConnector {
        fn catalog_name(&self) -> &CatalogName {
            &self.descriptor.catalog_name
        }

        fn begin_scan(
            &self,
            _table: &ConnectorTableHandle,
            _request: novarocks_connector_api::connector::ConnectorBeginScanRequest,
        ) -> Result<ConnectorScan, ConnectorError> {
            Err(Self::unsupported())
        }

        fn plan_splits(
            &self,
            _scan: &ConnectorScanHandle,
            _request: novarocks_connector_api::connector::ConnectorSplitPlanningRequest,
        ) -> Result<novarocks_connector_api::connector::ConnectorSplitPlanningResult, ConnectorError>
        {
            Err(Self::unsupported())
        }
    }

    impl ConnectorExecutionDistribution for ContextObservingConnector {
        fn declaration(
            &self,
            _context: &ConnectorRequestContext,
        ) -> Result<LocalConnectorBinding, ConnectorError> {
            Err(Self::unsupported())
        }
    }

    impl StatisticsReader for ContextObservingConnector {
        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }

        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.incarnation
        }

        fn read_statistics(
            &self,
            request: StatisticsReadRequest,
        ) -> Result<StatisticsEvidence, ConnectorError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.requested_metrics
                .lock()
                .expect("statistics fixture metrics lock")
                .push(request.metrics.metrics().to_vec());
            if let Some(error) = self.refusal.lock().unwrap().as_ref() {
                return Err(error.clone());
            }
            if request.context.is_cancelled() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Cancelled,
                    "statistics fixture observed caller cancellation",
                ));
            }
            if Instant::now() >= request.context.deadline() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::DeadlineExceeded,
                    "statistics fixture observed caller deadline",
                ));
            }
            Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "statistics fixture expected cancellation or deadline",
            ))
        }

        fn read_statistics_async(
            &self,
            request: StatisticsReadRequest,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<StatisticsEvidence, ConnectorError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async move {
                self.async_reads.fetch_add(1, Ordering::SeqCst);
                self.reads.fetch_add(1, Ordering::SeqCst);
                self.requested_metrics
                    .lock()
                    .expect("statistics fixture metrics lock")
                    .push(request.metrics.metrics().to_vec());
                if let Some(error) = self.refusal.lock().unwrap().as_ref() {
                    return Err(error.clone());
                }
                if request.context.is_cancelled() {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Cancelled,
                        "statistics fixture observed caller cancellation",
                    ));
                }
                if Instant::now() >= request.context.deadline() {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::DeadlineExceeded,
                        "statistics fixture observed caller deadline",
                    ));
                }
                if self.return_evidence {
                    return StatisticsEvidence::try_new(
                        request.data_version,
                        novarocks_connector_types::StatisticsEvidenceRevision::new(
                            Bytes::from_static(b"revision-1"),
                        ),
                        novarocks_connector_types::StatisticsRowCoverage::AllVisibleRows,
                        Default::default(),
                    );
                }
                Err(ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "asynchronous statistics fixture has no evidence",
                ))
            })
        }
    }

    impl ConnectorStatistics for ContextObservingConnector {}

    fn connector_binding_with_statistics(
        connector: Arc<ContextObservingConnector>,
    ) -> QueryTableBinding {
        let metadata: Arc<dyn ConnectorMetadata> = connector.clone();
        let planning: Arc<dyn ConnectorScanPlanning> = connector.clone();
        let distribution: Arc<dyn ConnectorExecutionDistribution> = connector.clone();
        let statistics: Arc<dyn ConnectorStatistics> = connector.clone();
        let control = Arc::new(
            ConnectorControlBinding::try_new_with_statistics(
                connector.descriptor.clone(),
                connector.incarnation,
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                metadata,
                planning,
                distribution,
                None,
                Some(statistics),
            )
            .expect("statistics fixture control binding")
            .with_session_defaults(
                [(
                    "statistics_enabled",
                    novarocks_connector_api::connector::ConnectorSessionDefault::Public(
                        novarocks_connector_api::connector::ConnectorSessionDefaultValue::Boolean(
                            true,
                        ),
                    ),
                )]
                .into(),
            ),
        );
        let planning_pin = ConnectorControlPlanningPin::new(control, || {});
        let mut binding = local_binding("ice.main", "db", "orders", 73);
        binding.statistics_pin = Some(
            novarocks_query::preparation::bindings::ResolvedTableStatisticsPin {
                table: ConnectorTableHandle::try_new(
                    connector.descriptor.catalog_name.clone(),
                    Bytes::from_static(b"orders"),
                )
                .expect("table handle"),
                data_version: StatisticsDataVersion::new(Bytes::from_static(b"data-v1")),
            },
        );
        binding.admission = QueryTableBindingAdmission::Exact(planning_pin);
        binding
    }

    fn observing_connector() -> Arc<ContextObservingConnector> {
        Arc::new(ContextObservingConnector {
            descriptor: CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").expect("connector name"),
                catalog_name: CatalogName::parse("ice.main").expect("catalog name"),
            },
            incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
            reads: AtomicUsize::new(0),
            requested_metrics: Mutex::new(Vec::new()),
            async_reads: AtomicUsize::new(0),
            refusal: Mutex::new(None),
            return_evidence: false,
        })
    }

    fn request_context(deadline: Instant, cancelled: bool) -> ConnectorRequestContext {
        let stop = novarocks_resource_api::stop::StopSource::new();
        if cancelled {
            stop.request_stop();
        }
        ConnectorRequestContext::try_new(
            deadline,
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
    }

    #[tokio::test]
    async fn disabled_statistics_skip_both_connector_and_cached_evidence() {
        use novarocks_connector_api::connector::read_stack::{
            ConnectorSession, SessionPropertyValue,
        };

        let mut connector = observing_connector();
        Arc::get_mut(&mut connector).unwrap().return_evidence = true;
        let bindings = QueryTableBindingStore::try_new().unwrap();
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "orders",
            connector_binding_with_statistics(connector.clone()),
        );
        let resolver = UnifiedStatisticsResolver::default();
        let session = ConnectorSession::try_new(
            "query",
            "user",
            "UTC",
            "en_US",
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap();
        for (enabled, reads) in [(true, 1), (false, 1), (true, 2)] {
            let context = request_context(Instant::now() + Duration::from_secs(30), false)
                .with_statement_session(
                    session.clone(),
                    Arc::new(move |key, _| {
                        assert_eq!(key.catalog_name.as_str(), "ice.main");
                        if enabled {
                            Default::default()
                        } else {
                            [(
                                Arc::from("statistics_enabled"),
                                SessionPropertyValue::Boolean(false),
                            )]
                            .into()
                        }
                    }),
                );
            let observed = project_statistics_evidence_async(&resolver, &bindings, &context)
                .await
                .unwrap();
            if enabled {
                assert!(matches!(
                    observed.as_slice(),
                    [DmlStatisticsEvidence::Available { .. }]
                ));
            } else {
                assert!(matches!(
                    observed.as_slice(),
                    [DmlStatisticsEvidence::Missing { .. }]
                ));
            }
            assert_eq!(connector.reads.load(Ordering::SeqCst), reads);
        }
    }

    #[tokio::test]
    async fn freeze_projects_every_captured_binding_once() {
        let bindings = QueryTableBindingStore::try_new().expect("binding store");
        bindings.insert_strict_base_binding_for_test(
            "iceberg",
            "db",
            "orders",
            local_binding("iceberg", "db", "orders", 71),
        );
        bindings.insert_strict_base_binding_for_test(
            "iceberg",
            "db",
            "mv_target",
            local_binding("iceberg", "db", "mv_target", 72),
        );
        let captured = bindings.captured_bindings();
        let connector_context = crate::connector::connector_request_context(
            novarocks_resource_api::stop::StopSource::new().view(),
        )
        .expect("connector context");
        let evidence = project_statistics_evidence_async(
            &UnifiedStatisticsResolver::default(),
            &bindings,
            &connector_context,
        )
        .await
        .expect("statistics projection");

        assert_eq!(captured.len(), 2);
        assert_eq!(evidence.len(), 2);
        let captured_ids = captured
            .into_iter()
            .map(|(binding, _)| binding)
            .collect::<Vec<_>>();
        let evidence_ids = evidence
            .into_iter()
            .map(|entry| match entry {
                DmlStatisticsEvidence::Missing { binding, .. } => binding,
                other => panic!("local binding must project typed Missing, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert!(
            captured_ids
                .iter()
                .all(|binding| evidence_ids.contains(binding))
        );
    }

    #[tokio::test]
    async fn async_snapshot_keeps_captured_bindings_and_the_original_metric_request() {
        let connector = observing_connector();
        let bindings = QueryTableBindingStore::try_new().unwrap();
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "orders",
            connector_binding_with_statistics(connector.clone()),
        );
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "unavailable",
            local_binding("ice.main", "db", "unavailable", 74),
        );
        let captured = bindings.captured_bindings();
        let expected = StatisticsMetricRequest::try_new(expected_read_metrics()).unwrap();
        let context = request_context(Instant::now() + Duration::from_secs(60), false);
        let evidence = project_statistics_evidence_async(
            &UnifiedStatisticsResolver::default(),
            &bindings,
            &context,
        )
        .await
        .unwrap();
        assert_eq!(evidence.len(), captured.len());
        for (binding_id, _) in captured {
            assert!(evidence.iter().any(|fact| matches!(fact,
                DmlStatisticsEvidence::Missing { binding, .. } if *binding == binding_id)));
        }
        assert_eq!(connector.reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            connector.async_reads.load(Ordering::SeqCst),
            1,
            "the async snapshot must never use the synchronous statistics reader"
        );
        assert_eq!(
            connector.requested_metrics.lock().unwrap().as_slice(),
            [expected.metrics().to_vec()]
        );
    }

    #[tokio::test]
    async fn async_snapshot_preserves_the_actual_statistics_refusal_and_shared_cause() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        let connector = observing_connector();
        let original = ConnectorError::from_domain(
            ConnectorErrorKind::Cancelled,
            ConnectorError::new(
                ConnectorErrorKind::Cancelled,
                "original statistics reader stop",
            ),
        );
        *connector.refusal.lock().unwrap() = Some(original.clone());
        let bindings = QueryTableBindingStore::try_new().unwrap();
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "orders",
            connector_binding_with_statistics(connector.clone()),
        );
        let context = request_context(Instant::now() + Duration::from_secs(60), false);
        let error = project_statistics_evidence_async(
            &UnifiedStatisticsResolver::default(),
            &bindings,
            &context,
        )
        .await
        .unwrap_err();
        assert_eq!(error.error, original);
        assert_eq!(error.error.failure_fact(), original.failure_fact());
        let cause = std::error::Error::source(&error.error)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        let expected = std::error::Error::source(&original)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(cause, expected);
        assert_eq!(connector.async_reads.load(Ordering::SeqCst), 1);
        assert_eq!(connector.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn freeze_statistics_connector_read_observes_caller_cancellation() {
        let connector = observing_connector();
        let bindings = QueryTableBindingStore::try_new().expect("binding store");
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "orders",
            connector_binding_with_statistics(connector.clone()),
        );
        let context = request_context(Instant::now() + Duration::from_secs(60), true);

        let error = project_statistics_evidence_async(
            &UnifiedStatisticsResolver::default(),
            &bindings,
            &context,
        )
        .await
        .expect_err("caller cancellation must stop statistics freeze");

        assert!(
            error
                .to_string()
                .contains("statistics fixture observed caller cancellation")
        );
        use novarocks_failure_types::FailureProjection;
        assert_eq!(error.error.kind(), ConnectorErrorKind::Cancelled);
        assert_eq!(
            error.error.failure_fact(),
            ConnectorErrorKind::Cancelled.failure_fact()
        );
        assert!(std::error::Error::source(&error.error).is_none());
        assert_eq!(connector.reads.load(Ordering::SeqCst), 1);
        assert_eq!(connector.async_reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn freeze_statistics_connector_read_observes_caller_deadline() {
        let connector = observing_connector();
        let bindings = QueryTableBindingStore::try_new().expect("binding store");
        bindings.insert_strict_base_binding_for_test(
            "ice.main",
            "db",
            "orders",
            connector_binding_with_statistics(connector.clone()),
        );
        let context = request_context(Instant::now() - Duration::from_secs(1), false);

        let error = project_statistics_evidence_async(
            &UnifiedStatisticsResolver::default(),
            &bindings,
            &context,
        )
        .await
        .expect_err("caller deadline must stop statistics freeze");

        assert!(
            error
                .to_string()
                .contains("statistics fixture observed caller deadline")
        );
        use novarocks_failure_types::FailureProjection;
        assert_eq!(error.error.kind(), ConnectorErrorKind::DeadlineExceeded);
        assert_eq!(
            error.error.failure_fact(),
            ConnectorErrorKind::DeadlineExceeded.failure_fact()
        );
        assert!(std::error::Error::source(&error.error).is_none());
        assert_eq!(connector.reads.load(Ordering::SeqCst), 1);
        assert_eq!(connector.async_reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn per_need_projection_preserves_the_exact_metric_request() {
        let connector = observing_connector();
        let binding = connector_binding_with_statistics(connector.clone());
        let binding_id = novarocks_sql::planning::catalog::table_binding_id(&binding.resolved);
        let requested = vec![
            StatisticsMetric::RowCount,
            StatisticsMetric::ThetaNdv {
                column: Arc::from("k"),
            },
        ];
        let context = request_context(Instant::now() + Duration::from_secs(60), false);

        let evidence = project_binding_statistics_for_metrics_async(
            &UnifiedStatisticsResolver::default(),
            binding_id,
            "ice.main.db.orders",
            &temporal_columns(),
            &binding,
            &requested,
            &context,
        )
        .await
        .expect("ordinary connector statistics failure remains Missing");

        assert!(matches!(evidence, DmlStatisticsEvidence::Missing { .. }));
        assert_eq!(
            connector
                .requested_metrics
                .lock()
                .expect("statistics fixture metrics lock")
                .as_slice(),
            [requested]
        );
    }
}
