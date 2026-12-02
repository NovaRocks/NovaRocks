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

//! CREATE pure preparation suspended only at the existing named I/O gate.
use super::refresh_preparation::{
    async_facts::PreparationError,
    async_original::{MvCatalogCaptureInput, MvCatalogCaptureQuery, capture_catalog},
    io_gate::MvRefreshPreparationIo,
};
use crate::mv::domain::{
    application::{MvApplicationError, MvCreateStatement},
    iceberg_refresh::{
        IcebergMvCorePorts, IcebergMvCreatePlan, finish_mv_create_preparation,
        prepare_mv_create_properties, prepare_mv_create_shape,
    },
    staged_create::public_definition::PreparedMvPublicDefinition,
};
use novarocks_mv_application::{
    management::{PublicMvMutationKey, PublicMvMutationObligation},
    persistence::keyed_documents::{
        MvKeyedObservedCurrentDocuments, resolve_current_view_documents,
    },
};
use novarocks_spi::connector::{
    ConnectorControlPlanningPin, ConnectorCurrentView, ConnectorError, ConnectorErrorKind,
    ConnectorObjectKind, ConnectorOperationControl, ConnectorRequestContext,
    ConnectorTableMetadata, ConnectorTableResolution, ConnectorViewRequest,
};
use std::sync::Arc;

/// Original SQL, exact operation identity and already selected application
/// leaves. This reader can observe and check a target before any write begins.
pub(crate) struct MvCreatePreparationInput {
    pub(crate) operation: novarocks_spi::connector::ConnectorMutationOperationId,
    pub(crate) cancellation: novarocks_query_application::cancellation::QueryCancellationView,

    pub(crate) ports: IcebergMvCorePorts,
    pub(crate) planning: ConnectorControlPlanningPin,
    pub(crate) current_catalog: Option<String>,
    pub(crate) current_database: String,
    pub(crate) statement: MvCreateStatement,
    pub(crate) context: ConnectorRequestContext,
}

pub(crate) async fn prepare_create(
    input: MvCreatePreparationInput,
    io: &MvRefreshPreparationIo,
) -> Result<PreparedNamedCreate, MvApplicationError> {
    prepare_create_inner(input, io)
        .await
        .map_err(|error| error.0)
}
async fn prepare_create_inner(
    input: MvCreatePreparationInput,
    io: &MvRefreshPreparationIo,
) -> Result<PreparedNamedCreate, PreparationError> {
    input.context.original_operation_control().check_active()?;
    let target = input.statement.storage.target.clone();
    let lease = input.planning.clone();
    if lease.binding().descriptor().instance_id.as_str() != target.catalog {
        return Err("CREATE reader planning pin does not match its original target".into());
    }
    if lease.binding().descriptor().provider_id.as_str() != "iceberg" {
        return Err(
            "storage_engine='iceberg' requires current catalog to be an Iceberg catalog".into(),
        );
    }
    let names = NamedCreate::new(&lease, &target, input.operation);
    let entrance = input
        .ports
        .management_entrance()
        .map_err(PreparationError::user)?;
    let name = entrance
        .acquire_public_mv_mutation([PublicMvMutationKey::Name(names.view.clone())], async {
            let _ = input.cancellation.cancelled().await;
        })
        .await
        .map_err(name_error)?;
    let mut names_owned = vec![name];
    input.context.original_operation_control().check_active()?;
    let capabilities = io.view_capabilities(&lease, input.context.clone()).await?;
    if !capabilities.load {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Catalog does not support loading Iceberg views",
        )
        .into());
    }
    let existing = io
        .current_view(
            &lease,
            ConnectorViewRequest {
                view: names.view.clone(),
                context: input.context.clone(),
            },
        )
        .await?;
    let replacement = if let Some(existing) = existing {
        match existing.kind {
            ConnectorObjectKind::MaterializedView { .. } if input.statement.if_not_exists => {
                return Ok(PreparedNamedCreate::AlreadyExists {
                    _names: names_owned,
                });
            }
            ConnectorObjectKind::MaterializedView { .. } if input.statement.replace => {
                let catalog = lease.binding().catalog_handle()?.clone();
                names_owned.push(
                    entrance
                        .acquire_public_mv_mutation(
                            [PublicMvMutationKey::View {
                                catalog,
                                uuid: existing.version.uuid,
                            }],
                            async {
                                let _ = input.cancellation.cancelled().await;
                            },
                        )
                        .await
                        .map_err(name_error)?,
                );
                Some(observe_replace_target(&lease, existing, input.context.clone(), io).await?)
            }
            ConnectorObjectKind::MaterializedView { .. } => {
                let failure = novarocks_spi::connector::ConnectorMutationFailure::new(
                    novarocks_spi::connector::ConnectorMutationFailureKind::AlreadyExists,
                    format!(
                        "Materialized view '{}.{}.{}' already exists",
                        target.catalog, target.namespace, target.table
                    ),
                );
                let cause = novarocks_failure_contract::SharedFailureCause::new(failure);
                return Err(MvApplicationError::new(
                    crate::mv::domain::application::MvApplicationErrorKind::Engine,
                    cause.detail(),
                )
                .with_original_failure(cause)
                .into());
            }
            _ => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Existing object is not a Materialized View",
                )
                .into());
            }
        }
    } else {
        match io
            .metadata(
                &lease,
                input.context.clone(),
                &target.namespace,
                &target.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await
        {
            Ok(_) => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Existing table is not a Materialized View",
                )
                .into());
            }
            Err(error) if error.kind() == ConnectorErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        None
    };
    let supports_write = if replacement.is_some() {
        capabilities.commit
    } else {
        capabilities.create
    };
    if !supports_write || !capabilities.storage_table {
        return Err(ConnectorError::new(ConnectorErrorKind::Unsupported,
            "Catalog does not support creating Iceberg materialized views with a storage-table identifier").into());
    }
    let canonical = crate::mv::domain::analysis::canonicalize_iceberg_mv_select_query(
        &input.statement.select_query,
        input.current_catalog.as_deref(),
        &input.current_database,
    );
    // Keep the original raw-clause admission before any analysis lookup.
    crate::mv::domain::analysis::prepare_mv_select_for_catalog_provider(
        &canonical,
        input.current_catalog.as_deref(),
        &input.current_database,
    )?;
    let control = crate::query_execution::planning::sql_compile_control_from_connector_request(
        &input.context,
    );
    let captured = capture_catalog(
        MvCatalogCaptureInput {
            query: MvCatalogCaptureQuery::Query(Box::new(canonical.clone())),
            ports: input.ports.clone(),
            current_catalog: input.current_catalog.clone(),
            current_database: input.current_database.clone(),
            context: input.context.clone(),
            control: control.clone(),
            bindings: Arc::new(
                crate::catalog_application::query_bindings::QueryTableBindingStore::try_new()?,
            ),
            overlays: Vec::new(),
        },
        io,
    )
    .await?;
    let mut analysis =
        crate::mv::domain::analysis_adapter::analyze_mv_select_with_captured_catalog(
            input.current_catalog.as_deref(),
            &captured.catalog,
            &input.current_database,
            &canonical,
            input.ports.function_catalog().as_ref(),
            input.ports.sealed_functions().clone(),
            input.ports.constant_policy(),
            control.clone(),
        )?;
    let persistence = analysis
        .refresh_input
        .create_persistence_facts()
        .map_err(novarocks_sql::compiler::SqlCompileError::from)?;
    let public = Arc::new(
        names
            .prepare_definition(&lease, &input, &persistence, replacement.as_ref(), io)
            .await?,
    );
    let nested = captured.bindings.mv_nested_view_reads();
    use crate::mv::domain::persistence::source_bindings::{
        MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
    };
    let observed = observe_mv_view_binding(
        input.ports.storage_observation(),
        &persistence,
        &captured.bindings,
        false,
        input.context.clone(),
        MvViewBindingInput {
            target: MvViewBindingTarget {
                definition_digest: public.digest(),
                view_uuid: replacement
                    .as_ref()
                    .map(|replacement| replacement.public.version.uuid),
                reset_operation_id: replacement.as_ref().map(|_| input.operation.to_bytes()),
            },
            nested: &nested,
        },
    )?;
    analysis.resolved_refs = observed
        .document
        .occurrences
        .iter()
        .map(
            |item| crate::mv::domain::analysis::ResolvedTableRef::Iceberg {
                catalog: item.catalog_at_binding.clone(),
                namespace: item.namespace_at_binding.clone(),
                table: item.relation_at_binding.clone(),
            },
        )
        .collect();
    let mut shape = prepare_mv_create_shape(target, analysis)?;
    use novarocks_mv_application::{
        dependency::{MvDependencyObjectType, MvDependencyStorageEngine},
        persistence::codec::BindingDependency,
    };
    for (dependency, occurrence) in shape
        .resolved_dependencies
        .dependencies
        .iter_mut()
        .zip(&observed.document.occurrences)
    {
        if observed.document.dependencies.iter().any(|fact| {
            matches!(fact, BindingDependency::NestedMv { object_id, .. } if object_id == &occurrence.object_id)
        }) {
            dependency.upstream.object_type = MvDependencyObjectType::MaterializedView;
            dependency.upstream.storage_engine = MvDependencyStorageEngine::Iceberg;
        }
    }
    let property = prepare_mv_create_properties(&shape, &control)?;
    let storage = finish_mv_create_preparation(
        shape,
        &input.statement,
        property,
        persistence,
        observed.relations,
        observed.document,
        observed.schemas,
    )?;
    Ok(PreparedNamedCreate::Apply {
        storage,
        public,
        names: Arc::new(names_owned),
        replacement: replacement.map(Arc::new),
    })
}

fn name_error(
    error: novarocks_mv_application::management::ManagementAdmissionError,
) -> MvApplicationError {
    let cause = novarocks_failure_contract::SharedFailureCause::new(error);
    MvApplicationError::new(
        crate::mv::domain::application::MvApplicationErrorKind::Unavailable,
        cause.detail(),
    )
    .with_original_failure(cause)
}

async fn observe_replace_target(
    lease: &ConnectorControlPlanningPin,
    public: ConnectorCurrentView,
    context: ConnectorRequestContext,
    io: &MvRefreshPreparationIo,
) -> Result<ObservedMvReplacement, PreparationError> {
    use crate::catalog_application::query_catalog::relation::{
        NamedViewStorage, observe_public_view_storage,
    };
    let NamedViewStorage::Managed {
        original,
        documents,
    } = observe_public_view_storage(lease, &public, context, Some(io))
        .await
        .map_err(super::refresh_preparation::io_gate::document_error)?
    else {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Materialized view replacement requires exact NovaRocks-managed storage",
        )
        .into());
    };
    let current = resolve_current_view_documents(
        *documents,
        lease.binding().catalog_handle()?.clone(),
        &public,
    )
    .map_err(super::refresh_preparation::io_gate::document_error)?;
    Ok(ObservedMvReplacement {
        public,
        storage: *original,
        current,
    })
}

#[cfg(test)]
mod tests {
    use super::super::refresh_preparation::{
        async_original::MvRefreshPreparationOriginal, io_gate::MvRefreshPreparationServices,
        turn_custody::MvRefreshTurnCustody,
    };
    use super::*;
    use crate::query_execution::{
        internal_result_cpu::InternalResultCpuOwner, maintenance::io_admission::MetadataIoAdmission,
    };
    use crate::wake::StatusIntakeWake;
    use novarocks_query_application::{
        cancellation::QueryCancellationView, cpu::QueryBlockingExecutorConfig,
    };
    use novarocks_state_store_api::{
        StateStoreExecutionContext, StateStoreExecutionFailure, StateStoreExecutionRequests,
        StateStoreReadExecution,
    };
    use novarocks_workload_control::{
        ControlStorageConfig, ResultCapacityConfig, WorkClass, WorkRequest, WorkloadConfig,
        WorkloadControl,
        joint_admission::{JointProgress, ResponsibilityConfig},
    };
    use std::{
        num::NonZeroUsize,
        task::Poll,
        time::{Duration, Instant},
    };

    struct NoRepositoryIo;
    impl StateStoreReadExecution for NoRepositoryIo {
        fn read_transaction_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("cancelled CREATE must not request repository I/O")
        }
    }
    impl StateStoreExecutionRequests for NoRepositoryIo {
        fn write_operation_context(
            &self,
        ) -> Result<StateStoreExecutionContext, StateStoreExecutionFailure> {
            panic!("pure CREATE preparation must not request a repository write")
        }
    }
    #[derive(Default)]
    struct Wake(futures::task::AtomicWaker);
    impl std::fmt::Debug for Wake {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CreateWake")
        }
    }
    impl StatusIntakeWake for Wake {
        fn wake(&self) {
            self.0.wake();
        }
    }

    async fn with_driver<F: std::future::Future>(
        control: &WorkloadControl,
        driver: &mut novarocks_workload_control::joint_admission::JointProgressDriver,
        future: F,
    ) -> F::Output {
        // Same event-driven responsibility owner used by the existing Current
        // and domain CPU components. A later QB admission changes this revision
        // even when it has not yet installed a consumer waker.
        tokio::pin!(future);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match driver.step() {
                    JointProgress::More => tokio::task::yield_now().await,
                    JointProgress::Idle(revision) => tokio::select! {
                        biased;
                        result = &mut future => return result,
                        _ = control.wait_progress(revision) => {},
                    },
                }
            }
        })
        .await
        .expect("original CREATE CPU/component watchdog")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_create_keeps_the_original_typed_result_until_the_real_cpu_footer() {
        use novarocks_failure_contract::{FailureClass, FailureProjection};
        let mut control = WorkloadControl::try_new_counted(WorkloadConfig {
            root_limit: 8,
            business_limit: 8,
            query_concurrency_limit: 8,
            scope_records_limit: 8,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let (_, mut driver) = control
            .configure_responsibility(ResponsibilityConfig {
                work_per_turn: NonZeroUsize::new(7).unwrap(),
            })
            .unwrap();
        control
            .configure_control_storage(ControlStorageConfig::new(8, &[]))
            .unwrap();
        control
            .configure_result_capacity(ResultCapacityConfig::V1)
            .unwrap();
        let mut cpu = InternalResultCpuOwner::try_new(
            QueryBlockingExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
            &mut control,
        )
        .unwrap();
        control.mark_ready().unwrap();
        let root = control
            .root_admission()
            .try_begin_root(WorkRequest::new(WorkClass::Management))
            .unwrap();
        let scope = root.owner.scope();
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        with_driver(
            &control,
            &mut driver,
            std::future::poll_fn(|cx| {
                if io.poll_progress(&root.owner, cx).unwrap() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await;
        let capacity = io.root_capacity().unwrap();
        let window = capacity.try_window_alias().unwrap();
        let stop = novarocks_spi::connector::ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            4096,
            64 * 1024,
        )
        .unwrap()
        .with_io_admission(io.clone());
        let original = io.original_result_scope(&context).unwrap();
        let wake = Arc::new(Wake::default());
        let cancellation = QueryCancellationView::governed(scope.cancellation().unwrap(), None);
        let gate = Arc::new(MvRefreshPreparationIo::new(
            MvRefreshPreparationServices {
                cpu: cpu.runtime(),
                scope: scope.clone(),
                window: window.clone(),
                cancellation: cancellation.clone(),
                runtime: tokio::runtime::Handle::current(),
                wake: wake.clone(),
                requests: Arc::new(NoRepositoryIo),
            },
            original,
        ));
        let (_product, repository) = crate::mv::domain::test_admission::keyed_product().await;
        let entrance = crate::mv::domain::test_admission::management_entrance();
        let readiness = Arc::new(crate::mv::domain::readiness::MvReadinessPort::from_product(
            novarocks_mv_application::readiness::MvKeyedReadinessService::new(
                repository,
                Arc::default(),
            ),
            tokio::runtime::Handle::current(),
            entrance.clone(),
        ));
        let host = Arc::new(novarocks_catalog_application::ConnectorControlHost::new());
        let ports = {
            let trc_catalog =
                Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service());
            let trc_controls = host.clone();
            let trc_system_relations = std::sync::Arc::new(
                novarocks_query_application::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed declaration fixture"),
            );
            IcebergMvCorePorts::new_with_management_entrance(
                Arc::new(novarocks_sql::compiler::build_builtin_engine_function_catalog().unwrap()),
                trc_catalog.clone(),
                None,
                trc_controls.clone(),
                host,
                readiness,
                Arc::new(novarocks_spi::connector::UnavailableMvStorageObservationPort),
                entrance,
                crate::application::test_constant_policy(),
                Arc::new(novarocks_query_application::view::QueryViewService::new()),
                trc_system_relations,
                novarocks_functions::testkit::shared_installed_builtin_owner_catalogue(),
            )
        };
        let sql = "SELECT 1 AS id FROM ice.db.orders";
        let planning = ConnectorControlPlanningPin::new(
            Arc::new(
                novarocks_catalog_application::test_support::test_control_binding_for(
                    novarocks_spi::connector::ConnectorInstanceId::parse("ice").unwrap(),
                    8,
                ),
            ),
            || {},
        );
        let owner = novarocks_spi::connector::ConnectorProviderBindingKey {
            instance_id: planning.binding().descriptor().instance_id.clone(),
            incarnation: planning.binding().incarnation(),
        };
        let statement = MvCreateStatement {
            if_not_exists: false,
            replace: false,
            comment: None,
            refresh: Default::default(),
            select_sql: sql.into(),
            select_query: crate::mv::domain::refresh::definition::read_stored_mv_query(
                sql,
                &novarocks_types::naming::TableIdentity {
                    catalog: "ice".into(),
                    namespace: "db".into(),
                    table: "mv".into(),
                },
            )
            .unwrap(),
            storage: crate::mv::domain::application::MvCreateStorage {
                target: crate::mv::domain::refresh::target::IcebergMvTarget {
                    catalog: "ice".into(),
                    namespace: "db".into(),
                    table: "mv".into(),
                },
                binding: owner,
                properties: Arc::from([]),
            },
            primary_key: None,
        };
        let source = MvRefreshPreparationOriginal::for_create(
            MvCreatePreparationInput {
                operation: novarocks_spi::connector::ConnectorMutationOperationId::from_bytes(
                    *uuid::Uuid::now_v7().as_bytes(),
                ),
                cancellation: cancellation.clone(),
                ports,
                planning,
                current_catalog: Some("ice".into()),
                current_database: "db".into(),
                statement,
                context,
            },
            gate.clone(),
        );
        let mut turn = MvRefreshTurnCustody::new(
            gate.clone(),
            cpu.runtime(),
            scope.clone(),
            window.clone(),
            cancellation,
            tokio::runtime::Handle::current(),
            wake.clone(),
        );
        assert!(turn.install_preparation(source.clone()).is_ok());
        // Stop only after the original input/reader and its strong owner exist.
        stop.request_stop();
        with_driver(
            &control,
            &mut driver,
            std::future::poll_fn(|cx| {
                wake.0.register(cx.waker());
                turn.poll_ready(cx)
            }),
        )
        .await
        .unwrap();
        assert!(turn.local_health_failure().is_none());
        let mut result = None;
        assert!(turn.preparation_original().take_result_in(&mut result));
        let Err(error) = result.as_ref().unwrap() else {
            panic!("stopped input cannot produce a plan");
        };
        let cause = error.original_failure().unwrap();
        assert_eq!(cause.failure_fact().class(), FailureClass::Control);
        assert_eq!(
            cause
                .downcast_ref::<novarocks_spi::connector::ConnectorError>()
                .unwrap()
                .kind(),
            ConnectorErrorKind::Cancelled
        );
        assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
        with_driver(
            &control,
            &mut driver,
            std::future::poll_fn(|cx| turn.poll_closed(cx)),
        )
        .await
        .unwrap();
        assert!(!source.foreign_exit_unproven());
        // The receiving keeps the same result independently of Source retirement.
        let retained = cause.clone();
        drop(turn);
        drop(source);
        drop(gate);
        drop(result);
        assert_eq!(retained.failure_fact().class(), FailureClass::Control);
        let _ = with_driver(
            &control,
            &mut driver,
            std::future::poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)),
        )
        .await
        .unwrap();
        drop(window);
        drop(capacity);
        drop(io);
        drop(scope);
        root.owner.complete();
        root.business.release();
        drop(driver);
        drop(control);
        cpu.shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}

struct NamedCreate {
    view: novarocks_spi::connector::ConnectorViewIdentity,
    storage: novarocks_spi::connector::ConnectorStorageTableIdentifier,
}

impl NamedCreate {
    fn new(
        planning: &ConnectorControlPlanningPin,
        target: &crate::mv::domain::refresh::target::IcebergMvTarget,
        operation: novarocks_spi::connector::ConnectorMutationOperationId,
    ) -> Self {
        use novarocks_spi::connector::{
            ConnectorStorageTableIdentifier, ConnectorViewIdentity,
            document_storage::mv_storage_table_name,
        };
        let namespace: Arc<str> = target.namespace.as_str().into();
        Self {
            view: ConnectorViewIdentity {
                instance_id: planning.binding().descriptor().instance_id.clone(),
                namespace: namespace.clone(),
                view: target.table.as_str().into(),
            },
            storage: ConnectorStorageTableIdentifier {
                namespace: vec![namespace].into(),
                name: mv_storage_table_name(operation).into(),
                catalog: None,
            },
        }
    }

    async fn prepare_definition(
        self,
        planning: &ConnectorControlPlanningPin,
        input: &MvCreatePreparationInput,
        persistence: &novarocks_sql::planning::mv::SqlMvCreatePersistenceFacts,
        replacement: Option<&ObservedMvReplacement>,
        io: &MvRefreshPreparationIo,
    ) -> Result<PreparedMvPublicDefinition, ConnectorError> {
        use novarocks_spi::connector::{
            ConnectorViewColumn, ConnectorViewDefinition, ConnectorViewDialect,
        };
        let definition = ConnectorViewDefinition {
            dialect: ConnectorViewDialect::Trino,
            raw_sql: input.statement.select_sql.as_str().into(),
            default_catalog: input.current_catalog.as_deref().map(Arc::from),
            default_namespace: input.current_database.as_str().into(),
            columns: persistence
                .outputs()
                .iter()
                .map(|output| ConnectorViewColumn {
                    name: output.name().into(),
                    value_type: output.function_value_type().clone(),
                })
                .collect::<Vec<_>>()
                .into(),
        };
        let comment = input.statement.comment.as_deref().map(Arc::from);
        if let Some(replacement) = replacement {
            return PreparedMvPublicDefinition::replace(
                planning,
                &replacement.public,
                definition,
                comment,
                input.context.clone(),
                io,
            )
            .await;
        }
        PreparedMvPublicDefinition::create(
            planning,
            self.view,
            self.storage,
            definition,
            comment,
            &input.context,
        )
    }
}

pub(crate) enum PreparedNamedCreate {
    Apply {
        storage: Arc<IcebergMvCreatePlan>,
        public: Arc<PreparedMvPublicDefinition>,
        names: Arc<Vec<PublicMvMutationObligation>>,
        replacement: Option<Arc<ObservedMvReplacement>>,
    },
    AlreadyExists {
        _names: Vec<PublicMvMutationObligation>,
    },
}

pub(crate) struct ObservedMvReplacement {
    pub(crate) public: ConnectorCurrentView,
    pub(crate) storage: ConnectorTableMetadata,
    pub(crate) current: MvKeyedObservedCurrentDocuments,
}
