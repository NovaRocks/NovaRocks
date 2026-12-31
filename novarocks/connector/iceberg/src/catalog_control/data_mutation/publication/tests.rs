// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

mod registration;

use super::*;
use crate::catalog_control::data_mutation::tests::{
    exact_connector_with_empty_table, table_context, write_external_parquet,
};
use crate::commit::model::ArtifactKind;
use novarocks_connector_api::connector::ConnectorMetadata;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Capture only actual mutation sends. In the lost-reply case the inner
/// catalog really applies the request before its response is discarded.
fn observe_mutation(
    base: &Arc<IcebergMetadata>,
    reject: bool,
) -> (Arc<IcebergMetadata>, Arc<AtomicUsize>) {
    use crate::catalog::admission_test_support::{
        all_admitted_recording_with_lost_reply,
        all_admitted_recording_with_snapshot_trace_and_send_fault,
    };
    let sends = Arc::new(AtomicUsize::new(0));
    let recorded = Arc::clone(&sends);
    let record = Arc::new(
        move |_: &[crate::iceberg::TableRequirement], _: &[TableUpdate]| {
            recorded.fetch_add(1, Ordering::SeqCst);
        },
    );
    let inner = Arc::clone(base.runtime().novarocks_catalog());
    let catalog = if reject {
        all_admitted_recording_with_snapshot_trace_and_send_fault(
            inner,
            record,
            Arc::default(),
            Arc::new(Mutex::new(Some(
                crate::iceberg::ErrorKind::CatalogCommitConflicts,
            ))),
        )
    } else {
        all_admitted_recording_with_lost_reply(inner, record)
    };
    let connector = Arc::new(IcebergMetadata::new(
        base.descriptor().clone(),
        base.incarnation(),
        Arc::new(IcebergMetadataContext::with_catalog_for_test(
            base.runtime().control_state().clone(),
            base.runtime().resources().clone(),
            catalog,
        )),
    ));
    (connector, sends)
}

#[derive(Clone, Copy)]
enum Behavior {
    Commit,
    PanicAfterIssue,
    Capacity(usize),
}

struct ControlledPublisher {
    base: StagingBase,
    template: MutationRecoveryTemplate,
    journal: PublicationJournal<DataPublication>,
    calls: Arc<AtomicUsize>,
    checked: Arc<Mutex<Option<ExternalMutationEvidence>>>,
    behavior: Behavior,
}

#[async_trait]
impl Publisher for ControlledPublisher {
    async fn load_target(
        &self,
        attempt: &IcebergCommitAttempt,
    ) -> crate::iceberg::Result<StagingBase> {
        attempt.check_active()?;
        let StagingBase::Existing {
            metadata,
            metadata_location,
        } = &self.base
        else {
            unreachable!("data mutation test base")
        };
        Ok(StagingBase::Existing {
            metadata: metadata.clone(),
            metadata_location: metadata_location.clone(),
        })
    }
    fn preflight_recovery(
        &self,
        request: &FrozenRequest,
        _: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<()> {
        let evidence = self.template.evidence().map_err(format_error)?;
        let receipt = self.template.publication_receipt().map_err(format_error)?;
        *self.checked.lock().unwrap() = Some(evidence.clone());
        self.journal.record(evidence, receipt, request)
    }
    async fn send_once(&self, request: FrozenRequest) -> CatalogOutcome<CommitProof> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.behavior {
            Behavior::Commit | Behavior::Capacity(_) => CatalogOutcome::committed(
                CommitProof::applied(request.ref_snapshot_after(request.target_ref())),
                ExternalMutationEffect::Applied,
            ),
            Behavior::PanicAfterIssue => panic!("injected data mutation bridge after issue"),
        }
    }
}

fn exercise_truncate(behavior: Behavior) {
    let (_executor, _warehouse, connector) = exact_connector_with_empty_table();
    let source = tempfile::tempdir().unwrap();
    let parquet = write_external_parquet(source.path(), vec![1, 2, 3]);
    let before = std::fs::read(&parquet).unwrap();
    let adapter = IcebergDataMutationAdapter::try_new(connector.clone()).unwrap();
    let metadata = connector
        .load_table(
            novarocks_connector_api::connector::ConnectorTableRequest {
                table: novarocks_connector_types::ConnectorTableIdentity {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                context: table_context(),
            },
            &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            ),
        )
        .unwrap();
    let plan = adapter
        .plan_mutation(
            ConnectorDataMutationPlanningRequest::try_new(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                adapter.binding_key().clone(),
                ConnectorDataMutationOperation::truncate_main(metadata.table),
                table_context(),
            )
            .unwrap(),
        )
        .unwrap();
    let private = plan.frozen::<PlannedIcebergMutation>().unwrap();
    let (payload, _) = private.truncate_parts().unwrap();
    let template = MutationRecoveryTemplate::new(
        adapter.descriptor.clone(),
        adapter.key.clone(),
        plan.facts().clone(),
        payload.into(),
    );
    let marker = template.marker();
    let runtime = connector.runtime();
    let table = runtime
        .load_table_for_request("db", "t", &table_context())
        .unwrap()
        .into_table();
    let base = StagingBase::Existing {
        metadata: table.metadata().clone(),
        metadata_location: table.metadata_location().unwrap().into(),
    };
    let operation = IcebergCommitOperation::new(
        OperationToken::from_mutation(plan.facts().operation_id()),
        table.metadata().location(),
        runtime.resources().planning_binding().clone(),
        table_context(),
        runtime.resources().catalog_runtime().clone(),
        OperationLimits::default(),
    )
    .unwrap();
    if let Behavior::Capacity(count) = behavior {
        // Unselected allocations remain owned, including outputs that were never opened.
        let allocation = operation.begin_attempt().unwrap();
        for _ in 0..count {
            allocation.allocate(ArtifactKind::Manifest).unwrap();
        }
    }
    let journal = PublicationJournal::new(operation.token());
    let calls = Arc::new(AtomicUsize::new(0));
    let checked = Arc::new(Mutex::new(None));
    let publisher = journal.observe(Arc::new(ControlledPublisher {
        base,
        template,
        journal: journal.clone(),
        calls: calls.clone(),
        checked: checked.clone(),
        behavior,
    }));
    let intent = freeze_intent(table.identifier().clone(), private, &operation, &marker).unwrap();
    assert!(matches!(intent.protocol(), CommitProtocol::Truncate));
    assert_eq!(intent.start(), None);
    assert!(intent.dependencies().is_empty());
    let policy = RetryPolicy::from_properties(&HashMap::from([
        ("commit.retry.num-retries".into(), "1".into()),
        ("commit.retry.min-wait-ms".into(), "0".into()),
        ("commit.retry.max-wait-ms".into(), "0".into()),
    ]))
    .unwrap();
    let preparer = crate::commit::filter_delete::FilterDeletePreparer::always_true();
    let running = operation.clone();
    let result = operation.runtime().block_on(async move {
        attempt::run(
            &running,
            &intent,
            &PreparedChange::default(),
            &[&preparer],
            &publisher,
            policy,
        )
        .await
    });
    let backend = RegisteredIcebergDataMutationBackend::new(connector.clone());
    let outcome = backend
        .project_bridge(&operation, &journal, result)
        .unwrap();
    assert_eq!(std::fs::read(&parquet).unwrap(), before);
    assert!(
        operation
            .artifacts()
            .unwrap()
            .iter()
            .all(|record| !matches!(
                record.origin,
                crate::commit::model::ArtifactOrigin::Received { .. }
            ) && record.object.path() != format!("file://{}", parquet.display()))
    );
    match behavior {
        Behavior::PanicAfterIssue => {
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let ExternalMutationOutcome::CommitUnknown { evidence, .. } = outcome else {
                panic!("issued mutation lost its unknown verdict")
            };
            assert!(evidence.connector_payload().is_empty());
            let (owner, entry) = PublicationJournal::<DataPublication>::from_evidence(&evidence)
                .unwrap()
                .unwrap();
            assert_eq!(
                owner
                    .entry_applied_facts(entry)
                    .unwrap()
                    .receipt
                    .operation_id(),
                plan.facts().operation_id()
            );
            let records = operation.artifacts().unwrap();
            assert!(!records.is_empty());
            for record in records {
                assert!(
                    std::path::Path::new(record.object.path().strip_prefix("file://").unwrap())
                        .exists()
                );
            }
            assert_eq!(evidence, checked.lock().unwrap().clone().unwrap());
            let before = operation.recovery_artifacts();
            let secondary = project_recovery_bridge(
                &operation,
                &journal,
                Err("injected second bridge failure".into()),
            );
            let ExternalMutationOutcome::CommitUnknown {
                evidence: secondary,
                ..
            } = secondary
            else {
                panic!("secondary bridge lost its exact issued carrier")
            };
            assert_eq!(secondary, evidence);
            assert_eq!(operation.recovery_artifacts(), before);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        Behavior::Commit => {
            let ExternalMutationOutcome::KnownCommitted {
                receipt,
                finalization: ExternalMutationFinalization::Complete,
                ..
            } = outcome
            else {
                panic!("controlled mutation lost its commit proof")
            };
            let first = backend
                .project_bridge(
                    &operation,
                    &journal,
                    Err("injected first post-proof bridge failure".into()),
                )
                .unwrap();
            let second = project_recovery_bridge(
                &operation,
                &journal,
                Err("injected second recovery bridge failure".into()),
            );
            for outcome in [first, second] {
                let ExternalMutationOutcome::KnownCommitted {
                    receipt: preserved,
                    finalization: ExternalMutationFinalization::Failed(_),
                    ..
                } = outcome
                else {
                    panic!("post-proof bridge failure downgraded a proven commit")
                };
                assert_eq!(preserved, receipt);
            }
            for record in operation.recovery_artifacts() {
                assert!(
                    std::path::Path::new(record.object.path().trim_start_matches("file://"))
                        .exists()
                );
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        Behavior::Capacity(_) => {
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(
                matches!(
                    outcome,
                    ExternalMutationOutcome::KnownCommitted {
                        finalization: ExternalMutationFinalization::Complete,
                        ..
                    }
                ),
                "{outcome:?}"
            );
            let evidence = checked.lock().unwrap().clone().unwrap();
            assert!(evidence.connector_payload().is_empty());
            assert!(operation.artifacts().unwrap().is_empty());
        }
    }
}

#[test]
fn mutation_large_owned_ledger_releases_unselected_artifacts_after_commit() {
    exercise_truncate(Behavior::Capacity(1200));
}

#[test]
fn mutation_secondary_recovery_bridge_keeps_exact_unknown_or_committed_outcome() {
    exercise_truncate(Behavior::PanicAfterIssue);
    exercise_truncate(Behavior::Commit);
}

mod delete;
