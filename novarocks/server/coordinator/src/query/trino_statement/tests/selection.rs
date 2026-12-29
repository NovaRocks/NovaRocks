// SPDX-License-Identifier: Apache-2.0

//! Observe real selection calls around the private prepared-statement and
//! original-session boundaries. Configuration is only touched at submission.

use super::*;
use novarocks_query::query_control::{
    ClientQueryCancellation, ClientQueryFailure, ManagementCancellationCut,
    ManagementCancellationRequest,
};
use novarocks_query_admission::{
    AdmissionError, ConfigurationManager, ExpansionFailure, GroupSettings, QueryAdmission,
    ResourceGroupPath, SchedulingPolicy, SelectedGroup, SelectionCriteria,
};
use novarocks_resource_group_types::QueryType;
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Selections {
    calls: Mutex<Vec<(String, Option<QueryType>)>>,
    configured: Arc<Mutex<Vec<usize>>>,
    cancel: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Selections {
    pub(super) fn install(service: &mut CoordinatorQueryService) -> Arc<Self> {
        let manager = Arc::new(Self::default());
        let admission = QueryAdmission::with_manager(manager.clone(), std::task::Waker::wake);
        admission.open();
        service.set_test_admission(admission);
        manager
    }

    pub(super) fn take_calls(&self) -> Vec<(String, Option<QueryType>)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    pub(super) fn configured(&self) -> Vec<usize> {
        self.configured.lock().unwrap().clone()
    }
}

#[derive(Clone)]
struct Selection {
    segments: Arc<[String]>,
    depth: usize,
    configured: Arc<Mutex<Vec<usize>>>,
}

impl ConfigurationManager for Selections {
    fn select(
        &self,
        criteria: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
        assert_eq!((criteria.user, criteria.original_user), ("alice", "alice"));
        let text = criteria.query_text;
        self.calls
            .lock()
            .unwrap()
            .push((text.into(), criteria.query_type));
        if let Some(cancel) = self.cancel.lock().unwrap().take() {
            cancel();
        }
        if text.contains("no-match") {
            return Ok(None);
        }
        if text.contains("missing-capture") {
            return Err(ExpansionFailure::MissingCapture);
        }
        if text.contains("empty-segment") {
            return Err(ExpansionFailure::EmptySegment);
        }
        let (root, leaf) = if text.contains("private-marker") {
            ("private-marker", text)
        } else {
            ("root", criteria.user)
        };
        Ok(Some(Box::new(Selection {
            segments: vec![root.to_owned(), leaf.to_owned()].into(),
            depth: 2,
            configured: self.configured.clone(),
        })))
    }
}
impl SelectedGroup for Selection {
    fn path(&self) -> ResourceGroupPath {
        ResourceGroupPath::new(self.segments.clone(), self.depth)
    }

    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        (self.depth == 2).then(|| {
            Box::new(Self {
                depth: 1,
                ..self.clone()
            }) as Box<dyn SelectedGroup>
        })
    }

    fn configure(&self) -> Result<GroupSettings, AdmissionError> {
        self.configured.lock().unwrap().push(self.depth);
        Ok(GroupSettings {
            hard_concurrency_limit: 1,
            max_queued: Some(1),
            soft_concurrency_limit: None,
            scheduling_weight: None,
            quotas: Default::default(),
            soft_memory_limit: Default::default(),
            jmx_export: false,
            scheduling_policy: Some(if self.depth == 2 && self.segments[0] == "private-marker" {
                SchedulingPolicy::Fair
            } else {
                SchedulingPolicy::QueryPriority
            }),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selection_precedes_invalid_properties_and_never_replaces_an_earlier_cancellation() {
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = Selections::install(&mut service);
            let control = service.query_control();
            for (marker, failure) in [
                ("no-match", Some(AdmissionError::NoMatchingGroup)),
                (
                    "missing-capture",
                    Some(AdmissionError::Expansion(ExpansionFailure::MissingCapture)),
                ),
                (
                    "empty-segment",
                    Some(AdmissionError::Expansion(ExpansionFailure::EmptySegment)),
                ),
                ("selected", None),
            ] {
                for cancel in [false, true] {
                    if failure.is_none() && !cancel {
                        continue;
                    }
                    let (registration, session) = claimed_session(
                        &service,
                        request(control, "alice"),
                        Arc::new(TestPolicy::default()),
                    );
                    if cancel {
                        let checked = control
                            .authorize_query_cancellation(
                                session.access(),
                                registration.id().as_str(),
                                ManagementCancellationRequest::Cancel {
                                    user: "alice".into(),
                                },
                                ClientQueryTime::now(),
                            )
                            .await
                            .unwrap();
                        let control = control.clone();
                        *manager.cancel.lock().unwrap() = Some(Box::new(move || {
                            let receipt = control
                                .cancel_authorized_query(checked, ClientQueryTime::now())
                                .unwrap()
                                .unwrap();
                            assert_eq!(receipt.cut(), ManagementCancellationCut::Claimed);
                        }));
                    }
                    let sql = format!("/* {marker} */ WITH SESSION query_priority = NULL SELECT 1");
                    let error = finish_rejected_statement(session.execute_statement(&sql).await);
                    assert_eq!(manager.take_calls(), [(sql, Some(QueryType::Select))]);
                    assert!(manager.configured().is_empty());
                    assert!(registration.admission().is_none());
                    assert_eq!(
                        service.statement_service().admission.snapshot(),
                        Default::default()
                    );
                    let conclusion = if cancel {
                        let Some(ClientQueryCancellation::Management(receipt)) =
                            control.client_query_cancellation(&registration)
                        else {
                            panic!("the original cancellation must survive late selection")
                        };
                        ClientQueryConclusion::ManagementCancellation(receipt)
                    } else {
                        let expected = failure.as_ref().unwrap();
                        assert_eq!(
                            error
                                .failure_cause()
                                .unwrap()
                                .downcast_ref::<AdmissionError>(),
                            Some(expected)
                        );
                        // Selection fails outside the SQL text. Only located
                        // errors retain a diagnostic statement source.
                        assert!(error.user_error().unwrap().location().is_none());
                        assert!(error.trino_statement_source().is_none());
                        let (code, name, error_type) =
                            if *expected == AdmissionError::NoMatchingGroup {
                                (31, "QUERY_REJECTED", "USER_ERROR")
                            } else {
                                (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR")
                            };
                        ClientQueryConclusion::Failed(ClientQueryFailure {
                            code,
                            name,
                            error_type,
                        })
                    };
                    session.close();
                    let proposal = if cancel {
                        ClientQueryConclusion::Finished
                    } else {
                        conclusion.clone()
                    };
                    assert_eq!(
                        control.settle_client_query(
                            &registration,
                            proposal,
                            ClientQueryTime::now()
                        ),
                        Some(conclusion)
                    );
                }
            }
            for _ in 0..2 {
                let session = service
                    .open_coordinator_statement_session(request(control, "alice"))
                    .unwrap();
                execute(&session, "SET SESSION query_priority = 1")
                    .await
                    .unwrap();
                assert_eq!(manager.take_calls().len(), 1);
                assert_eq!(manager.configured(), [1, 2]);
                session.close();
                assert_eq!(
                    service
                        .statement_service()
                        .admission
                        .snapshot()
                        .admitted_queries,
                    0
                );
            }
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_and_deferred_submissions_preserve_the_original_policy_conflict() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_query::execution_error::execution_descriptor_for_code;
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, _, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let manager = Selections::install(&mut service);
            let control = service.query_control();
            for sql in [
                "/* private-marker */ SET SESSION query_priority = 1",
                "WITH SESSION query_priority = 7 SELECT 'private-marker'",
            ] {
                let (registration, session) = claimed_session(
                    &service,
                    request(control, "alice"),
                    Arc::new(TestPolicy::default()),
                );
                let error = finish_rejected_statement(session.execute_statement(sql).await);
                assert_eq!(manager.take_calls().len(), 1);
                let input = error.execution_failure().unwrap();
                let reason = AdmissionError::PolicyConflict;
                assert_eq!(input.fact(), reason.failure_fact());
                assert_eq!(input.detail().as_str(), reason.to_string());
                assert_eq!(
                    execution_descriptor_for_code(error.user_error().unwrap().code()),
                    Some(input.descriptor())
                );
                assert!(!format!("{error} {error:?}").contains("private-marker"));
                let facts = registration.admission().unwrap().admission.snapshot();
                assert_eq!(facts.group().unwrap().segments(), ["private-marker", sql]);
                assert_eq!(facts.rejection().unwrap().0, &reason);
                assert!(facts.queued_at().is_none() && facts.granted_at().is_none());
                session.close();
                let failed = ClientQueryConclusion::Failed(ClientQueryFailure {
                    code: 65536,
                    name: "GENERIC_INTERNAL_ERROR",
                    error_type: "INTERNAL_ERROR",
                });
                assert_eq!(
                    control.settle_client_query(
                        &registration,
                        failed.clone(),
                        ClientQueryTime::now()
                    ),
                    Some(failed)
                );
                assert_eq!(
                    service.statement_service().admission.snapshot(),
                    Default::default()
                );
            }
            assert_eq!(manager.configured(), [1, 2, 2]);
        },
    )
    .await;
}
