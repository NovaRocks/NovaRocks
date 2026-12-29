// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with this
// work for additional information regarding copyright ownership. The ASF
// licenses this file to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

//! Original journal/files and control projection; no external service required.

use super::super::*;
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{listing_admission::ListingAdmission, publication_send::test_authority::Gate};
use crate::testkit::http::{Reply, Script, TestServer};
use novarocks_connector_api::connector::{
    ConnectorDeadline, ConnectorIoAdmissionPort, ConnectorIoCleanupFuture,
    ConnectorIoProgressSource, ConnectorIoRequest, ConnectorIoRequestSource,
    ConnectorPayloadRetentionGuard, ConnectorPublicationAuthority, ConnectorPublicationOperation,
};
use novarocks_fs::{
    FsAccessResolver, ObjectStoreConfig, SecretValue, TokioFileIoRuntime, TokioFileIoSpawner,
};
use novarocks_resource_api::{SharedDependency, stop::StopSource};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Poll, Waker};

fn binding(config: Option<ObjectStoreConfig>) -> IcebergReadBinding {
    let runtime = tokio::runtime::Handle::current();
    IcebergReadBinding::new(
        config,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    )
}
fn request(deadline: Instant, stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        deadline,
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}
fn object_store() -> ObjectStoreConfig {
    ObjectStoreConfig {
        endpoint: "http://127.0.0.1:9".into(),
        access_key_id: SecretValue::new("test"),
        access_key_secret: SecretValue::new("test"),
        session_token: None,
        enable_path_style_access: Some(true),
        region: Some("us-east-1".into()),
        retry_max_times: Some(0),
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    }
}
struct Cell;
impl ConnectorIoRequestSource for Cell {
    fn exit_waker(&self) -> Waker {
        Waker::noop().clone()
    }
    fn reserve_stream(&self) -> Result<(), ConnectorError> {
        panic!("not a stream fixture")
    }
    fn stream_closed(&self) {
        panic!("not a stream fixture")
    }
    fn install_stream_cleanup_in(
        &self,
        _: &mut Option<ConnectorIoCleanupFuture>,
    ) -> Result<(), ConnectorError> {
        panic!("not a stream fixture")
    }
    fn stream_custody_lost(&self) {
        panic!("not a stream fixture")
    }
    fn record_cleanup_failure(
        &self,
        original: Box<dyn std::any::Any + Send>,
    ) -> Result<(), Box<dyn std::any::Any + Send>> {
        Err(original)
    }
    fn attach_original_progress(
        &self,
        _: Arc<dyn ConnectorIoProgressSource>,
    ) -> Result<(), ConnectorError> {
        panic!("not an acquisition fixture")
    }
    fn poll_admitted(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(Ok(()))
    }
    fn poll_include_dependency(
        &self,
        _: &SharedDependency,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        panic!("unexpected extra dependency")
    }
}
#[derive(Default)]
struct Network {
    denied: bool,
    calls: AtomicUsize,
}
impl ConnectorIoAdmissionPort for Network {
    fn request_owned(&self, _: std::num::NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
        panic!("unexpected metadata reservation")
    }
    fn request(&self, _: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.denied {
            return Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "original HTTP admission refused",
            ));
        }
        Ok(ConnectorIoRequest::from_original(Arc::new(Cell)))
    }
    fn publication_obligation_started(&self) {}
    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        panic!("unexpected retained payload")
    }
}

async fn run(
    server: &TestServer,
    files: ExpiredFiles,
    port: Arc<Network>,
    gate: &Gate,
) -> ReclamationReport {
    let stop = StopSource::new();
    let context = request(Instant::now() + Duration::from_secs(30), &stop)
        .with_statement_publication(Some(Arc::new(gate.clone())))
        .with_io_admission(port.clone());
    let binding = binding(Some(ObjectStoreConfig {
        endpoint: server.url(),
        ..object_store()
    }))
    .for_request(context.clone());
    let deletion = ObjectDeletion {
        context: &context,
        binding: &binding,
        admission: &ListingAdmission::default(),
    };
    let mut report = ReclamationReport::default();
    delete_files(&deletion, files, &mut report).await.unwrap();
    report
}
fn files(count: usize) -> ExpiredFiles {
    ExpiredFiles {
        content: (0..count)
            .map(|k| format!("s3://bucket/key-{k:04}"))
            .collect(),
        ..Default::default()
    }
}
#[tokio::test]
async fn original_http_admission_denies_a_real_s3_batch_before_network() {
    let server = TestServer::start(Script::new());
    let port = Arc::new(Network {
        denied: true,
        ..Default::default()
    });
    let gate = Gate::default();
    let report = run(&server, files(2), port.clone(), &gate).await;
    assert_eq!(gate.counts(), (1, 1), "{report:?}");
    assert_eq!(
        gate.facts(),
        (Some(LakePublicationDisposition::CommitUnknown), false)
    );
    assert_eq!(port.calls.load(Ordering::SeqCst), 1);
    assert!(server.requests().is_empty());
    assert_eq!(
        (
            report.delete_calls,
            report.deleted.total(),
            report.failed.total()
        ),
        (1, 0, 2)
    );
    let error = report.diagnostic_failure().unwrap();
    assert_eq!(
        error.kind(),
        ConnectorErrorKind::PermissionDenied,
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("original HTTP admission refused")
    );
}
#[tokio::test]
async fn admitted_s3_batches_follow_category_and_bucket_order() {
    let server = TestServer::start(Script::new().otherwise(|r| {
        if r.method == "POST" {
            Reply::bytes(200, b"<DeleteResult/>".to_vec())
        } else {
            Reply::status(204)
        }
    }));
    let mut input = files(2);
    input
        .content
        .extend(["s3://other/extra".into(), "bad://unresolved/file".into()]);
    input.manifests.push("s3://bucket/manifest".into());
    input.manifest_lists.push("s3://bucket/list".into());
    input.statistics.push("s3://bucket/stats".into());
    let port = Arc::new(Network::default());
    let gate = Gate::default();
    let report = run(&server, input, port.clone(), &gate).await;
    assert_eq!(gate.counts(), (1, 5), "{report:?}");
    assert_eq!(report.deleted.total(), 6, "{report:?}");
    assert_eq!(report.failed.total(), 1);
    assert_eq!(port.calls.load(Ordering::SeqCst), 5);
    let requests = server.requests();
    assert_eq!(requests.len(), 5);
    assert_eq!(requests[0].method, "POST");
    let body = std::str::from_utf8(&requests[0].body).unwrap();
    assert!(
        body.contains("<Key>key-0000</Key>") && body.contains("<Key>key-0001</Key>"),
        "{body}"
    );
    let paths = requests[1..].iter().map(|r| r.path()).collect::<Vec<_>>();
    assert_eq!(
        paths,
        [
            "/other/extra",
            "/bucket/manifest",
            "/bucket/list",
            "/bucket/stats"
        ]
    );
}
#[tokio::test]
async fn partially_failed_middle_batch_does_not_block_authorization_of_the_tail() {
    let remaining = Arc::new(Mutex::new(
        (0..2001)
            .map(|k| format!("key-{k:04}"))
            .collect::<BTreeSet<_>>(),
    ));
    let storage = remaining.clone();
    let server=TestServer::start(Script::new().otherwise(move |r| {
        let mut keys=storage.lock().unwrap();
        if r.method=="DELETE" {
            keys.remove(r.path().trim_start_matches("/bucket/"));
            return Reply::status(204);
        }
        let mut failed=false;
        let body=std::str::from_utf8(&r.body).unwrap();
        for part in body.split("<Key>").skip(1) {
            let (key,_)=part.split_once("</Key>").unwrap();
            if key=="key-1500"{failed=true;} else {keys.remove(key);}
        }
        if failed {Reply::bytes(200,b"<DeleteResult><Error><Key>key-1500</Key><Code>AccessDenied</Code><Message>denied</Message></Error></DeleteResult>".to_vec())}
        else {Reply::bytes(200,b"<DeleteResult/>".to_vec())}
    }));
    let gate = Gate::default();
    let port = Arc::new(Network::default());
    let report = run(&server, files(2001), port.clone(), &gate).await;
    assert_eq!(gate.counts(), (1, 3), "{report:?}");
    assert_eq!(port.calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        (
            report.deleted.content,
            report.failed.content,
            report.pending()
        ),
        (1001, 1000, 0),
        "{report:?}"
    );
    assert_eq!(
        *remaining.lock().unwrap(),
        BTreeSet::from(["key-1500".to_owned()])
    );
    let at = report.first_failure_at.unwrap();
    assert_eq!(at.batch, Some(2));
    assert!(matches!(at.category, Some(Category::Content)));
}

#[derive(Clone)]
struct Cut {
    stop: StopSource,
    deadline: Option<ConnectorDeadline>,
}
impl ConnectorPublicationAuthority for Cut {
    fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>> {
        Some(Arc::new(self.clone()))
    }
}
impl ConnectorPublicationOperation for Cut {
    fn authorize(&self) -> bool {
        true
    }
    fn observe(&self, _: Option<LakePublicationDisposition>, confirmed: bool, _: bool) {
        if confirmed {
            if let Some(deadline) = &self.deadline {
                assert!(deadline.shorten(Instant::now()));
            } else {
                self.stop.request_stop();
            }
        }
    }
}
#[tokio::test]
async fn original_stop_or_shortened_deadline_after_confirmation_prevents_second_send() {
    for expire in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let paths = [dir.path().join("first"), dir.path().join("second")];
        for path in &paths {
            std::fs::write(path, "files").unwrap();
        }
        let stop = StopSource::new();
        let deadline = ConnectorDeadline::new(Instant::now() + Duration::from_secs(3600));
        let context = ConnectorRequestContext::try_new_with_query_deadline(
            &deadline,
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_statement_publication(Some(Arc::new(Cut {
            stop: stop.clone(),
            deadline: expire.then_some(deadline),
        })))
        .after_external_effect();
        let binding = binding(None).for_request(context.clone());
        let deletion = ObjectDeletion {
            context: &context,
            binding: &binding,
            admission: &ListingAdmission::default(),
        };
        let input = ExpiredFiles {
            content: paths
                .iter()
                .map(|p| url::Url::from_file_path(p).unwrap().to_string())
                .collect(),
            ..Default::default()
        };
        let mut report = ReclamationReport::default();
        let error = delete_files(&deletion, input, &mut report)
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            if expire {
                ConnectorErrorKind::DeadlineExceeded
            } else {
                ConnectorErrorKind::Cancelled
            }
        );
        assert_eq!(
            (
                report.deleted.total(),
                report.pending(),
                report.delete_calls
            ),
            (1, 1, 1)
        );
        assert!(!paths[0].exists() && paths[1].exists());
    }
}
#[tokio::test]
async fn owned_delete_ack_is_recorded_before_stop_wrapper_returns_and_no_work_detaches() {
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(5),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, mut exited_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut report = ReclamationReport {
            candidates: FileCounts {
                content: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        let gate = Gate::default();
        let context = context.with_statement_publication(Some(Arc::new(gate.clone())));
        let operation = context.open_publication().unwrap();
        let binding = binding(None).for_request(context.clone());
        let deletion = ObjectDeletion {
            context: &context,
            binding: &binding,
            admission: &ListingAdmission::default(),
        };
        let result = deletion
            .send(
                &operation,
                "file:///tmp/retired",
                || context.check_active(),
                async {
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(())
                },
                |receipt| {
                    receipt?;
                    report.deleted.add(Category::Content, 1);
                    operation.observe(
                        Some(LakePublicationDisposition::KnownCommitted),
                        true,
                        false,
                    );
                    Ok(())
                },
            )
            .await;
        assert_eq!(gate.counts(), (1, 1));
        assert!(gate.facts().1);
        exited_tx.send(()).unwrap();
        (result, report)
    });
    started_rx.await.unwrap();
    stop.request_stop();
    tokio::task::yield_now().await;
    assert!(matches!(
        exited_rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    release_tx.send(()).unwrap();
    let (result, report) = task.await.unwrap();
    assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(report.deleted.total(), 1);
    assert_eq!(report.pending(), 1);
    assert_eq!(report.failed.total(), 0);
}
