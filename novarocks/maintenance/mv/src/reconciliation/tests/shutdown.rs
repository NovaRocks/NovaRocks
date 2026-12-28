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

//! Poll the original REST participants explicitly so stopping the waiter cannot
//! be mistaken for completion of a shared session initializer.
use super::*;
use novarocks_iceberg::testkit::rest_catalog::hold_request;
use novarocks_resource_api::stop::StopSource;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_drops_inflight_view_or_storage_read_before_retirement() {
    const V: &str = "/v1/namespaces/db/views/v";
    const S: &str = "/v1/namespaces/db/tables/__novarocks_mv_storage_target";
    for target in [V, S] {
        let (hold, mut held) = hold_request(move |r| r.path() == target);
        let server = RestTestCatalog::with_interceptor(move |r| {
            hold(r);
            match r.path() {
                "/v1/config" => Some(Reply::config(&[], &[], None)),
                NS => Some(Reply::json(200, &json!({"namespaces":[["db"]]}))),
                "/v1/namespaces/db/views" => Some(Reply::json(
                    200,
                    &json!({"identifiers":[{"namespace":["db"],"name":"v"}]}),
                )),
                V => Some(Reply::json(200, &managed_view())),
                _ => None,
            }
        });
        let f = Fixture::new();
        let (name, id) = f.install(&server, "ice").await;
        f.put(&name, id, "db", "v");
        let pin = f.controls.acquire_current(&name).unwrap();
        let binding = Arc::downgrade(pin.binding());
        drop(pin);
        let worker = tokio::spawn(
            f.sources
                .clone()
                .run(Duration::from_secs(3600), f.metrics.clone()),
        );
        held.reached().await;
        f.sources.wake.stop();
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(f.sources.index.partition_counts(), [(name.clone(), id, 1)]);
        novarocks_catalog::test_support::retire_current(&f.controls, &name).unwrap();
        assert!(binding.upgrade().is_none());
        held.release();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_background_initiator_leaves_joined_frontend_alive() {
    let (hold, mut held) = hold_request(|r| r.path() == "/v1/config");
    let server = RestTestCatalog::with_interceptor(move |r| {
        hold(r);
        Some(Reply::config(&[], &[], None))
    });
    let f = Fixture::new();
    let (name, _) = f.install(&server, "ice").await;
    let worker = tokio::spawn(
        f.sources
            .clone()
            .run(Duration::from_secs(3600), f.metrics.clone()),
    );
    held.reached().await;
    let pin = f.controls.acquire_current(&name).unwrap();
    let views = pin.binding().view_metadata().unwrap();
    let mut frontend =
        views.view_capabilities(novarocks_catalog::test_support::test_request_context());
    assert!(futures::poll!(&mut frontend).is_pending());
    f.sources.wake.stop();
    worker.await.unwrap().unwrap();
    assert!(futures::poll!(&mut frontend).is_pending());
    held.release();
    assert!(frontend.await.unwrap().list);
    assert_eq!(server.requests_to("GET", "/v1/config").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_background_treats_foreground_admission_cancellation_as_a_catalog_failure() {
    let a = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
    let b = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
    let mut f = Fixture::new();
    let (name, id) = f.install(&a, "alpha").await;
    let (other, healthy) = f.install(&b, "beta").await;
    f.put(&name, id, "sales", "x");
    f.put(&other, healthy, "sales", "z");
    let pin = f.controls.acquire_current(&name).unwrap();
    let port = Port::new(
        Some(ConnectorError::observed_cancellation(
            "foreground cancelled",
        )),
        false,
    );
    let context =
        novarocks_catalog::test_support::connector_request_context(StopSource::new().view())
            .unwrap()
            .with_io_admission(port.clone());
    let mut frontend = pin
        .binding()
        .view_metadata()
        .unwrap()
        .view_capabilities(context);
    assert!(futures::poll!(&mut frontend).is_pending());
    assert_eq!(port.seen.lock().unwrap().len(), 1);
    let mut joined = Box::pin(f.next());
    assert!(futures::poll!(&mut joined).is_pending());
    drop(frontend);
    port.release();
    assert_eq!(joined.await, Outcome::Partial);
    assert!(!f.sources.wake.stop_view().is_stopped());
    assert_eq!(
        f.schedule.retries().cloned().collect::<Vec<_>>(),
        [(name.clone(), id)]
    );
    let counts = f.sources.index.partition_counts();
    assert!(counts.contains(&(name, id, 1)) && counts.contains(&(other, healthy, 0)));
    assert!(a.requests_to("GET", "/v1/config").is_empty());
    assert_eq!(f.next().await, Outcome::Complete);
    assert_eq!(f.schedule.retries().count(), 0);
    assert_eq!(a.requests_to("GET", NS).len(), 1);
}

fn managed_view() -> serde_json::Value {
    serde_json::json!({
        "metadata-location": "s3://warehouse/db/v/metadata/00001.json",
        "config": {},
        "metadata": {
            "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
            "format-version": 1,
            "location": "s3://warehouse/db/v",
            "current-version-id": 1,
            "versions": [{
                "version-id": 1,
                "schema-id": 0,
                "timestamp-ms": 1_600_000_000_000i64,
                "summary": {"engine-name": "novarocks"},
                "representations": [
                    {"type": "sql", "sql": "select 1 as a", "dialect": "trino"},
                    {"type": "sql", "sql": "select 1 as a", "dialect": "spark"}
                ],
                "default-namespace": ["db"],"storage-table":{"namespace":["db"],"name":"__novarocks_mv_storage_target"}
            }],
            "version-log": [{"version-id": 1, "timestamp-ms": 1_600_000_000_000i64}],
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "a", "required": false, "type": "int"}]
            }],
            "properties": {}
        }
    })
}

use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoProgressSource,
    ConnectorIoRequest, ConnectorIoRequestSource, ConnectorPayloadRetentionGuard,
};
use novarocks_connector_types::ConnectorError;
use novarocks_resource_api::SharedDependency;
use std::{
    num::NonZeroU64,
    sync::{
        Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
};
struct Decision {
    ready: AtomicBool,
    error: Option<ConnectorError>,
    wake: futures::task::AtomicWaker,
}
struct Cell {
    decision: Arc<Decision>,
}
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
    fn poll_admitted(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.decision.wake.register(cx.waker());
        if !self.decision.ready.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        Poll::Ready(match &self.decision.error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        })
    }
    fn poll_include_dependency(
        &self,
        _: &SharedDependency,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        panic!("the HTTP author requests its selected URL once")
    }
}
struct Port {
    decision: Arc<Decision>,
    seen: Mutex<Vec<SharedDependency>>,
    cell: Mutex<Option<Weak<Cell>>>,
}
impl Port {
    fn new(error: Option<ConnectorError>, ready: bool) -> Arc<Self> {
        Arc::new(Self {
            decision: Arc::new(Decision {
                ready: AtomicBool::new(ready),
                error,
                wake: Default::default(),
            }),
            seen: Mutex::new(Vec::new()),
            cell: Mutex::new(None),
        })
    }
    fn release(&self) {
        self.decision.ready.store(true, Ordering::Release);
        self.decision.wake.wake();
    }
}
// Only the transport's original receipt/retention is modelled here. The
// production Root grant and CPU factory are verified by the FE owner.
impl ConnectorIoAdmissionPort for Port {
    fn request(&self, selected: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
        self.seen.lock().unwrap().push(selected);
        let cell = Arc::new(Cell {
            decision: self.decision.clone(),
        });
        *self.cell.lock().unwrap() = Some(Arc::downgrade(&cell));
        Ok(ConnectorIoRequest::from_original(cell))
    }
    fn request_owned(&self, _: NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
        panic!("not an owned-allocation fixture")
    }
    fn publication_obligation_started(&self) {
        panic!("read has no publication")
    }
    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        panic!("not a payload fixture")
    }
}
