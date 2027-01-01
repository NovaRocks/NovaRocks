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

use super::*;
use novarocks_access_control::{AccessSubject, StatementAccess, SystemAction};
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_query::{
    identity::StatementIdentity,
    query_control::{
        ClientQueryConclusion, ClientQueryHistoryConfig, ClientQueryRegistration,
        ClientQuerySubmission, ClientQueryText, QueryApplicationControl, USER_CANCELED,
    },
};
use serde_json::{Value, json};
use std::sync::Arc;

#[test]
fn a_preview_counts_utf16_units_and_never_splits_a_character() {
    let ascii = |count| "x".repeat(count);
    assert_eq!(preview(&ascii(300)), ascii(300));
    assert_eq!(preview(&ascii(301)), ascii(299) + " ...");
    assert_eq!(preview(""), "");
    // Two bytes and one unit, then four bytes and two units.
    assert_eq!(preview(&"\u{e9}".repeat(300)), "\u{e9}".repeat(300));
    let pairs = "\u{1f600}".repeat(150);
    assert_eq!(preview(&pairs), pairs);
    assert_eq!(
        preview(&(pairs.clone() + "x")),
        "\u{1f600}".repeat(149) + " ..."
    );
    // The 299th unit is the first half of a pair.
    let split = ascii(298) + "\u{1f600}yy";
    assert_eq!(preview(&split), ascii(298) + " ...");
}

fn service() -> QueryControlService {
    QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ))
}

fn submit(control: &QueryControlService, text: &str) -> ClientQueryRegistration {
    submit_text(control, &ClientQueryText::new(text.into()))
}

/// The statement owns its text. The registration only refers to it.
fn submit_text(control: &QueryControlService, text: &ClientQueryText) -> ClientQueryRegistration {
    control
        .register_client_query(
            control.mint_client_query_id(),
            StatementIdentity::declared("alice").unwrap(),
            ClientQuerySubmission {
                catalog: Some("lake".into()),
                properties: [
                    ("query_max_run_time".into(), "5m".into()),
                    ("lake.max_partitions_per_writer".into(), "7".into()),
                ]
                .into(),
                client_address: Some("192.0.2.7".into()),
                ..Default::default()
            },
            Some(text),
            ClientQueryTime::now(),
        )
        .unwrap()
}

fn access(user: &str, policy: &Arc<TestPolicy>) -> StatementAccess {
    StatementAccess {
        subject: AccessSubject::new(user, vec![]).unwrap(),
        policy: policy.clone(),
    }
}

async fn described(
    control: &QueryControlService,
    query: &ClientQueryRegistration,
) -> ClientQueryDescription {
    let access = access("alice", &Arc::default());
    let found = control
        .authorize_query_view(&access, query.id().as_str(), ClientQueryTime::now())
        .await
        .unwrap();
    let QueryViewLookup::Visible(target) = found else {
        panic!("the owner sees the query")
    };
    control
        .describe_query(&target, ClientQueryTime::now())
        .unwrap()
}

fn written(query: &ClientQueryDescription) -> (Value, Value) {
    let base = "https://gateway/lake";
    (
        serde_json::to_value(QuerySummary::new(query, base)).unwrap(),
        serde_json::to_value(QueryDetail::new(query, base, None, None)).unwrap(),
    )
}

async fn read(control: &QueryControlService, query: &ClientQueryRegistration) -> (Value, Value) {
    written(&described(control, query).await)
}

#[tokio::test]
async fn the_list_and_the_details_write_one_time_alike() {
    let control = service();
    let query = submit(&control, "SELECT 1");
    let mut query = described(&control, &query).await;
    for (nanos, text) in [
        (1_500_000, "1.50ms"),
        (2_820_000_000, "2.82s"),
        (90_000_000_000, "1.50m"),
        (28_318_590_000_000, "7.87h"),
    ] {
        let usage = &mut query.observation.usage;
        usage.work.cpu_time_nanos = nanos;
        usage.query.scheduled_nanos = nanos;
        usage.query.physical_input_read_nanos = nanos;
        let (row, detail) = written(&query);
        for field in [
            "totalCpuTime",
            "totalScheduledTime",
            "physicalInputReadTime",
        ] {
            assert_eq!(row["queryStats"][field], text, "{field}");
            assert_eq!(detail["queryStats"][field], text, "{field}");
        }
    }
}

#[tokio::test]
async fn an_unstarted_query_has_zeroes_and_no_invented_fields() {
    let control = service();
    let text = ClientQueryText::new("SELECT 1".into());
    let query = submit_text(&control, &text);
    let id = query.id().as_str();
    let (row, detail) = read(&control, &query).await;
    for value in [&row, &detail] {
        assert_eq!(value["queryId"], id);
        assert_eq!(value["state"], "QUEUED");
        assert_eq!(value["self"], format!("https://gateway/lake/v1/query/{id}"));
        assert_eq!(value["retryPolicy"], "NONE");
        let stats = value["queryStats"].as_object().unwrap();
        assert_eq!(stats["totalDrivers"], 0);
        assert_eq!(stats["physicalInputDataSize"], "0B");
        assert_eq!(stats["cumulativeUserMemory"], 0.0);
        assert_eq!(stats["executionTime"], "0.00ns");
        assert_eq!(stats["finishingTime"], "0.00ns");
        assert_eq!(stats["blockedReasons"], json!([]));
        for absent in [
            "endTime",
            "progressPercentage",
            "runningPercentage",
            "spilledDataSize",
            "failedTasks",
            "failedCpuTime",
        ] {
            assert!(!stats.contains_key(absent), "{absent}");
        }
        for absent in ["queryDataEncoding", "stages", "errorCode", "queryType"] {
            assert!(value.get(absent).is_none(), "{absent}");
        }
    }
    assert_eq!(row["queryTextPreview"], "SELECT 1");
    assert_eq!(row["queryStats"]["totalCpuTime"], "0.00ns");
    assert_eq!(row["clientTags"], json!([]));
    assert_eq!(detail["queryStats"]["totalCpuTime"], "0.00ns");
    assert_eq!(detail["query"], "SELECT 1");
    assert_eq!(detail["finalQueryInfo"], false);
    assert_eq!(detail["warnings"], json!([]));
    for absent in ["referencedTables", "routines", "failureInfo"] {
        assert!(detail.get(absent).is_none(), "{absent}");
    }
    let session = &detail["session"];
    assert_eq!(session["user"], "alice");
    assert_eq!(session["principal"], "alice");
    assert_eq!(session["catalog"], "lake");
    assert_eq!(session["remoteUserAddress"], "192.0.2.7");
    assert_eq!(
        session["systemProperties"],
        json!({"query_max_run_time": "5m"})
    );
    assert_eq!(
        session["catalogProperties"],
        json!({"lake": {"max_partitions_per_writer": "7"}})
    );
    for absent in ["schema", "source", "timeZone", "groups", "userAgent"] {
        assert!(session.get(absent).is_none(), "{absent}");
    }
}

#[tokio::test]
async fn a_failure_shows_its_name_until_and_after_its_message() {
    let control = service();
    let query = submit(&control, "SELEC 1");
    let failed = ClientQueryConclusion::Failed(USER_CANCELED);
    control
        .settle_client_query(&query, failed, ClientQueryTime::now())
        .unwrap();
    let (row, detail) = read(&control, &query).await;
    assert_eq!(row["state"], "FAILED");
    assert_eq!(row["errorType"], USER_CANCELED.error_type);
    assert_eq!(row["errorCode"]["code"], USER_CANCELED.code);
    let info = detail["failureInfo"].as_object().unwrap();
    assert_eq!(info["type"], USER_CANCELED.name);
    assert!(info.contains_key("message") && info["message"].is_null());
    assert_eq!(detail["finalQueryInfo"], false);
    assert!(detail["queryStats"]["endTime"].is_string());
    // An unanalyzed failure does not claim that it read nothing.
    assert!(detail.get("referencedTables").is_none());

    query.retain_public_failure(USER_CANCELED, "Query was canceled");
    let (_, detail) = read(&control, &query).await;
    assert_eq!(detail["failureInfo"]["message"], "Query was canceled");
    assert_eq!(detail["finalQueryInfo"], true);
}

fn unbound() -> MonitorReaders {
    use novarocks_query::{worker_snapshot::*, workload_lifecycle::*};
    let version = novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap();
    MonitorReaders {
        identity: Arc::new(CoordinatorNodeIdentity::new(
            "ui-test".into(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
        )),
        host: novarocks_cluster_types::ReferenceHost::parse("127.0.0.1").unwrap(),
        version: version.clone(),
        environment: "test".into(),
        started_at: std::time::Instant::now(),
        serving: Arc::new(LateBoundCoordinatorServingSnapshotReader::new(Arc::new(
            CoordinatorServingLifecycle::new(),
        ))),
        workers: Arc::new(LateBoundWorkerClusterSnapshotReader::new(version)),
        queries: Arc::default(),
        own: Arc::new(|| unreachable!()),
        cluster: Arc::default(),
    }
}

/// One viewer of a service. The policy decides about queries of others.
struct Viewer {
    readers: MonitorReaders,
    user: &'static str,
    policy: Arc<TestPolicy>,
}

impl Viewer {
    fn new(control: Option<QueryControlService>, user: &'static str) -> Self {
        let readers = unbound();
        if let Some(control) = control {
            assert!(readers.queries.set(control).is_ok());
        }
        Self {
            readers,
            user,
            policy: Arc::default(),
        }
    }

    fn origin() -> Extension<PublicOrigin> {
        Extension(PublicOrigin {
            base: "http://coordinator:8080".into(),
            secure: false,
        })
    }

    fn access(&self) -> QueryAccess {
        QueryAccess(access(self.user, &self.policy))
    }

    async fn list(&self) -> Result<Vec<Value>, StatusCode> {
        let readers = State(self.readers.clone());
        let response = list(readers, Self::origin(), self.access(), RawQuery(None)).await?;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        Ok(serde_json::from_slice(&body.unwrap()).unwrap())
    }

    async fn detail(&self, id: &str, query: Option<&str>) -> StatusCode {
        detail(
            State(self.readers.clone()),
            Self::origin(),
            Path(id.to_owned()),
            self.access(),
            RawQuery(query.map(str::to_owned)),
        )
        .await
        .map_or_else(|status| status, |response| response.status())
    }

    async fn kill(&self, id: &str, query: Option<&str>) -> StatusCode {
        kill(
            State(self.readers.clone()),
            Path(id.to_owned()),
            self.access(),
            RawQuery(query.map(str::to_owned)),
            "Canceled via web UI".into(),
        )
        .await
        .unwrap_or_else(|status| status)
    }
}

#[tokio::test]
async fn each_answer_keeps_the_reason_for_refusing_a_query() {
    let control = service();
    let query = submit(&control, "SELECT 1");
    let id = query.id().as_str();
    let unbound = Viewer::new(None, "alice");
    assert_eq!(unbound.list().await, Err(StatusCode::SERVICE_UNAVAILABLE));
    assert_eq!(
        unbound.detail(id, None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        unbound.kill(id, None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );

    let owner = Viewer::new(Some(control.clone()), "alice");
    let other = Viewer::new(Some(control.clone()), "bob");
    // A parameter would be a filter that nobody applies.
    assert_eq!(
        owner.detail(id, Some("pruned=true")).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(owner.kill(id, Some("")).await, StatusCode::BAD_REQUEST);
    for missing in ["20260101_000000_00000_aaaaa", "other"] {
        assert_eq!(owner.detail(missing, None).await, StatusCode::GONE);
        assert_eq!(owner.kill(missing, None).await, StatusCode::GONE);
    }
    assert_eq!(owner.kill("NOT-AN-ID", None).await, StatusCode::BAD_REQUEST);
    assert!(other.policy.calls().is_empty());

    other.policy.decide(|_, call| match call {
        Call::System(SystemAction::KillQueryOwnedBy(_)) => Err(AccessError::Denied("no".into())),
        _ => Ok(()),
    });
    assert_eq!(other.detail(id, None).await, StatusCode::OK);
    assert_eq!(other.kill(id, None).await, StatusCode::FORBIDDEN);
    other
        .policy
        .decide(|_, _| Err(AccessError::Denied("no".into())));
    assert_eq!(other.detail(id, None).await, StatusCode::FORBIDDEN);
    other
        .policy
        .decide(|_, _| Err(AccessError::SourceUnavailable("down".into())));
    assert_eq!(
        other.detail(id, None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(other.kill(id, None).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(other.list().await, Err(StatusCode::SERVICE_UNAVAILABLE));

    // An own query asks no policy. The first request is the only one that
    // could have an effect.
    owner
        .policy
        .decide(|_, _| Err(AccessError::Denied("no".into())));
    assert_eq!(owner.detail(id, None).await, StatusCode::OK);
    assert_eq!(owner.kill(id, None).await, StatusCode::ACCEPTED);
    let failed = ClientQueryConclusion::Failed(USER_CANCELED);
    control
        .settle_client_query(&query, failed, ClientQueryTime::now())
        .unwrap();
    assert_eq!(owner.kill(id, None).await, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_list_of_several_batches_has_every_visible_query_once() {
    let batch = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
    let control = service();
    let queries = (0..=batch)
        .map(|_| submit(&control, "SELECT 1"))
        .collect::<Vec<_>>();
    let viewer = Viewer::new(Some(control), "bob");
    let mut listed = viewer
        .list()
        .await
        .unwrap()
        .iter()
        .map(|row| row["queryId"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    listed.sort();
    let mut expected = queries
        .iter()
        .map(|query| query.id().as_str().to_owned())
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(listed, expected);
    // Each batch asks once about its owners.
    assert_eq!(viewer.policy.calls().len(), 2);

    viewer.policy.hide_query_owner("alice");
    assert_eq!(viewer.list().await.unwrap(), Vec::<Value>::new());
    // A later batch that cannot be authorized leaves no half list behind.
    let calls = std::sync::atomic::AtomicUsize::new(0);
    viewer.policy.decide(move |_, _| {
        match calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
            0 => Ok(()),
            _ => Err(AccessError::SourceUnavailable("down".into())),
        }
    });
    assert_eq!(viewer.list().await, Err(StatusCode::SERVICE_UNAVAILABLE));
}

#[tokio::test]
async fn a_listing_gives_way_to_other_work_after_each_row() {
    let control = service();
    let first = submit(&control, "SELECT 1");
    let _second = submit(&control, "SELECT 2");
    let viewer = Viewer::new(Some(control.clone()), "bob");
    let mut listing = std::pin::pin!(viewer.list());
    // One thread serves both. It is free again while the list has one row.
    assert!(futures::poll!(&mut listing).is_pending());
    let late = submit(&control, "SELECT 3");
    assert_eq!(
        viewer.detail(first.id().as_str(), None).await,
        StatusCode::OK
    );
    assert!(futures::poll!(&mut listing).is_pending());
    // A query that arrived during the scan is visible to the next one.
    let ids = |rows: Vec<Value>| {
        rows.iter()
            .map(|row| row["queryId"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let late = late.id().as_str().to_owned();
    let listed = ids(listing.await.unwrap());
    assert!(listed.len() == 2 && !listed.contains(&late));
    let next = ids(viewer.list().await.unwrap());
    assert!(next.len() == 3 && next.contains(&late));
}
