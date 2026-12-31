// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_execution_types::{OperatorCounter, SafeDetail};
use novarocks_query::query_control::{
    ClientQueryConclusion, ClientQueryHistoryConfig, ClientQueryText, ClientQueryTextTracker,
    QueryApplicationControl, USER_CANCELED,
};

#[test]
fn encodes_exact_positions_bytes_and_missing_metrics() {
    let counters = Counters::from(TaskExecutionCounters {
        total_drivers: Some(2),
        running_drivers: Some(1),
        physical_input_bytes: Some(1024),
        physical_written_bytes: Some(0),
        ..TaskExecutionCounters::default()
    });
    let stats = serde_json::to_value(counters).unwrap();
    assert_eq!(stats["totalDrivers"], 2);
    assert_eq!(stats["physicalInputDataSize"], "1024B");
    assert_eq!(stats["physicalWrittenDataSize"], "0B");
    assert!(stats.get("runningDrivers").is_none());
    assert!(stats.get("processedInputPositions").is_none());

    let info = OperatorStats::new(3, SafeDetail::new("scan").unwrap())
        .with_output_rows(0)
        .with_counters(vec![OperatorCounter::new(
            SafeDetail::new("readerCloses").unwrap(),
            0,
        )]);
    let operator = serde_json::to_value(Operator(&info)).unwrap();
    assert_eq!(operator["planNodeId"], 3);
    assert_eq!(operator["outputPositions"], 0);
    assert_eq!(operator["metrics"]["readerCloses"], 0);
    assert!(operator.get("inputPositions").is_none());
    assert!(operator["metrics"].get("readerOpens").is_none());

    assert_eq!(
        standard_stage_state(StatementStageState::Finished),
        Some("FINISHED")
    );
    assert_eq!(standard_stage_state(StatementStageState::Pending), None);
}

#[test]
fn original_task_scan_counters_retain_zero_and_explain_truncated_values() {
    use novarocks_execution_types::{
        AttemptId, FinalTaskInfo, FinalTaskInfoKey, QueryExecutionId, QueryId, TaskId,
        TaskIdentity, TaskStopVersion,
    };

    let identity = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(31, 41), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(2).unwrap(),
        TaskId::new(3).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let cache = || OperatorCounter::new(SafeDetail::new("bytesReadFromCache").unwrap(), 0);
    let external = OperatorCounter::new(SafeDetail::new("bytesReadExternally").unwrap(), 4096);
    let scan = |id| OperatorStats::new(id, SafeDetail::new("scan").unwrap());
    let info = FinalTaskInfo::new(
        FinalTaskInfoKey::new(identity, TaskStopVersion::FIRST),
        vec![
            scan(4).with_counters(vec![cache(), external]),
            scan(5)
                .with_counters(vec![cache()])
                .with_counters_truncated(),
        ],
        false,
    );
    let task = StatementDetailTask {
        identity,
        partition: 0,
        acceptance: None,
        status: None,
        final_counters: None,
        operators: StatementDetailOperators::Available(Arc::new(info)),
    };
    let row = serde_json::to_value(Task {
        task: &task,
        scope: MissingScope::STATEMENT,
    })
    .unwrap();
    let scans = &row["nova"]["operatorSummaries"];
    assert_eq!(scans[0]["metrics"]["bytesReadFromCache"], 0);
    assert_eq!(scans[0]["metrics"]["bytesReadExternally"], 4096);
    assert_eq!(scans[1]["metrics"]["bytesReadFromCache"], 0);
    assert!(scans[1]["metrics"].get("bytesReadExternally").is_none());
    let missing = &row["nova"]["observation"]["missing"][0];
    assert_eq!(missing["scope"]["planNodeId"], 5);
    assert_eq!(missing["reason"], "truncated");
}

#[tokio::test]
async fn optimizer_rules_have_the_fields_and_numbers_of_trino() {
    use novarocks_query::optimizer_rules::OptimizerRuleSummary;
    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ));
    let registration = control
        .register_client_query(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let ClientQueryDetailLookup::Found(mut detail) = control
        .visible_query_detail(
            &crate::fixtures::access("root"),
            registration.id().as_str(),
            false,
            ClientQueryTime::now(),
        )
        .await
        .unwrap()
    else {
        panic!("the query is visible");
    };
    let summaries = |detail: &ClientQueryDetail| {
        let info = serde_json::to_value(QueryInfo(detail)).unwrap();
        info["queryStats"]["optimizerRulesSummaries"].clone()
    };
    assert_eq!(summaries(&detail), serde_json::json!([]));
    detail.optimizer_rules = vec![OptimizerRuleSummary {
        rule: "ReorderJoins".into(),
        invocations: 3,
        applied: 2,
        total_nanos: 1_500_000,
        failures: 1,
    }];
    assert_eq!(
        summaries(&detail),
        serde_json::json!([{
            "rule": "ReorderJoins",
            "invocations": 3,
            "applied": 2,
            "totalTime": 1_500_000,
            "failures": 1,
        }])
    );
}

#[tokio::test]
async fn local_limit_details_never_infer_the_message_from_the_shared_code() {
    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ));
    let failure = ClientQueryFailure {
        code: 131_079,
        name: "EXCEEDED_LOCAL_MEMORY_LIMIT",
        error_type: "INSUFFICIENT_RESOURCES",
    };
    for message in [
        None,
        Some("Query exceeded per-node memory limit of 100kB [Allocated: 90kB, Delta: 20kB]"),
        Some(
            "Worker process reached its memory limit of 16GB (jemalloc resident after purge 17GB)",
        ),
    ] {
        let registration = control
            .register_client_query(
                control.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                Default::default(),
                None,
                ClientQueryTime::now(),
            )
            .unwrap();
        control
            .settle_client_query(
                &registration,
                ClientQueryConclusion::Failed(failure),
                ClientQueryTime::now(),
            )
            .unwrap();
        if let Some(message) = message {
            registration.retain_public_failure(failure, message);
        }
        let reply = response(
            &control,
            &crate::fixtures::access("root"),
            registration.id().as_str(),
            false,
        )
        .await;
        let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
            .await
            .unwrap();
        let detail: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(detail["errorCode"]["code"], failure.code);
        assert_eq!(detail["errorCode"]["name"], failure.name);
        match message {
            Some(message) => assert_eq!(detail["failureInfo"]["message"], message),
            None => assert!(detail.get("failureInfo").is_none()),
        }
    }
}

#[tokio::test]
async fn history_backing_lives_through_socket_flush_and_frame_aliases() {
    use hyper::body::Body as HttpBody;
    use std::{future::poll_fn, pin::Pin};

    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig {
                max_history: 0,
                min_expire_age: std::time::Duration::from_secs(10),
                ..Default::default()
            },
        ),
    ));
    let id = control.mint_client_query_id();
    let query_id = id.as_str().to_owned();
    let text = ClientQueryText::new("SELECT 274".to_owned());
    let tracker = ClientQueryTextTracker::default();
    text.observe_original_backing(&tracker);
    let registration = control
        .register_client_query(
            id,
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            Some(&text),
            ClientQueryTime::now(),
        )
        .unwrap();
    let finished = std::time::Instant::now();
    control
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Failed(USER_CANCELED),
            ClientQueryTime::new(finished, SystemTime::now()),
        )
        .unwrap();
    drop(text);
    drop(registration);
    let response = response(&control, &crate::fixtures::access("root"), &query_id, false).await;
    assert_eq!(response.status(), StatusCode::OK);
    let deadlines = body::WriteDeadlines::new(body::WRITE_TIMEOUT);
    let mut stream = deadlines.wrap(response).into_body();

    let expired = control.evict_client_query_history(finished + std::time::Duration::from_secs(10));
    assert_eq!(expired.rows, 0);
    assert_eq!(tracker.status().backings, 1);
    let frame = poll_fn(|context| Pin::new(&mut stream).poll_frame(context))
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(json["queryId"], query_id);
    assert_eq!(json["query"], "SELECT 274");
    assert_eq!(json["state"], "FAILED");
    assert_eq!(json["errorCode"]["name"], USER_CANCELED.name);
    assert!(json.get("failureInfo").is_none());
    drop(stream);
    deadlines.flushed();
    assert_eq!(tracker.status().backings, 1);
    drop(frame);
    assert_eq!(tracker.status().backings, 0);
    assert_eq!(
        super::response(&control, &crate::fixtures::access("root"), &query_id, false)
            .await
            .status(),
        StatusCode::GONE,
    );
}

/// Hold the private QueryInfo input through a later grant. A serialized row
/// has one admission snapshot even when the result accounting stays live.
#[tokio::test(start_paused = true)]
async fn only_a_fresh_authorized_detail_sees_the_new_group_and_events() {
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::query_control::ClientQueryStart;
    use novarocks_query::session_control::SessionIdentity;
    use novarocks_query_admission::{ResourceGroup, StatementScheduling};
    use novarocks_query_results::ResultWindowClass;
    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ));
    let service = StatementService::new(Default::default(), std::task::Waker::wake).unwrap();
    service.admission.open();
    let identity = novarocks_query::identity::StatementIdentity::declared("root").unwrap();
    let registration = control
        .register_client_query(
            control.mint_client_query_id(),
            identity.clone(),
            Default::default(),
            None,
            ClientQueryTime::new(tokio::time::Instant::now().into_std(), SystemTime::now()),
        )
        .unwrap();
    let id = registration.id();
    let ClientQueryStart::Claimed(claim) =
        control.claim_client_query(&registration, ClientQueryTime::now())
    else {
        panic!("expected the original claim")
    };
    let session = control
        .register_claimed_session(
            SessionIdentity::client_statement(id.clone(), identity),
            claim,
        )
        .unwrap();
    let owner = control
        .begin_governed_query_session_preparation(
            session.token(),
            &service,
            "SELECT 1".into(),
            ResultWindowClass::Client,
            ResourceGroup::Default,
        )
        .unwrap();
    let read = async || {
        let ClientQueryDetailLookup::Found(row) = control
            .visible_query_detail(
                &crate::fixtures::access("root"),
                id.as_str(),
                false,
                ClientQueryTime::now(),
            )
            .await
            .unwrap()
        else {
            panic!("owner must see the original detail")
        };
        row
    };
    let before = read().await;
    owner.scope().bind_timeout(None).unwrap();
    let grant = owner
        .scope()
        .submit(
            StatementScheduling::for_default_group(),
            Some(ResultWindowClass::Client),
            owner.decision().usage_reader(),
        )
        .unwrap();
    let pending = read().await;
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    grant.await.unwrap();
    let after = read().await;
    let pending = serde_json::to_value(QueryInfo(&pending)).unwrap();
    assert_eq!(pending["state"], "QUEUED");
    assert!(pending["nova"]["grantedAt"].is_string());
    assert_eq!(pending["nova"]["resourceGroupWaitMillis"], 0);
    let old = serde_json::to_value(QueryInfo(&before)).unwrap();
    assert_eq!(old["state"], "QUEUED");
    assert_eq!(old["queryStats"]["queuedTime"], "0ms");
    assert!(old.get("resourceGroupId").is_none());
    assert!(old["nova"].get("resourceGroupWaitMillis").is_none());
    assert!(old["nova"].get("grantedAt").is_none());
    assert!(old["nova"]["resultBytes"].is_object());
    assert!(old["nova"]["peakResultBytes"].is_object());
    let policy = Arc::new(novarocks_access_control_testkit::TestPolicy::default());
    let mut viewer = crate::fixtures::access("another");
    viewer.policy = policy.clone();
    let ClientQueryDetailLookup::Found(pruned) = control
        .visible_query_detail(&viewer, id.as_str(), true, ClientQueryTime::now())
        .await
        .unwrap()
    else {
        panic!("expected authorized pruned details")
    };
    let pruned = serde_json::to_value(QueryInfo(&pruned)).unwrap();
    assert_eq!(pruned["pruned"], true);
    assert!(pruned["nova"].get("executions").is_none());
    assert!(matches!(
        policy.calls().as_slice(),
        [(
            _,
            novarocks_access_control_testkit::Call::System(
                novarocks_access_control::SystemAction::ViewQueryOwnedBy(_)
            )
        )]
    ));
    policy.decide(|_, _| {
        Err(novarocks_access_control::AccessError::Denied(
            "restricted".into(),
        ))
    });
    assert_eq!(
        response(&control, &viewer, id.as_str(), false)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    policy.decide(|_, _| {
        Err(novarocks_access_control::AccessError::SourceUnavailable(
            "unavailable".into(),
        ))
    });
    assert_eq!(
        response(&control, &viewer, id.as_str(), true)
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(owner);
    drop(session);
    control
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Failed(USER_CANCELED),
            ClientQueryTime::now(),
        )
        .unwrap();
    let live = serde_json::to_value(QueryInfo(&after)).unwrap();
    assert_eq!(live["state"], "WAITING_FOR_RESOURCES");
    assert_eq!(live["queryStats"]["queuedTime"], "2000ms");
    assert_eq!(live["resourceGroupId"], serde_json::json!(["global"]));
    assert_eq!(live["nova"]["resourceGroupWaitMillis"], 0);
    assert!(live["nova"]["grantedAt"].is_string());
    assert!(live["nova"].get("releasedAt").is_none());
    let history = serde_json::to_value(QueryInfo(&read().await)).unwrap();
    assert!(history["nova"]["releasedAt"].is_string());
    assert_eq!(history["queryStats"]["queuedTime"], "2000ms");
    assert_eq!(history["nova"]["resourceGroupWaitMillis"], 0);
    assert_eq!(service.admission.snapshot().admitted_queries, 0);
}
