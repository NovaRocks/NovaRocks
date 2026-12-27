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

use super::*;
use std::collections::VecDeque;

fn directive(expression: &str) -> StatementDetailDirective {
    StatementDetailDirective::parse(expression.into(), None).unwrap()
}

fn observation(state: &str, missing: Value) -> Value {
    json!({"state":state,"missing":missing})
}

fn settled() -> Value {
    observation("settled", json!([]))
}

fn task(id: u64, backend: &str, operators: Value, observation: Value) -> Value {
    json!({"nova":{
        "taskId":id, "workerProcessId":backend, "acceptance":"accepted",
        "operatorSummaries":operators, "observation":observation
    }})
}

fn scan_summary(output: u64, opens: Option<u64>) -> Value {
    let mut summary = json!({"planNodeId":1,"operatorKind":"scan","outputPositions":output});
    if let Some(opens) = opens {
        summary["metrics"] = json!({"readerOpens":opens});
    }
    summary
}

fn stage(id: &str, nodes: Value, tasks: Value) -> Value {
    json!({"stageId":id,"nova":{"planNodes":nodes},"tasks":tasks})
}

fn scan_graph(id: &str, tasks: Value) -> Value {
    json!({
        "outputStageId":id,
        "stages":[stage(id, json!([
            {"planNodeId":1,"kind":"scan","relation":"ice.db.data","inputs":[]}
        ]), tasks)]
    })
}

fn detail(graph: Value, observation: Value) -> Value {
    json!({
        "queryId":"q",
        "state":"FINISHED",
        "pruned":false,
        "stages":graph,
        "nova":{
            "nodes":2, "observation":observation,
            "executions":[{"executionId":"e","attempts":[
                {"attemptId":1,"role":"output","stagesRef":"/stages","edges":[]}
            ]}]
        }
    })
}

fn eval(spec: &str, body: &Value) -> (Verdict, Observed) {
    evaluate(
        &directive(spec),
        &serde_json::from_value(body.clone()).unwrap(),
    )
}

const OUTPUT: &str = "scope=output,node=scan,metric=outputPositions";
const OPENS: &str = "scope=output,node=scan,metric=readerOpens";

fn assert_pass(spec: &str, body: &Value, expected: u64) {
    let (verdict, observed) = eval(spec, body);
    assert!(
        matches!(verdict, Verdict::Passed),
        "{verdict:?} {observed:?}"
    );
    assert_eq!(observed.observed_value, Some(json!(expected)));
}

fn assert_fail(spec: &str, body: &Value, needle: &str) {
    let (verdict, observed) = eval(spec, body);
    assert!(
        matches!(&verdict, Verdict::Failed(reason) if reason.contains(needle)),
        "{verdict:?} {observed:?}"
    );
}

#[test]
fn query_detail_selects_output_analyzed_and_all_using_entire_attempt_identity() {
    let mut body = detail(
        scan_graph(
            "q.1",
            json!([
                task(1, "be-a", json!([scan_summary(4, Some(0))]), settled()),
                task(2, "be-a", json!([scan_summary(8, Some(1))]), settled()),
            ]),
        ),
        settled(),
    );
    let analyzed = scan_graph(
        "q.1",
        json!([task(
            1,
            "be-b",
            json!([scan_summary(16, Some(2))]),
            settled()
        ),]),
    );
    body["nova"]["executions"].as_array_mut().unwrap().push(json!({
        "executionId":"other",
        "attempts":[{"attemptId":1,"role":"auxiliary","analyzed":true,"stages":analyzed,"edges":[]}]
    }));
    assert_pass(&format!("{OUTPUT},sum=12"), &body, 12);
    assert_pass(&format!("{OUTPUT},distinctBe=1"), &body, 1);
    assert_fail(
        &format!("{OUTPUT},distinctBe>=2"),
        &body,
        "comparison failed",
    );
    assert_pass(
        "scope=analyzed,node=scan,metric=outputPositions,sum=16",
        &body,
        16,
    );
    assert_pass("scope=all,node=scan,metric=readerOpens,sum=3", &body, 3);
    assert_pass(
        "scope=all,node=scan,metric=outputPositions,distinctBe>=2",
        &body,
        2,
    );
    assert_fail(
        "scope=all,node=scan,relation=ice.db.other,metric=outputPositions,sum=0",
        &body,
        "no matching scan node",
    );
    let mut qualified = body.clone();
    qualified["stages"]["stages"][0]["nova"]["planNodes"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "planNodeId":2, "kind":"scan", "relation":"ice.db.other", "inputs":[]
        }));
    assert_pass(
        "scope=output,node=scan,relation=ice.db.data,metric=readerOpens,sum=1",
        &qualified,
        1,
    );
    assert_fail(
        &format!("{OUTPUT},sum>=1"),
        &qualified,
        "ambiguous scan selector",
    );
    qualified["stages"]["stages"][0]["nova"]["planNodes"][1]
        .as_object_mut()
        .unwrap()
        .remove("relation");
    assert_fail(
        "scope=output,node=scan,relation=ice.db.data,metric=readerOpens,sum=1",
        &qualified,
        "cannot verify the qualified scan relation",
    );
}

#[test]
fn distinct_workers_follow_the_process_identity_even_when_tasks_are_distinct() {
    let mut body = detail(
        scan_graph(
            "q.1",
            json!([
                task(1, "worker-a", json!([scan_summary(1, Some(1))]), settled()),
                task(2, "worker-a", json!([scan_summary(1, Some(1))]), settled()),
            ]),
        ),
        settled(),
    );
    assert_pass(&format!("{OUTPUT},distinctBe=1"), &body, 1);
    body["stages"]["stages"][0]["tasks"][1]["nova"]["workerProcessId"] = json!("worker-b");
    assert_pass(&format!("{OUTPUT},distinctBe=2"), &body, 2);
    body["stages"]["stages"][0]["tasks"][1]["nova"]["workerProcessId"] = Value::Null;
    assert_fail(
        &format!("{OUTPUT},distinctBe=2"),
        &body,
        "process identity is missing",
    );
}

#[test]
fn query_detail_counts_only_eligible_scoped_operators_and_keeps_zero_distinct_from_missing() {
    let mut body = detail(
        scan_graph(
            "q.1",
            json!([
                task(
                    1,
                    "be-a",
                    json!([scan_summary(1, Some(0)), {
                        "planNodeId":1, "operatorKind":"aggregate", "outputPositions":99
                    }]),
                    settled()
                ),
                task(2, "be-b", json!([scan_summary(0, None)]), settled()),
            ]),
        ),
        settled(),
    );
    assert_pass(&format!("{OUTPUT},sum=1"), &body, 1);
    assert_fail(&format!("{OPENS},sum=0"), &body, "metric is missing");
    body["stages"]["stages"][0]["tasks"][1]["nova"]["operatorSummaries"][0]["metrics"] =
        json!({"readerOpens":0, "futureMetric":7});
    assert_pass(&format!("{OPENS},sum=0"), &body, 0);
    assert_pass(
        "scope=output,node=scan,metric=futureMetric,sum>=7",
        &body,
        7,
    );
    body["stages"]["stages"][0]["tasks"][1]["nova"]["operatorSummaries"][0]["metrics"]["readerOpens"] =
        json!("0");
    assert_fail(
        &format!("{OPENS},sum=0"),
        &body,
        "not a nonnegative integer",
    );
    body["stages"]["stages"][0]["tasks"][1]["nova"]["acceptance"] = json!("rejected");
    assert_pass(&format!("{OPENS},sum=0"), &body, 0);
    body["stages"]["stages"][0]["tasks"][1]["nova"]
        .as_object_mut()
        .unwrap()
        .remove("acceptance");
    assert_fail(&format!("{OPENS},sum=0"), &body, "acceptance is unknown");
}

#[test]
fn query_detail_no_backend_work_requires_explicit_settled_zero_and_known_layout() {
    let mut body = json!({
        "queryId":"q","pruned":false,"nova":{"nodes":0,"observation":settled(),"executions":[]}
    });
    let zero = "scope=all,node=scan,metric=readerOpens,sum=0";
    assert_pass(zero, &body, 0);
    assert_fail(
        "scope=all,node=scan,relation=ice.db.t,metric=readerOpens,sum=0",
        &body,
        "no matching execution attempt",
    );
    body["nova"]["observation"]["state"] = json!("pending");
    assert_fail(zero, &body, "no matching execution attempt");
    body["nova"]["observation"] = settled();
    body["nova"].as_object_mut().unwrap().remove("executions");
    assert_fail(zero, &body, "execution layout is missing");
}

#[test]
fn query_detail_join_uses_receiver_mapped_uniquely_to_the_probe_chain() {
    let spec = "scope=output,node=partitionedJoin.probeInput,metric=receivedRows,distinctBe>=2";
    let mut body = detail(
        json!({"outputStageId":"q.0","stages":[
            stage("q.0",json!([
                {"planNodeId":1,"kind":"partitionedJoin","inputs":[{"role":"probe","planNodeId":2},{"role":"build","planNodeId":4}]},
                {"planNodeId":2,"kind":"project","inputs":[{"role":"input","planNodeId":3}]},
                {"planNodeId":3,"kind":"remoteSource","inputs":[]},
                {"planNodeId":4,"kind":"remoteSource","inputs":[]}
            ]), json!([
                task(1, "be-a", json!([{"planNodeId":3,"operatorKind":"remoteSource","metrics":{"receivedRows":4}}]), settled()),
                task(2, "be-b", json!([
                    {"planNodeId":3,"operatorKind":"remoteSource","metrics":{"receivedRows":0}},
                    {"planNodeId":4,"operatorKind":"remoteSource","metrics":{"receivedRows":999}}
                ]), settled())
            ])),
            stage("q.1",json!([]),json!([])),
            stage("q.2",json!([]),json!([]))
        ]}),
        settled(),
    );
    body["nova"]["executions"][0]["attempts"][0]["edges"] = json!([
        {"edgeId":1,"sourceStageId":"q.1","targetStageId":"q.0","targetPlanNodeId":3},
        {"edgeId":2,"sourceStageId":"q.2","targetStageId":"q.0","targetPlanNodeId":3},
        {"edgeId":3,"sourceStageId":"q.2","targetStageId":"q.0","targetPlanNodeId":4}
    ]);
    assert_fail(spec, &body, "comparison failed");
    body["stages"]["stages"][0]["tasks"][1]["nova"]["operatorSummaries"][0]["metrics"]["receivedRows"] =
        json!(3);
    assert_pass(spec, &body, 2);
    body["stages"]["stages"][0]["nova"]["planNodes"][0]["inputs"][1]["planNodeId"] = json!(3);
    assert_fail(spec, &body, "build and probe share the same receiver");
}

fn pending_body(reason: &str) -> Value {
    detail(
        scan_graph(
            "q.1",
            json!([
                task(1, "be-a", json!([scan_summary(2, Some(1))]), settled()),
                task(
                    2,
                    "be-b",
                    Value::Null,
                    observation(
                        "pending",
                        json!([
                            {"scope":{"executionId":"e","attemptId":1,"stageId":"q.1","taskId":2,"planNodeId":1},"reason":reason}
                        ])
                    )
                ),
            ]),
        ),
        settled(),
    )
}

fn pruned_body() -> Value {
    let mut body = pending_body("pending");
    body["pruned"] = json!(true);
    body["stages"]["stages"][0]["nova"]
        .as_object_mut()
        .unwrap()
        .remove("planNodes");
    body["stages"]["stages"][0]
        .as_object_mut()
        .unwrap()
        .remove("tasks");
    body
}

fn completed_body() -> Value {
    let mut body = pending_body("pending");
    body["stages"]["stages"][0]["tasks"][1] =
        task(2, "be-b", json!([scan_summary(4, Some(3))]), settled());
    body
}

#[test]
fn query_detail_opens_and_closes_poll_only_the_required_scoped_evidence() {
    for reason in ["lost", "truncated", "storageUnavailable", "unavailable"] {
        let body = pending_body(reason);
        assert_pass(&format!("{OUTPUT},sum>=2"), &body, 2);
        assert_fail(&format!("{OPENS},sum=1"), &body, reason);
    }
    let mut body = pending_body("pending");
    body["stages"]["stages"][0]["tasks"][1]["nova"]["observation"]["missing"][0]["scope"]["executionId"] =
        json!("unrelated");
    assert_fail(&format!("{OPENS},sum=1"), &body, "evidence unavailable");
    let directives = [
        directive(&format!("{OUTPUT},sum>=2")),
        directive(&format!("{OPENS},sum=4")),
    ];
    let mut replies = VecDeque::from([pending_body("pending"), completed_body()]);
    let (assertions, snapshots) = poll(
        &directives,
        Instant::now() + Duration::from_secs(2),
        || Ok(()),
        || {
            Ok(replies
                .pop_front()
                .expect("poll stopped after sufficient evidence")
                .to_string()
                .into_bytes())
        },
    );
    assert!(replies.is_empty());
    assert_eq!(snapshots.len(), 2);
    assert!(
        assertions
            .iter()
            .all(|assertion| matches!(assertion.verdict, Verdict::Passed))
    );
    assert_eq!(assertions[0].snapshot, 1);
    assert_eq!(assertions[1].snapshot, 2);
}

#[test]
fn query_detail_stops_on_pruning_expiration_or_cancel_and_keeps_the_observation() {
    let spec = directive(&format!("{OPENS},sum=4"));
    for replies in [
        vec![pruned_body()],
        vec![pending_body("pending"), pruned_body()],
    ] {
        let mut replies = VecDeque::from(replies);
        let (assertions, snapshots) = poll(
            std::slice::from_ref(&spec),
            Instant::now() + Duration::from_secs(2),
            || Ok(()),
            || {
                Ok(replies
                    .pop_front()
                    .expect("poll stopped when pruned")
                    .to_string()
                    .into_bytes())
            },
        );
        assert!(replies.is_empty());
        assert_eq!(snapshots.last().unwrap()["http_status"], 200);
        assert!(
            matches!(&assertions[0].verdict, Verdict::Failed(reason) if reason.contains("detail pruned before observation"))
        );
    }
    let mut partial_but_sufficient = completed_body();
    partial_but_sufficient["pruned"] = json!(true);
    assert_pass(&format!("{OPENS},sum=4"), &partial_but_sufficient, 4);
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut calls = 0;
    let (assertions, snapshots) = poll(
        std::slice::from_ref(&spec),
        deadline,
        || Ok(()),
        || {
            calls += 1;
            Err(StatementDetailFailure::Request(StatementFailure::Http {
                status: 410,
                body: "expired".into(),
            }))
        },
    );
    assert_eq!(calls, 1);
    assert_eq!(snapshots[0]["http_status"], 410);
    assert!(
        matches!(&assertions[0].verdict, Verdict::Failed(reason) if reason.contains("record unavailable"))
    );
    let mut check = 0;
    let (assertions, snapshots) = poll(
        std::slice::from_ref(&spec),
        deadline,
        || {
            check += 1;
            if check > 1 {
                Err("original step canceled".into())
            } else {
                Ok(())
            }
        },
        || Ok(pending_body("pending").to_string().into_bytes()),
    );
    assert_eq!(check, 2);
    assert_eq!(snapshots[0]["http_status"], 200);
    assert!(
        matches!(&assertions[0].verdict, Verdict::Failed(reason) if reason.contains("canceled") && reason.contains("last pending"))
    );
}

#[test]
fn query_detail_pending_at_original_deadline_preserves_last_get() {
    let spec = directive(&format!("{OPENS},sum=4"));
    let deadline = Instant::now() + Duration::from_millis(100);
    let mut calls = 0;
    let (assertions, snapshots) = poll(
        &[spec],
        deadline,
        || Ok(()),
        || {
            calls += 1;
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            Ok(pending_body("pending").to_string().into_bytes())
        },
    );
    assert_eq!(calls, 1);
    assert_eq!(snapshots[0]["http_status"], 200);
    assert!(
        matches!(&assertions[0].verdict, Verdict::Failed(reason) if reason.contains("deadline expired") && reason.contains("last pending"))
    );
}
