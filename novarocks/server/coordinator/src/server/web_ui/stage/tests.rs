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
use crate::fixtures::statement::{Details, OutputGraph};
use novarocks_coordination_types::CounterObservation;
use novarocks_execution_types::{
    AttemptId, FinalTaskInfo, FinalTaskInfoKey, OperatorPosition, OperatorTime, OperatorTimes,
    QueryExecutionId, QueryId, RuntimeEndpoint, SafeDetail, StageId, TaskFinalCounters,
    TaskIdentity, TaskOutputFacts, TaskResourceFacts, TaskStatusVersion, TaskStopVersion,
};
use novarocks_query::query_control::{RefusedStages, StatementTaskObservation};
use serde_json::{Value, json};
use std::sync::Arc;

fn workers() -> [StatementDetailWorker; 2] {
    [("worker-a", 9010), ("worker-b", 9020)].map(|(name, port)| StatementDetailWorker {
        process: novarocks_cluster_types::testkit::worker_process_id(),
        node_id: name.into(),
        data_endpoint: RuntimeEndpoint::new("::1", port).unwrap(),
    })
}

fn graph() -> (Details, OutputGraph) {
    let details = Details::open();
    let graph = OutputGraph::register(
        details.writer(),
        details.window(),
        QueryId::new(7, 1),
        &workers(),
    );
    (details, graph)
}

fn status(task: TaskIdentity, version: u64, state: TaskState) -> TaskStatus {
    TaskStatus::try_new(
        task,
        TaskStatusVersion::new(version).unwrap(),
        state,
        None,
        TaskOutputFacts::new(state == TaskState::Finished),
    )
    .unwrap()
}

fn held(now: u64, peak: u64) -> TaskResourceFacts {
    TaskResourceFacts::empty()
        .with_memory_reservation_bytes(now)
        .with_peak_memory_reservation_bytes(peak)
}

async fn shown(details: &Details) -> Option<Value> {
    let (query, output) = details.output();
    let output = output.expect("the current output");
    let stages = project(&query, &output).await?;
    Some(serde_json::to_value(stages).unwrap())
}

fn scan(operator_id: u32, name: &str, rows: u64) -> OperatorStats {
    let wall = |millis| OperatorTime {
        cpu: Duration::from_millis(1),
        wall: Duration::from_millis(millis),
    };
    OperatorStats::new(0, SafeDetail::new(name).unwrap())
        .with_position(OperatorPosition {
            pipeline_id: 5,
            operator_id,
        })
        .with_instances(2)
        .with_output_rows(rows)
        .with_output_bytes(8 * rows)
        .with_times(OperatorTimes {
            add_input: OperatorTime::default(),
            get_output: wall(105),
            finish: wall(1),
            blocked: Duration::from_millis(40),
        })
}

fn finish(details: &Details, task: TaskIdentity, operators: Vec<OperatorStats>) {
    let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
    // The stop names the version whose operators can be read.
    let stopped = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    );
    details
        .writer()
        .observe_counter(
            task.query_execution_id(),
            &CounterObservation::Stopped(stopped),
        )
        .unwrap();
    details
        .writer()
        .observe_final_task_info(Arc::new(FinalTaskInfo::new(key, operators, false)))
        .unwrap();
}

#[tokio::test]
async fn the_root_comes_first_and_both_plans_have_one_shape() {
    let (details, _) = graph();
    let stages = shown(&details).await.unwrap();
    let (query, output) = stages["outputStageId"]
        .as_str()
        .unwrap()
        .rsplit_once('.')
        .unwrap();
    let [root, leaf] = stages["stages"].as_array().unwrap().as_slice() else {
        panic!("two stages: {stages}")
    };
    assert_eq!(root["stageId"], stages["outputStageId"]);
    assert_eq!(root["plan"]["id"], output);
    assert_eq!(root["coordinatorOnly"], false);
    assert_eq!(root["plan"]["root"]["@type"], "output");
    let number = leaf["plan"]["id"].as_str().unwrap();
    assert_ne!(number, output);
    assert_eq!(leaf["stageId"], format!("{query}.{number}"));
    for (stage, tasks) in [(root, 1), (leaf, 2)] {
        let text = stage["plan"]["jsonRepresentation"].as_str().unwrap();
        let plan: Value = serde_json::from_str(text).unwrap();
        assert_eq!(plan["id"], stage["plan"]["root"]["id"]);
        assert_eq!(stage["state"], "PLANNED");
        assert_eq!(stage["stageStats"]["totalTasks"], tasks);
        assert_eq!(stage["stageStats"]["operatorSummaries"], json!([]));
    }
    // The page draws an edge from every fragment number it finds here.
    fn sources(node: &Value) -> Vec<Value> {
        let own = node.get("sourceFragmentIds").cloned();
        let inputs = ["source", "left", "right"]
            .iter()
            .filter_map(|field| node.get(*field));
        let listed = node.get("sources").and_then(Value::as_array);
        inputs
            .chain(listed.into_iter().flatten())
            .flat_map(sources)
            .chain(own)
            .collect()
    }
    assert_eq!(sources(&root["plan"]["root"]), [json!([number])]);

    // An unreported moment is absent, and a count reads zero.
    let task = &leaf["tasks"][1];
    assert_eq!(
        task["taskStatus"],
        json!({
            "taskId": format!("{query}.{number}.1.0"), "nodeId": "worker-b",
            "self": format!("http://[::1]:9020/v1/task/{query}.{number}.1.0"),
            "state": "PLANNED",
        })
    );
    for absent in ["createTime", "firstStartTime", "endTime", "elapsedTime"] {
        assert!(task["stats"].get(absent).is_none(), "{absent}");
    }
    assert_eq!(task["stats"]["totalCpuTime"], "0.00ns");
    assert_eq!(task["outputBuffers"]["totalBufferedBytes"], 0);
}

#[tokio::test]
async fn reported_work_is_added_once_and_keeps_its_units() {
    let (details, graph) = graph();
    let [first, second] = graph.leaves[..] else {
        panic!("one Task for each worker")
    };
    let running = |version, now, peak| {
        status(first, version, TaskState::Running)
            .with_installed()
            .with_resources(held(now, peak))
            .with_execution_counters(TaskExecutionCounters {
                total_drivers: Some(4),
                running_drivers: Some(2),
                blocked_drivers: Some(2),
                queued_drivers: Some(0),
                completed_drivers: Some(2),
                cpu_time_nanos: Some(5_000_000),
                scheduled_nanos: Some(105_000_000),
                processed_rows: Some(9_001),
                processed_bytes: Some(72_008),
                ..TaskExecutionCounters::no_work()
            })
            .with_diagnostics(TaskDiagnostics {
                created_at: Some(UnixMillis(1_000)),
                first_start_at: Some(UnixMillis(1_010)),
                last_start_at: Some(UnixMillis(1_020)),
                last_end_at: Some(UnixMillis(1_040)),
                ended_at: None,
                blocked: Some(Duration::from_millis(40)),
                buffered_bytes: Some(512),
            })
    };
    let done = status(second, 3, TaskState::Finished)
        .with_installed()
        .with_resources(held(30, 200))
        .with_execution_counters(TaskExecutionCounters {
            total_drivers: Some(1),
            completed_drivers: Some(1),
            cpu_time_nanos: Some(1_000_000),
            ..TaskExecutionCounters::no_work()
        })
        .with_diagnostics(TaskDiagnostics {
            created_at: Some(UnixMillis(1_000)),
            ended_at: Some(UnixMillis(1_120)),
            ..Default::default()
        });
    let writer = details.writer();
    for report in [running(2, 100, 100), done, running(4, 300, 300)] {
        writer
            .observe_tasks(vec![StatementTaskObservation {
                identity: report.identity(),
                acceptance: None,
                status: Some(Arc::new(report)),
            }])
            .unwrap();
    }

    let stages = shown(&details).await.unwrap();
    let leaf = &stages["stages"][1];
    let stats = &leaf["stageStats"];
    for (field, value) in [
        ("totalDrivers", json!(5)),
        ("runningDrivers", json!(0)),
        ("blockedDrivers", json!(2)),
        ("completedDrivers", json!(3)),
        ("runningTasks", json!(1)),
        ("completedTasks", json!(1)),
        ("failedTasks", json!(0)),
        ("fullyBlocked", json!(true)),
        ("totalCpuTime", json!("6.00ms")),
        ("totalScheduledTime", json!("105.00ms")),
        ("totalBlockedTime", json!("40.00ms")),
        ("failedCpuTime", json!("0.00ns")),
        ("processedInputPositions", json!(9_001)),
        ("processedInputDataSize", json!("72008B")),
        ("bufferedDataSize", json!("512B")),
        ("totalBufferedBytes", json!(512)),
        // The finished Task holds nothing now, but both held memory together.
        ("userMemoryReservation", json!("300B")),
        ("peakUserMemoryReservation", json!("330B")),
    ] {
        assert_eq!(stats[field], value, "{field}");
    }
    let [first, second] = [0, 1].map(|index| &leaf["tasks"][index]["stats"]);
    assert_eq!(first["createTime"], "1970-01-01T00:00:01.000Z");
    assert_eq!(first["firstStartTime"], "1970-01-01T00:00:01.010Z");
    assert_eq!(first["lastEndTime"], "1970-01-01T00:00:01.040Z");
    assert!(first.get("endTime").is_none() && first["elapsedTime"].is_string());
    assert_eq!(second["elapsedTime"], "120.00ms");
    assert_eq!(second["peakUserMemoryReservation"], "200B");
}

#[tokio::test]
async fn output_is_buffered_only_while_its_task_and_statement_run() {
    let (details, graph) = graph();
    let report = |version, state| {
        status(graph.leaves[0], version, state)
            .with_installed()
            .with_diagnostics(TaskDiagnostics {
                buffered_bytes: Some(512),
                ..Default::default()
            })
    };
    let observe = |status: &TaskStatus| {
        details
            .writer()
            .observe_tasks(vec![StatementTaskObservation {
                identity: status.identity(),
                acceptance: None,
                status: Some(Arc::new(status.clone())),
            }])
            .unwrap();
    };
    // The stage, its Task row and the Task's own page.
    let shown = async |status: &TaskStatus, ended: bool| {
        let (mut query, output) = details.output();
        query.observation.end = ended.then(SystemTime::now);
        let output = output.unwrap();
        let stages = serde_json::to_value(project(&query, &output).await.unwrap()).unwrap();
        let stage = &stages["stages"][1];
        let info = TaskInfo {
            status: status.clone(),
            operators: Default::default(),
            drivers: Default::default(),
        };
        let leaf = output.stages.iter().find(|stage| stage.id != output.root);
        let leaf = leaf.unwrap();
        let page = Output::new(&query, &output)
            .unwrap()
            .detailed_task(leaf, &leaf.tasks[0], &info)
            .unwrap();
        let page = serde_json::to_value(page).unwrap();
        [
            stage["stageStats"]["totalBufferedBytes"].clone(),
            stage["tasks"][0]["outputBuffers"]["totalBufferedBytes"].clone(),
            page["outputBuffers"]["totalBufferedBytes"].clone(),
        ]
    };

    let running = report(2, TaskState::Running);
    observe(&running);
    assert_eq!(shown(&running, false).await, [512, 512, 512]);
    // The worker never said how this Task ended.
    assert_eq!(shown(&running, true).await, [0, 0, 0]);
    let finished = report(3, TaskState::Finished);
    observe(&finished);
    assert_eq!(shown(&finished, false).await, [0, 0, 0]);
}

#[tokio::test]
async fn one_position_is_added_over_tasks_and_a_contradiction_removes_every_sum() {
    let (details, graph) = graph();
    finish(
        &details,
        graph.leaves[0],
        vec![scan(1, "limit", 3), scan(0, "scan", 10)],
    );
    finish(&details, graph.leaves[1], vec![scan(0, "scan", 20)]);
    let stages = shown(&details).await.unwrap();
    let leaf = &stages["stages"][1];
    let sums = leaf["stageStats"]["operatorSummaries"].as_array().unwrap();
    assert_eq!(sums.len(), 2);
    let sum = &sums[0];
    for (field, value) in [
        ("pipelineId", json!(5)),
        ("operatorId", json!(0)),
        ("operatorType", json!("scan")),
        ("totalDrivers", json!(4)),
        ("outputPositions", json!(30)),
        ("outputDataSize", json!("240B")),
        ("inputPositions", json!(0)),
        ("getOutputWall", json!("210.00ms")),
        ("getOutputCpu", json!("2.00ms")),
        ("blockedWall", json!("80.00ms")),
    ] {
        assert_eq!(sum[field], value, "{field}");
    }
    let node = sum["planNodeId"].as_str().unwrap();
    let plan = leaf["plan"]["jsonRepresentation"].as_str().unwrap();
    assert!(
        plan.contains(&format!("\"id\":\"{node}\"")),
        "{node}: {plan}"
    );
    let pipeline = &leaf["tasks"][0]["stats"]["pipelines"][0];
    assert_eq!(pipeline["pipelineId"], 5);
    assert_eq!(pipeline["operatorSummaries"][0]["outputPositions"], 10);
    assert!(pipeline.get("drivers").is_none());

    let (details, graph) = self::graph();
    finish(
        &details,
        graph.leaves[0],
        vec![scan(1, "limit", 3), scan(0, "scan", 10)],
    );
    finish(&details, graph.leaves[1], vec![scan(0, "filter", 20)]);
    let stages = shown(&details).await.unwrap();
    let leaf = &stages["stages"][1];
    assert_eq!(leaf["stageStats"]["operatorSummaries"], json!([]));
    let own = &leaf["tasks"][1]["stats"]["pipelines"][0]["operatorSummaries"][0];
    assert_eq!(own["operatorType"], "filter");
}

#[tokio::test]
async fn a_replaced_or_unretained_output_is_not_shown_again() {
    let details = Details::open();
    let [a, _] = workers();
    let writer = details.writer();
    OutputGraph::register(writer, details.window(), QueryId::new(7, 1), &[a]);
    let first = shown(&details).await.unwrap();

    // A replacement continues the numbers, and nothing falls back to the
    // stages of the output before it.
    OutputGraph::register(writer, details.window(), QueryId::new(7, 2), &workers());
    let stages = shown(&details).await.unwrap();
    let number = |stages: &Value, stage: usize| {
        let id = stages["stages"][stage]["plan"]["id"].as_str().unwrap();
        id.parse::<u32>().unwrap()
    };
    let last = number(&first, 0).max(number(&first, 1));
    assert!(number(&stages, 0) > last && number(&stages, 1) > last);

    let execution = QueryExecutionId::new(QueryId::new(7, 3), AttemptId::new(1).unwrap()).unwrap();
    writer.note_unobserved_attempt(
        execution,
        RefusedStages::Output([StageId::new(1).unwrap()].into()),
    );
    assert!(details.output().1.is_none());
}
