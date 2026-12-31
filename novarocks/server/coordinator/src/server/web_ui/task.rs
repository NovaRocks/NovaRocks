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

//! One Task read from the worker process that ran it, for the page that opens
//! it. Nothing here is kept, and no other process can answer.

use super::{
    MonitorReaders,
    query::{authorize_view, encode, json},
    stage::Output,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::StatusCode,
    response::Response,
    routing::get,
};
use novarocks_execution_types::TaskInfoUnavailable;
use novarocks_http_access::{AccessLevel, HttpAccess};
use novarocks_query::query_control::ClientQueryTime;
use novarocks_web_ui::QueryAccess;

pub(super) fn routes(access: HttpAccess, readers: MonitorReaders) -> Router {
    access
        .route(
            Router::new(),
            "/worker/:node_id/task/:task_id",
            AccessLevel::WebUi,
            get(task),
        )
        .with_state(readers)
}

/// `<query>.<stage>.<partition>.<attempt>` with the public stage number.
#[derive(Debug, Eq, PartialEq)]
struct PublicTask<'a> {
    query: &'a str,
    stage: u32,
    partition: u32,
    attempt: u32,
}

impl<'a> PublicTask<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        // One Task has one name, so `07` and `+7` are not numbers here.
        let number = |text: &str| {
            let number: u32 = text.parse().ok()?;
            (number.to_string() == text).then_some(number)
        };
        let mut parts = text.rsplitn(4, '.');
        let attempt = number(parts.next()?)?;
        let partition = number(parts.next()?)?;
        let stage = number(parts.next()?)?;
        let query = parts.next()?;
        Some(Self {
            query,
            stage,
            partition,
            attempt,
        })
    }
}

/// The viewer's right to the query comes first. Until the Task is found in
/// that query, on that node and in that process, no worker is asked.
async fn task(
    State(readers): State<MonitorReaders>,
    Path((node_id, task_id)): Path<(String, String)>,
    QueryAccess(access): QueryAccess,
) -> Result<Response, StatusCode> {
    let id = PublicTask::parse(&task_id).ok_or(StatusCode::BAD_REQUEST)?;
    let control = readers.control()?;
    let target = authorize_view(control, &access, id.query).await?;
    let (query, output) = control
        .describe_query_output(&target, ClientQueryTime::now())
        .ok_or(StatusCode::GONE)?;
    let attempt = output.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    let output = Output::new(&query, attempt).ok_or(StatusCode::NOT_FOUND)?;
    let stage = attempt
        .stages
        .iter()
        .find(|stage| stage.output_number == id.stage && id.attempt == 0)
        .ok_or(StatusCode::NOT_FOUND)?;
    let row = stage
        .tasks
        .iter()
        .find(|task| task.partition == id.partition)
        .ok_or(StatusCode::NOT_FOUND)?;
    let process = row.identity.worker_process_id();
    if readers.active_node(&node_id)?.worker != Some(process) {
        return Err(StatusCode::NOT_FOUND);
    }
    let worker = attempt.worker(process).ok_or(StatusCode::NOT_FOUND)?;
    let info = readers
        .cluster
        .get()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
        .task(row.identity, &worker.data_endpoint)
        .await
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|reason| match reason {
            TaskInfoUnavailable::NotFound => StatusCode::NOT_FOUND,
            TaskInfoUnavailable::NotReadable | TaskInfoUnavailable::ReplyCapacityExceeded => {
                StatusCode::SERVICE_UNAVAILABLE
            }
        })?;
    let task = output
        .detailed_task(stage, row, &info)
        .ok_or(StatusCode::NOT_FOUND)?;
    let mut body = Vec::new();
    encode(&task, &mut body)?;
    Ok(json(Body::from(body)))
}

#[cfg(test)]
mod tests {
    use super::PublicTask;

    #[test]
    fn one_task_has_one_name() {
        assert_eq!(
            PublicTask::parse("20261230_000000_00001_abcde.3.1.0"),
            Some(PublicTask {
                query: "20261230_000000_00001_abcde",
                stage: 3,
                partition: 1,
                attempt: 0,
            })
        );
        for text in [
            "", "q", "q.1.0", "q.01.1.0", "q.+1.1.0", "q.1.1.x", "q.-1.1.0",
        ] {
            assert_eq!(PublicTask::parse(text), None, "{text}");
        }
    }
}
