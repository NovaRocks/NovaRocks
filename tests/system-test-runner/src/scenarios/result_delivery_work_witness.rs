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

use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_execution_types::TaskIdentity;
use novarocks_observation_markers::{QUERY_MEMORY_RELEASED, ROOT_ASYNC_MEMORY_COMPLETED, lookup};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader},
    time::Instant,
};

const LOG_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Eq, PartialEq, Serialize)]
pub(super) struct Completion {
    execution_id: String,
    stage: u64,
    task: u64,
    backend: String,
    query_generation: u64,
    limit: u64,
    before_accounted: u64,
    after_accounted: u64,
    before_produced: u64,
    before_offered: u64,
    before_consumed: u64,
    before_queued: u64,
    after_queued: u64,
    before_positions: u64,
    after_produced: u64,
    after_consumed: u64,
    after_positions: u64,
    end_sequence: u64,
    input_sealed: bool,
}

fn execution_key(root: TaskIdentity) -> String {
    let execution = root.query_execution_id();
    let query = execution.query_id();
    format!(
        "{}:{}:{}",
        query.high(),
        query.low(),
        execution.attempt_id().get()
    )
}

fn parse_completion(log: impl BufRead, root: TaskIdentity) -> Result<Completion> {
    let execution = execution_key(root);
    let expected_backend = root.worker_process_id().to_string();
    let mut completion = None;
    for line in log.lines() {
        let line = line?;
        let mut words = line.split_ascii_whitespace();
        if words.next() != Some(ROOT_ASYNC_MEMORY_COMPLETED) {
            continue;
        }
        let mut fields = BTreeMap::new();
        for word in words {
            let (key, value) = word
                .split_once('=')
                .context("invalid Root completion field")?;
            ensure!(
                fields.insert(key, value).is_none(),
                "duplicate Root completion field"
            );
        }
        let keys = lookup(ROOT_ASYNC_MEMORY_COMPLETED).unwrap().keys;
        ensure!(
            fields.len() == keys.len() && keys.iter().all(|key| fields.contains_key(key)),
            "Root completion differs from registered marker"
        );
        if fields["execution_id"] != execution {
            continue;
        }
        let number = |key: &str| -> Result<u64> {
            fields[key]
                .parse()
                .with_context(|| format!("invalid Root completion field {key}"))
        };
        let stage = number("stage")?;
        let task = number("task")?;
        ensure!(
            stage == u64::from(root.stage_id().get())
                && task == u64::from(root.task_id().get())
                && fields["backend"] == expected_backend,
            "Root completion target differs from the independently installed original"
        );
        ensure!(
            fields["input_sealed"] == "true",
            "Root producer did not observe the last driver's input seal"
        );
        let value = Completion {
            execution_id: execution.clone(),
            stage,
            task,
            backend: expected_backend.clone(),
            query_generation: number("query_generation")?,
            limit: number("limit")?,
            before_accounted: number("before_accounted")?,
            after_accounted: number("after_accounted")?,
            before_produced: number("before_produced")?,
            before_offered: number("before_offered")?,
            before_consumed: number("before_consumed")?,
            before_queued: number("before_queued")?,
            after_queued: number("after_queued")?,
            before_positions: number("before_positions")?,
            after_produced: number("after_produced")?,
            after_consumed: number("after_consumed")?,
            after_positions: number("after_positions")?,
            end_sequence: number("end_sequence")?,
            input_sealed: true,
        };
        ensure!(
            value.query_generation > 0
                && value.limit > 0
                && matches!(value.before_positions, 1 | 2)
                && value.before_produced == value.before_positions
                && value.before_offered <= value.before_produced
                && value.before_consumed == 0
                && value.after_consumed == 0
                && value.after_positions == 2
                && value.after_produced == 3
                && value.end_sequence == 3
                && value.before_queued > 0
                && value.after_queued >= value.before_queued
                && (value.before_queued..=value.limit).contains(&value.before_accounted)
                && (value.after_queued..=value.limit).contains(&value.after_accounted),
            "Root completion lost its original retained backing or stream frontier: {value:?}"
        );
        ensure!(
            completion.replace(value).is_none(),
            "original Root published duplicate async completion evidence"
        );
    }
    completion.context("original BE log has no sealed async Root completion")
}

pub(super) fn observe_completion(
    context: &mut ScenarioContext,
    index: usize,
    root: TaskIdentity,
    deadline: Instant,
) -> Result<Completion> {
    context
        .handle()
        .with_original_backend_log_snapshot(index, LOG_BYTES, deadline, |reader, _| {
            parse_completion(BufReader::new(reader), root)
        })
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub(super) struct Retirement {
    query_generation: u64,
    accounted_bytes: u64,
    peak_bytes: u64,
    limit_bytes: u64,
}

fn parse_retirement(
    log: impl BufRead,
    root: TaskIdentity,
    completion: &Completion,
) -> Result<Option<Retirement>> {
    let execution = root.query_execution_id();
    let query = execution.query_id().to_string();
    let attempt = execution.attempt_id().get().to_string();
    let mut retirement = None;
    for line in log.lines() {
        let line = line?;
        let Some((_, tail)) = line.split_once(QUERY_MEMORY_RELEASED) else {
            continue;
        };
        let fields: BTreeMap<_, _> = tail
            .split_ascii_whitespace()
            .filter_map(|field| field.split_once('='))
            .collect();
        if fields.get("query") != Some(&query.as_str())
            || fields.get("attempt") != Some(&attempt.as_str())
        {
            continue;
        }
        let number = |key: &str| -> Result<u64> {
            fields
                .get(key)
                .with_context(|| format!("Root retirement omitted {key}"))?
                .parse()
                .with_context(|| format!("invalid Root retirement field {key}"))
        };
        let actual = Retirement {
            query_generation: number("query_generation")?,
            accounted_bytes: number("accounted_bytes")?,
            peak_bytes: number("peak_bytes")?,
            limit_bytes: number("limit_bytes")?,
        };
        ensure!(
            fields.get("backend") == Some(&completion.backend.as_str())
                && actual.query_generation == completion.query_generation
                && actual.limit_bytes == completion.limit
                && actual.accounted_bytes <= actual.peak_bytes
                && actual.peak_bytes >= completion.before_accounted.max(completion.after_accounted),
            "retirement differs from the original async Root Work: {actual:?}"
        );
        ensure!(
            retirement.replace(actual).is_none(),
            "original Root Work retired twice"
        );
    }
    Ok(retirement)
}

/// The existing Work retirement trace is enabled selectively by the test
/// evidence run. A missing log leaves this independent observation absent.
pub(super) fn observe_retirement(
    context: &mut ScenarioContext,
    index: usize,
    root: TaskIdentity,
    completion: &Completion,
    deadline: Instant,
) -> Result<Option<Retirement>> {
    context
        .handle()
        .with_original_backend_log_snapshot(index, LOG_BYTES, deadline, |reader, _| {
            parse_retirement(BufReader::new(reader), root, completion)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

    fn root() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(13, 27), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(3).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }

    fn completion(root: TaskIdentity) -> String {
        format!(
            "{ROOT_ASYNC_MEMORY_COMPLETED} execution_id={} stage=2 task=3 backend={} query_generation=9 \
            input_sealed=true limit=4194304 before_accounted=2000000 after_accounted=3000000 \
            before_produced=1 after_produced=3 before_offered=1 before_consumed=0 after_consumed=0 \
            before_positions=1 after_positions=2 end_sequence=3 before_queued=1048576 after_queued=1114112\n",
            execution_key(root),
            root.worker_process_id()
        )
    }

    #[test]
    fn completion_requires_original_identity_seal_backing_and_frontier() {
        let root = root();
        let valid = completion(root);
        assert_eq!(
            parse_completion(valid.as_bytes(), root)
                .unwrap()
                .query_generation,
            9
        );
        for (from, to) in [
            ("task=3", "task=4"),
            ("input_sealed=true", "input_sealed=false"),
            ("before_accounted=2000000", "before_accounted=1"),
            ("after_queued=1114112", "after_queued=3000001"),
            ("before_consumed=0", "before_consumed=1"),
            ("end_sequence=3", "end_sequence=2"),
        ] {
            let invalid = valid.replace(from, to);
            assert!(parse_completion(invalid.as_bytes(), root).is_err());
        }
        assert!(parse_completion(valid.repeat(2).as_bytes(), root).is_err());
    }

    #[test]
    fn retirement_trace_is_optional_and_cannot_rebind_the_work() {
        let root = root();
        let completion = parse_completion(completion(root).as_bytes(), root).unwrap();
        assert_eq!(parse_retirement(&[][..], root, &completion).unwrap(), None);
        let line = format!(
            "debug: {QUERY_MEMORY_RELEASED} query={} attempt=1 backend={} \
            query_generation=9 accounted_bytes=0 peak_bytes=3500000 limit_bytes=4194304\n",
            root.query_execution_id().query_id(),
            root.worker_process_id()
        );
        let retired = parse_retirement(line.as_bytes(), root, &completion)
            .unwrap()
            .unwrap();
        assert_eq!(retired.accounted_bytes, 0);
        let mismatch = line.replace("query_generation=9", "query_generation=8");
        assert!(parse_retirement(mismatch.as_bytes(), root, &completion).is_err());
    }
}
