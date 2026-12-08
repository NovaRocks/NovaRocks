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

use crate::results_record::CaseEvidence;
use crate::statement_detail_directive::StatementDetailDirective;
use crate::types::{SqlExecutionOutcome, SqlStep};
use novarocks_test_trino_client::{
    StatementDetailFailure, StatementDetailView, StatementFailure, observation_monotonic_nanos,
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

mod evaluate;
use evaluate::{Detail, Observed, Verdict, evaluate};

#[cfg(test)]
mod tests;

struct Snapshot {
    number: usize,
    requested_at: u64,
    received_at: u64,
    status: Option<u16>,
    raw_body: Option<String>,
    error: Option<String>,
    deadline_expired: bool,
}

impl Snapshot {
    fn evidence(&self) -> Value {
        json!({
            "number": self.number,
            "requested_monotonic_nanos": self.requested_at,
            "received_monotonic_nanos": self.received_at,
            "http_status": self.status,
            "raw_body": self.raw_body,
            "error": self.error,
        })
    }
}

struct Assertion {
    verdict: Verdict,
    observed: Observed,
    snapshot: usize,
}

fn read_snapshot(
    number: usize,
    fetch: &mut impl FnMut() -> Result<Vec<u8>, StatementDetailFailure>,
) -> (Snapshot, Result<Detail, String>) {
    let requested_at = observation_monotonic_nanos();
    let fetched = fetch();
    let received_at = observation_monotonic_nanos();
    let mut snapshot = Snapshot {
        number,
        requested_at,
        received_at,
        status: None,
        raw_body: None,
        error: None,
        deadline_expired: false,
    };
    let response = match fetched {
        Ok(body) => {
            snapshot.status = Some(200);
            let detail = serde_json::from_slice(&body)
                .map_err(|error| format!("invalid query detail: {error}"));
            snapshot.raw_body = Some(String::from_utf8_lossy(&body).into_owned());
            detail
        }
        Err(StatementDetailFailure::Request(StatementFailure::Http { status, body })) => {
            snapshot.status = Some(status);
            snapshot.raw_body = Some(body);
            Err(if status == 410 {
                "query detail record unavailable (HTTP 410)".into()
            } else {
                format!("query detail GET failed (HTTP {status})")
            })
        }
        Err(StatementDetailFailure::InvalidResponse { reason, body }) => {
            snapshot.status = Some(200);
            snapshot.raw_body = Some(String::from_utf8_lossy(&body).into_owned());
            Err(reason)
        }
        Err(StatementDetailFailure::Request(error)) => {
            snapshot.deadline_expired = error == StatementFailure::Deadline;
            Err(error.to_string())
        }
    };
    snapshot.error = response.as_ref().err().cloned();
    (snapshot, response)
}

fn poll(
    directives: &[StatementDetailDirective],
    deadline: Instant,
    mut before_get: impl FnMut() -> Result<(), String>,
    mut fetch: impl FnMut() -> Result<Vec<u8>, StatementDetailFailure>,
) -> (Vec<Assertion>, Vec<Value>) {
    let mut assertions = Vec::with_capacity(directives.len());
    assertions.resize_with(directives.len(), || None::<Assertion>);
    let mut snapshots = Vec::new();
    let mut last_snapshot = None;
    let mut number = 0;
    loop {
        let stop = if Instant::now() >= deadline {
            Some("original statement detail deadline expired".into())
        } else {
            before_get().err()
        };
        if let Some(reason) = stop {
            for assertion in &mut assertions {
                match assertion {
                    Some(assertion) => {
                        if let Verdict::Pending(previous) = &assertion.verdict {
                            assertion.verdict = Verdict::Failed(format!(
                                "{reason}; last pending detail: {previous}"
                            ));
                        }
                    }
                    None => {
                        *assertion = Some(Assertion {
                            verdict: Verdict::Failed(reason.clone()),
                            observed: Observed::default(),
                            snapshot: number,
                        })
                    }
                }
            }
            if let Some(snapshot) = last_snapshot {
                snapshots.push(snapshot);
            }
            break;
        }

        number += 1;
        let (snapshot, detail) = read_snapshot(number, &mut fetch);
        if snapshot.deadline_expired
            && let Some(previous) = last_snapshot.take()
        {
            snapshots.push(previous);
        }
        let mut resolved = false;
        let mut pending = false;
        for (directive, assertion) in directives.iter().zip(&mut assertions) {
            if assertion
                .as_ref()
                .is_some_and(|assertion| !matches!(assertion.verdict, Verdict::Pending(_)))
            {
                continue;
            }
            if snapshot.deadline_expired
                && let Some(assertion) = assertion.as_mut()
                && let Verdict::Pending(reason) = &assertion.verdict
            {
                assertion.verdict = Verdict::Failed(format!(
                    "original statement detail deadline expired; last pending detail: {reason}"
                ));
                resolved = true;
                continue;
            }
            let (verdict, observed) = match &detail {
                Ok(detail) => evaluate(directive, detail),
                Err(reason) => (Verdict::Failed(reason.clone()), Observed::default()),
            };
            if matches!(verdict, Verdict::Pending(_)) {
                pending = true;
            } else {
                resolved = true;
            }
            *assertion = Some(Assertion {
                verdict,
                observed,
                snapshot: number,
            });
        }
        if resolved {
            snapshots.push(snapshot.evidence());
            last_snapshot = None;
        } else {
            last_snapshot = Some(snapshot.evidence());
        }
        if !pending {
            break;
        }
        std::thread::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(25)),
        );
    }
    (
        assertions
            .into_iter()
            .map(|assertion| assertion.expect("all detail assertions are resolved"))
            .collect(),
        snapshots,
    )
}

pub(crate) fn verify(
    step: &SqlStep,
    outcome: Option<&SqlExecutionOutcome>,
    outer_attempt: usize,
    deadline: Instant,
    before_get: impl FnMut() -> Result<(), String>,
    evidence: &mut CaseEvidence,
) -> Result<(), String> {
    let directives = &step.meta.statement_detail;
    if directives.is_empty() {
        return Ok(());
    }
    let attempt = outcome.and_then(|outcome| outcome.3.last());
    let statement = attempt.and_then(|attempt| match attempt.statements.as_slice() {
        [statement] if attempt.statement_count == 1 => Some(statement),
        _ => None,
    });
    let handle = statement.and_then(|statement| statement.detail.as_ref());
    let (assertions, snapshots) = match (
        handle,
        statement.and_then(|statement| statement.terminal_at),
    ) {
        (Some(handle), Some(_)) => poll(
            directives,
            deadline.min(handle.deadline()),
            before_get,
            || handle.get(StatementDetailView::Full, deadline),
        ),
        _ => (
            directives
                .iter()
                .map(|_| Assertion {
                    verdict: Verdict::Failed(
                        "target statement has no original terminal page or infoUri".into(),
                    ),
                    observed: Observed::default(),
                    snapshot: 0,
                })
                .collect(),
            Vec::new(),
        ),
    };
    let failed = directives
        .iter()
        .zip(&assertions)
        .filter_map(|(directive, assertion)| {
            if let Verdict::Failed(reason) = &assertion.verdict {
                Some(format!(
                    "@statement_detail={}: {reason}",
                    directive.expression
                ))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let observed = directives
        .iter()
        .zip(assertions)
        .map(|(directive, assertion)| {
            json!({
                "predicate": directive.expression,
                "source_line": directive.source_line,
                "verdict": assertion.verdict,
                "observed": assertion.observed,
                "snapshot": assertion.snapshot,
            })
        })
        .collect::<Vec<_>>();
    let query_id = statement.and_then(|statement| statement.query_id.as_deref());
    let policy = json!({
        "query_id": query_id,
        "info_uri": handle.map(|handle| handle.info_uri()),
        "requested_view": "full",
        "outer_attempt": outer_attempt,
        "attempt": attempt.map(|attempt| attempt.ordinal),
        "submitted_monotonic_nanos": handle.map(|handle| handle.submitted_at()),
        "terminal_monotonic_nanos": statement.and_then(|statement| statement.terminal_at),
        "terminal_stats": statement
            .and_then(|statement| statement.terminal_stats())
            .and_then(|terminal| terminal.raw_stats.as_deref())
            .map(serde_json::value::RawValue::get),
        "snapshots": snapshots,
        "assertions": observed,
    });
    if failed.is_empty() {
        evidence.record(step, StatementDetailDirective::NAME, true, policy);
        Ok(())
    } else {
        let reason = format!(
            "query {}: {}",
            query_id.unwrap_or("<unknown>"),
            failed.join("; ")
        );
        evidence.record_failure(json!({
            "class": "error",
            "statement_index": step.query_number,
            "assertion": "statement_detail",
            "error": reason,
            "policy": policy,
        }));
        evidence.record(step, StatementDetailDirective::NAME, false, policy);
        Err(reason)
    }
}
