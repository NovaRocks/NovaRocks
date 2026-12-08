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
use crate::statement_stats_directive::{
    StatementStatsComparison, StatementStatsDirective, StatementStatsExpected, StatementStatsScope,
};
use crate::types::{SqlExecutionOutcome, SqlStep};
use serde_json::{Value, json, value::RawValue};
use std::collections::BTreeMap;

// Design: ADR-0311 (docs/adr/ADR-0311-assert-sql-stats-on-the-original-statement.md)
// Borrow nested JSON so the stage walk does not recursively materialize a tree.
type RawObject<'a> = BTreeMap<String, &'a RawValue>;

#[derive(Default)]
struct Match {
    stage_id: Option<String>,
    observed: BTreeMap<&'static str, Value>,
    mismatches: Vec<String>,
}

fn object<'a>(raw: &'a RawValue, name: &str) -> Result<RawObject<'a>, String> {
    serde_json::from_str(raw.get()).map_err(|_| format!("protocol error: {name} is not an object"))
}

fn test_predicates(
    directive: &StatementStatsDirective,
    object: &RawObject<'_>,
    stage_id: Option<String>,
) -> Result<Match, String> {
    let mut result = Match {
        stage_id,
        ..Match::default()
    };
    for predicate in &directive.predicates {
        let field = predicate.field;
        let Some(raw) = object.get(field) else {
            result.mismatches.push(format!("{field} is missing"));
            continue;
        };
        let (observed, satisfied) = match predicate.expected {
            StatementStatsExpected::Integer(comparison, expected) => {
                let actual = serde_json::from_str::<u64>(raw.get()).map_err(|_| {
                    format!(
                        "protocol error: {field} requires a nonnegative integer, observed {}",
                        raw.get()
                    )
                })?;
                let satisfied = match comparison {
                    StatementStatsComparison::Equal => actual == expected,
                    StatementStatsComparison::AtLeast => actual >= expected,
                    StatementStatsComparison::GreaterThan => actual > expected,
                };
                (json!(actual), satisfied)
            }
            StatementStatsExpected::Boolean(expected) => {
                let actual = serde_json::from_str::<bool>(raw.get()).map_err(|_| {
                    format!(
                        "protocol error: {field} requires a boolean, observed {}",
                        raw.get()
                    )
                })?;
                (json!(actual), actual == expected)
            }
        };
        if !satisfied {
            result
                .mismatches
                .push(format!("{field} comparison failed, observed {observed}"));
        }
        result.observed.insert(field, observed);
    }
    Ok(result)
}

fn sub_stages<'a>(stage: &RawObject<'a>) -> Result<Vec<&'a RawValue>, String> {
    stage.get("subStages").map_or(Ok(Vec::new()), |children| {
        serde_json::from_str(children.get())
            .map_err(|_| "protocol error: subStages is not an array".into())
    })
}

fn find_stage(directive: &StatementStatsDirective, stats: &RawObject<'_>) -> Result<Match, String> {
    let root = stats.get("rootStage").ok_or("stats.rootStage is missing")?;
    let mut pending = sub_stages(&object(root, "rootStage")?)?;
    if pending.is_empty() {
        return Err("stats.rootStage has no descendant stages".into());
    }
    pending.reverse();
    let mut matched = None;
    let mut first_mismatch = None;
    while let Some(raw) = pending.pop() {
        let stage = object(raw, "subStages entry")?;
        let stage_id = stage
            .get("stageId")
            .map(|id| {
                serde_json::from_str::<String>(id.get())
                    .map_err(|_| "protocol error: stageId is not a string")
            })
            .transpose()?;
        let result = test_predicates(directive, &stage, stage_id)?;
        if result.mismatches.is_empty() {
            matched.get_or_insert(result);
        } else {
            first_mismatch.get_or_insert(result);
        }
        pending.extend(sub_stages(&stage)?.into_iter().rev());
    }
    matched.ok_or_else(|| {
        let first = first_mismatch.expect("at least one descendant did not match");
        format!(
            "no descendant stage satisfies all predicates; first candidate{}: {}",
            first.stage_id.map_or(String::new(), |id| format!(" {id}")),
            first.mismatches.join(", ")
        )
    })
}

fn evaluate(directive: &StatementStatsDirective, stats: &RawObject<'_>) -> Result<Match, String> {
    match directive.scope {
        StatementStatsScope::Query => test_predicates(directive, stats, None),
        StatementStatsScope::Stage => find_stage(directive, stats),
    }
}

pub(crate) fn verify(
    step: &SqlStep,
    outcome: Option<&SqlExecutionOutcome>,
    outer_attempt: usize,
    evidence: &mut CaseEvidence,
) -> Result<(), String> {
    if step.meta.statement_stats.is_empty() {
        return Ok(());
    }
    let attempt = outcome.and_then(|outcome| outcome.3.last());
    let statement = attempt.and_then(|attempt| match attempt.statements.as_slice() {
        [statement] if attempt.statement_count == 1 => Some(statement),
        _ => None,
    });
    let page = statement.and_then(|statement| statement.terminal_stats());
    let raw = page.and_then(|page| page.raw_stats.as_deref());
    let stats = page
        .ok_or_else(|| "no terminal page for the target SQL statement".to_owned())
        .and_then(|_| raw.ok_or_else(|| "terminal page is missing stats".to_owned()))
        .and_then(|raw| object(raw, "terminal stats"));
    let mut failed = Vec::new();
    let mut query_evidence = Vec::new();
    let mut stage_evidence = Vec::new();
    for (ordinal, directive) in step.meta.statement_stats.iter().enumerate() {
        let (passed, observed, stage, reason) = match stats
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|stats| evaluate(directive, stats))
        {
            Ok(result) => {
                let reason = (!result.mismatches.is_empty()).then(|| result.mismatches.join(", "));
                (reason.is_none(), result.observed, result.stage_id, reason)
            }
            Err(error) => (false, BTreeMap::new(), None, Some(error)),
        };
        if let Some(reason) = &reason {
            failed.push(format!(
                "@{}={}: {reason}",
                directive.scope.directive_name(),
                directive.expression
            ));
        }
        let observations = match directive.scope {
            StatementStatsScope::Query => &mut query_evidence,
            StatementStatsScope::Stage => &mut stage_evidence,
        };
        observations.push(json!({
            "ordinal": ordinal,
            "source_line": directive.source_line,
            "predicate": directive.expression,
            "passed": passed,
            "observed": observed,
            "stage_id": stage,
            "reason": reason
        }));
    }
    let query_id = page
        .map(|page| page.query_id.as_str())
        .or_else(|| statement.and_then(|statement| statement.query_id.as_deref()));
    let mut failed_evidence = Vec::new();
    for (kind, observations) in [
        ("statement_stats", query_evidence),
        ("statement_stage_exists", stage_evidence),
    ] {
        if observations.is_empty() {
            continue;
        }
        let passed = observations.iter().all(|item| item["passed"] == true);
        let policy = json!({
            "query_id": query_id,
            "outer_attempt": outer_attempt,
            "attempt": attempt.map(|attempt| attempt.ordinal),
            "terminal_page_observed": page.is_some(),
            "raw_stats": if !passed || step.meta.has_be_log_directives()
                || kind == "statement_stage_exists" {
                raw.map(RawValue::get)
            } else {
                None
            },
            "assertions": observations,
        });
        if !passed {
            failed_evidence.push(json!({"kind":kind,"policy":policy}));
        }
        evidence.record(step, kind, passed, policy);
    }
    if failed.is_empty() {
        return Ok(());
    }
    let reason = format!(
        "statement {}: {}",
        query_id.unwrap_or("<unknown query id>"),
        failed.join("; ")
    );
    evidence.record_failure(json!({
        "class":"error",
        "statement_index":step.query_number,
        "error":reason,
        "statement_statistics":failed_evidence,
        "sql_outcome":outcome.map(SqlExecutionOutcome::evidence),
    }));
    match raw {
        Some(raw) => Err(format!("{reason}\n    terminal stats: {}", raw.get())),
        None => Err(reason),
    }
}

#[cfg(test)]
mod tests;
