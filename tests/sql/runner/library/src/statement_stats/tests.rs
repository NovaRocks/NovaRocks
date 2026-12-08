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

fn check(scope: StatementStatsScope, expression: &str, raw: &str) -> Result<Match, String> {
    let directive = StatementStatsDirective::parse(scope, expression.into(), None).unwrap();
    let raw = RawValue::from_string(raw.into()).unwrap();
    evaluate(&directive, &object(&raw, "stats")?)
}

#[test]
fn query_stats_requires_present_json_fields_of_the_declared_type() {
    let query = StatementStatsScope::Query;
    let valid = check(
        query,
        "nodes=0,scheduled=false",
        r#"{"nodes":0,"scheduled":false}"#,
    )
    .unwrap();
    assert!(valid.mismatches.is_empty());
    assert_eq!(valid.observed["nodes"], 0);
    assert_eq!(valid.observed["scheduled"], false);
    let missing = check(query, "nodes=0", "{}").unwrap();
    assert_eq!(missing.mismatches, ["nodes is missing"]);
    for bad in ["null", "\"0\"", "-1", "0.0", "true", "18446744073709551616"] {
        let raw = format!(r#"{{"nodes":{bad}}}"#);
        assert!(
            check(query, "nodes=0", &raw)
                .err()
                .unwrap()
                .contains("protocol error: nodes requires a nonnegative integer")
        );
    }
    assert!(
        check(query, "scheduled=false", r#"{"scheduled":"false"}"#)
            .err()
            .unwrap()
            .contains("scheduled requires a boolean")
    );
    assert!(check(query, "nodes=0", "null").is_err());
}

#[test]
fn stage_predicates_apply_to_one_descendant_per_directive() {
    let stage = StatementStatsScope::Stage;
    let raw = r#"{
        "rootStage":{"stageId":"root","nodes":9,"processedRows":7,"subStages":[
            {"stageId":"first","nodes":2,"subStages":[
                {"stageId":"inner","nodes":2,"processedRows":1}
            ]},
            {"stageId":"other","nodes":1,"processedRows":7}
        ]}
    }"#;
    assert_eq!(
        check(stage, "nodes>=2,processedRows>0", raw)
            .unwrap()
            .stage_id
            .as_deref(),
        Some("inner")
    );
    assert_eq!(
        check(stage, "nodes=1,processedRows>0", raw)
            .unwrap()
            .stage_id
            .as_deref(),
        Some("other")
    );
    assert!(
        check(stage, "nodes>=2,processedRows>1", raw)
            .err()
            .unwrap()
            .contains("no descendant stage satisfies all predicates")
    );
    assert!(check(stage, "nodes>0", "{}").is_err());
    assert!(
        check(
            stage,
            "nodes>0",
            r#"{"rootStage":{"nodes":8,"subStages":[]}}"#
        )
        .is_err()
    );
}

#[test]
fn malformed_descendant_is_a_protocol_failure_even_with_a_matching_sibling() {
    let stage = StatementStatsScope::Stage;
    for bad in [r#"{"nodes":"2"}"#, r#"{"subStages":null}"#, "null"] {
        let raw = format!(r#"{{"rootStage":{{"subStages":[{{"nodes":2}}, {bad}]}}}}"#);
        assert!(
            check(stage, "nodes=2", &raw)
                .err()
                .unwrap()
                .contains("protocol error")
        );
    }
}

#[test]
fn stage_evidence_can_traverse_deeply_nested_wire_json() {
    let mut tree = r#"{"stageId":"last","nodes":2}"#.to_owned();
    for _ in 0..200 {
        tree = format!(r#"{{"subStages":[{tree}]}}"#);
    }
    let raw = format!(r#"{{"rootStage":{tree}}}"#);
    let result = check(StatementStatsScope::Stage, "nodes=2", &raw).unwrap();
    assert_eq!(result.stage_id.as_deref(), Some("last"));
}
