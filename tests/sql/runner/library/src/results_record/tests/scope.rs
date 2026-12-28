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

//! What a record says about the engines, rules and files of its own run.

use super::super::*;
use clap::Parser;

fn cli(args: &[&str]) -> crate::Cli {
    // Ad hoc SQL belongs to no suite.
    let suite: &[&str] = if args.contains(&"--sql") {
        &[]
    } else {
        &["--suite", "unit"]
    };
    let args = [&["sql-test", "--cluster-mode", "all-in-one"], suite, args].concat();
    crate::Cli::try_parse_from(args).unwrap()
}

fn only(engine: Engine) -> BTreeSet<Engine> {
    BTreeSet::from([engine])
}

fn case(steps: &[(&[&str], &str)]) -> SqlCase {
    let meta_re = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    SqlCase {
        expected_variables: Default::default(),
        namespace_rewrites: Default::default(),
        auto_db: "db".into(),
        source_file: "case.sql".into(),
        case_id: "case".into(),
        steps: steps
            .iter()
            .enumerate()
            .map(|(index, (directives, sql))| {
                let lines = directives
                    .iter()
                    .map(|line| format!("-- {line}"))
                    .collect::<Vec<_>>();
                SqlStep {
                    query_number: index + 1,
                    sql: (*sql).into(),
                    meta: crate::parser::parse_meta(&lines, &meta_re).unwrap(),
                }
            })
            .collect(),
        case_dbs: Vec::new(),
        sequential: false,
    }
}

#[test]
fn a_run_names_its_engines_and_only_describes_a_server_it_uses() {
    let root = crate::resolve_repo_root().unwrap();
    let record = |args: &[&str], scope: &RunScope<'_>| {
        run_record(&cli(args), &root, None, &["unit".into()], scope).unwrap()
    };
    let image = Some("sha256:bound");
    let started = json!({"image_id":image,"address":null,"version":null});

    let verify = record(
        &[],
        &RunScope {
            engines: only(Engine::NovaRocks),
            reference_image: image,
            ..Default::default()
        },
    );
    assert_eq!(verify["sql_evidence_version"], 2);
    assert_eq!(verify["mode"], "verify");
    assert_eq!(verify["engines"], json!(["novarocks"]));
    assert_eq!(verify["ad_hoc"], false);
    // A bound image is an input of a case until Trino itself takes part.
    for absent in ["verify_profile", "reference"] {
        assert_eq!(verify.get(absent), Some(&Value::Null), "{absent}");
    }
    assert_eq!(verify["server"]["launched"], "external");
    assert_eq!(verify["topology"]["cluster_mode"], "all-in-one");

    let trino = record(
        &["--engine", "trino"],
        &RunScope {
            engines: only(Engine::Trino),
            reference_image: image,
            ..Default::default()
        },
    );
    assert_eq!(trino["engines"], json!(["trino"]));
    assert_eq!(trino["reference"], started);
    for absent in ["server", "topology"] {
        assert_eq!(trino.get(absent), Some(&Value::Null), "{absent}");
    }

    let diff = record(
        &["--mode", "diff", "--sql", "SELECT 1"],
        &RunScope {
            engines: BTreeSet::from([Engine::NovaRocks, Engine::Trino]),
            reference_image: image,
            ..Default::default()
        },
    );
    assert_eq!(diff["mode"], "diff");
    assert_eq!(diff["engines"], json!(["novarocks", "trino"]));
    assert_eq!(diff["reference"], started);
    assert_eq!(diff["ad_hoc"], true);
    assert_eq!(diff["server"]["launched"], "external");

    let side = json!({
        "name": crate::execution_plan::VerifyProfile::GlobalRuntimeFilterOff,
        "side": "off",
    });
    let profile = record(
        &[],
        &RunScope {
            engines: only(Engine::NovaRocks),
            verify_profile: Some(side),
            ..Default::default()
        },
    );
    assert_eq!(
        profile["verify_profile"],
        json!({"name":"global-runtime-filter-off","side":"off"})
    );
}

#[test]
fn a_run_requires_only_what_its_engines_can_answer() {
    let case = case(&[
        (&[], "SELECT 1"),
        (&["@only_trino=true"], "SELECT 2"),
        (&["@skip_trino=local function"], "SELECT 3"),
        (&["@expect_error=missing"], "SELECT absent"),
    ]);
    let required = |engines: &[Engine]| {
        let oracle =
            CaseEvidence::default().oracle(&case, &engines.iter().copied().collect(), None);
        oracle["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["step"].as_u64().unwrap(),
                    row["kind"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    let rows = |step| (step, "result_set".to_owned());
    let refusal = (4, "expected_error".to_owned());
    assert_eq!(
        required(&[Engine::NovaRocks]),
        [rows(1), rows(3), refusal.clone()]
    );
    assert_eq!(required(&[Engine::Trino]), [rows(1), rows(2)]);
    assert_eq!(
        required(&[Engine::NovaRocks, Engine::Trino]),
        [rows(1), rows(2), rows(3), refusal]
    );
}

#[test]
fn the_frozen_criteria_follow_the_rules_and_the_owner_of_each_step() {
    let member = json!({"conditions":{},"bindings":{}});
    let facts = |directives: &[&str], sql: &str, args: &[&str]| {
        comparison(
            &member,
            &case(&[(directives, sql)]),
            &cli(args),
            &only(Engine::NovaRocks),
            "batch",
        )
        .unwrap()
    };
    let read = "SELECT a FROM t; SET SESSION x = 1; SELECT a FROM t ORDER BY a";
    let plain = facts(&[], read, &[]);
    assert_eq!(
        plain["steps"],
        json!([{
            "step": 1, "cleanup": false, "policy": {"owner":"trino"}, "float_epsilon": null,
            "rules": [
                {"statement":0,"ordered":false,"order_basis":"none","epsilon":null},
                {"statement":2,"ordered":true,"order_basis":"top_level_order_by","epsilon":null},
            ],
        }])
    );
    assert_eq!(plain, facts(&[], read, &[]));

    let explicit = facts(&["@order_sensitive=false"], read, &[]);
    assert_eq!(explicit["steps"][0]["rules"][1]["ordered"], false);
    assert_eq!(explicit["steps"][0]["rules"][1]["order_basis"], "explicit");
    let manual = facts(&[], read, &["--order-sensitive-default"]);
    assert_eq!(
        manual["steps"][0]["rules"][0]["order_basis"],
        "manual_default"
    );
    let owned = facts(&["@non_trino=rounds differently"], read, &[]);
    assert_eq!(
        owned["steps"][0]["policy"],
        json!({"owner":"novarocks","reason":"rounds differently"})
    );
    let epsilon = facts(&[], read, &["--float-epsilon", "0.5"]);
    assert_eq!(epsilon["steps"][0]["rules"][0]["epsilon"], 0.5);

    let criteria = [plain, explicit, manual, owned, epsilon]
        .map(|facts| facts["criteria_sha256"].as_str().unwrap().to_owned());
    assert_eq!(BTreeSet::from(criteria).len(), 5);
}

#[test]
fn a_written_result_file_is_named_from_the_repository_with_its_content() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("suite/result/case.result");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, "rows").unwrap();
    let mut evidence = CaseEvidence::default();
    evidence
        .record_golden_update(root.path(), &path, true)
        .unwrap();
    evidence
        .record_golden_update(root.path(), &path, false)
        .unwrap();
    let row = |change| json!({"path":"suite/result/case.result","change":change,"sha256":digest(b"rows")});
    assert_eq!(evidence.golden_updates, [row("created"), row("replaced")]);
    evidence
        .record_golden_update(&root.path().join("other"), &path, true)
        .unwrap();
    assert_eq!(evidence.golden_updates[2]["path"], json!(path));
}
