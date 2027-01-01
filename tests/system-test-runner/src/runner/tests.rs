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

//! Registry selection and dispatch validate the complete launch plan before resolving inputs.

mod neutral_root_prelaunch;
#[cfg(unix)]
mod observed_cleanup;
mod observed_presentation;
mod settlement;

use super::*;
use crate::scenario::{ScenarioFeatures, ScenarioFixture};

fn declarations_for_test(
    scenarios: &[Box<dyn Scenario>],
    only: &[String],
    report: Option<&Selection>,
    fallback: LaunchProfile,
) -> Result<serde_json::Value> {
    let explicit = only
        .iter()
        .map(|name| scenario_id(name))
        .collect::<Vec<_>>();
    let selection = if only.is_empty() {
        None
    } else {
        Some(expand_members(scenarios, &[], &explicit)?)
    };
    let report = report.or(selection.as_ref());
    let selected = ordered_scenarios(scenarios, report);
    let discovered = if report.is_none() {
        list_scenarios(scenarios, false)
    } else {
        selected.clone()
    };
    scenario_declarations(
        &discovered,
        report,
        &launch_batches(&selected, fallback),
        fallback,
    )
}

fn runnable_feature_scenarios<'a>(
    scenarios: &'a [Box<dyn Scenario>],
    report: &Selection,
) -> Vec<&'a dyn Scenario> {
    ordered_scenarios(scenarios, Some(report))
        .into_iter()
        .filter(|&scenario| paused_reason(scenario).is_none())
        .collect()
}

fn select<'a>(
    scenarios: &'a [Box<dyn Scenario>],
    names: &[String],
) -> Result<Vec<&'a dyn Scenario>> {
    if names.is_empty() {
        return Ok(list_scenarios(scenarios, true));
    }
    let ids = names
        .iter()
        .map(|name| scenario_id(name))
        .collect::<Vec<_>>();
    let report = expand_members(scenarios, &[], &ids)?;
    if let Some(paused) = report.paused.first() {
        bail!(
            "system scenario {} is disabled: {}",
            paused.id,
            paused.reason
        );
    }
    Ok(ordered_scenarios(scenarios, Some(&report)))
}

struct FeatureFixture {
    name: &'static str,
    features: ScenarioFeatures,
}

impl Scenario for FeatureFixture {
    fn name(&self) -> &'static str {
        self.name
    }

    fn features(&self) -> ScenarioFeatures {
        self.features
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration {
            owned_inputs: vec![novarocks_test_functional_catalog::OwnedInput {
                path: "tests/system-test-runner/src/scenarios/test_fixture.rs".into(),
                kind: novarocks_test_functional_catalog::InputKind::Container,
            }],
            paused_reason: match self.name {
                "connector/paimon-read-data" => Some("connector disabled"),
                _ => None,
            },
            ..Default::default()
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn run(&self, _: &mut ScenarioContext) -> Result<()> {
        panic!("feature listing and selection must not run a scenario")
    }
}

#[test]
fn declarations_cover_registry_flags_and_all_explicit_reasons() {
    let scenarios = crate::scenarios::all();
    let document =
        declarations_for_test(&scenarios, &[], None, LaunchProfile::FaultScenario).unwrap();
    assert!(document.get("selection").is_none());
    let entries = document["scenarios"].as_array().unwrap();
    assert_eq!(entries.len(), scenarios.len());
    for (entry, scenario) in entries.iter().zip(&scenarios) {
        assert_eq!(entry["name"], scenario.name());
        assert_eq!(
            entry["features"],
            serde_json::to_value(scenario.features()).unwrap()
        );
        assert_eq!(entry["explicit"], scenario.is_explicit_stage());
        assert_eq!(entry["paused"], paused_reason(scenario.as_ref()).is_some());
        assert!(
            !entry["owned_inputs"].as_array().unwrap().is_empty(),
            "{}",
            scenario.name()
        );
        let reference = serde_json::to_value(&scenario.declaration().reference_inputs).unwrap();
        if scenario.declaration().reference_inputs.is_empty() {
            assert!(entry["declaration"].get("reference_inputs").is_none());
        } else {
            assert_eq!(entry["declaration"]["reference_inputs"], reference);
        }
        if scenario.is_explicit_stage() {
            assert!(
                entry["declaration"]["heavy"]["detail"]
                    .as_str()
                    .is_some_and(|detail| !detail.is_empty()),
                "{}",
                scenario.name()
            );
        }
        if paused_reason(scenario.as_ref()).is_some() {
            assert!(
                entry["paused_reason"]
                    .as_str()
                    .is_some_and(|reason| !reason.is_empty())
            );
            assert_eq!(entry["default"], false);
            assert_eq!(
                declarations_for_test(
                    &scenarios,
                    &[scenario.name().into()],
                    None,
                    LaunchProfile::FaultScenario
                )
                .unwrap()["scenarios"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
    }
    assert!(
        declarations_for_test(
            &scenarios,
            &["missing".into()],
            None,
            LaunchProfile::FaultScenario
        )
        .is_err()
    );
}

#[test]
fn invalid_features_report_all_members_and_reasons() {
    let registry: Vec<Box<dyn Scenario>> = vec![
        Box::new(FeatureFixture {
            name: "fixture/missing",
            features: ScenarioFeatures::primary(""),
        }),
        Box::new(FeatureFixture {
            name: "fixture/unknown-and-duplicated",
            features: ScenarioFeatures {
                primary: "unknown-feature",
                secondary: &["unknown-feature", "limit", "limit"],
            },
        }),
    ];
    let error = validate_features(&registry).unwrap_err().to_string();
    for expected in [
        "system-scenario:fixture/missing: missing primary feature",
        "system-scenario:fixture/unknown-and-duplicated: unknown feature \"unknown-feature\"",
        "system-scenario:fixture/unknown-and-duplicated: duplicate feature \"unknown-feature\"",
        "system-scenario:fixture/unknown-and-duplicated: duplicate feature \"limit\"",
    ] {
        assert!(error.contains(expected), "{error}");
    }
}

struct SparkFixture {
    explicit: bool,
    fixture: ScenarioFixture,
}

impl Scenario for SparkFixture {
    fn name(&self) -> &'static str {
        "fixture/spark"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("limit")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container("src/scenarios/test_fixture.rs")
            .with_fixture(self.fixture)
    }

    fn is_explicit_stage(&self) -> bool {
        self.explicit
    }

    fn run(&self, _: &mut ScenarioContext) -> Result<()> {
        panic!("registry validation must not run a scenario")
    }
}

#[test]
fn only_an_explicit_scenario_may_depend_on_spark() {
    let validate = |explicit, fixture| {
        validate_features(&[Box::new(SparkFixture { explicit, fixture }) as Box<dyn Scenario>])
    };
    for fixture in [
        ScenarioFixture::PrivateRestWithSpark,
        ScenarioFixture::PrivatePaimonWithSpark,
    ] {
        validate(true, fixture).unwrap();
        let error = validate(false, fixture).unwrap_err().to_string();
        assert!(
            error.contains("default System scenario fixture/spark depends on Spark"),
            "{error}"
        );
    }
    validate(false, ScenarioFixture::PrivateRest).unwrap();
}

#[test]
fn feature_listing_keeps_explicit_and_paused_members_with_match_reasons() {
    let registry: Vec<Box<dyn Scenario>> = vec![
        Box::new(FeatureFixture {
            name: "fixture/both",
            features: ScenarioFeatures {
                primary: "limit",
                secondary: &["exchange.gather"],
            },
        }),
        Box::new(FeatureFixture {
            name: "connector/paimon-read-data",
            features: ScenarioFeatures::primary("paimon"),
        }),
        Box::new(FeatureFixture {
            name: "fixture/omitted",
            features: ScenarioFeatures::primary("cte"),
        }),
    ];
    validate_features(&registry).unwrap();
    let request = [
        "limit",
        "exchange.gather",
        "limit",
        "paimon",
        "table-function",
    ];
    let selected = expand_members(
        &registry,
        &request.map(str::to_owned),
        &[
            "system-scenario:fixture/both".into(),
            "system-scenario:fixture/omitted".into(),
        ],
    )
    .unwrap();
    let document = declarations_for_test(
        &registry,
        &[],
        Some(&selected),
        LaunchProfile::FaultScenario,
    )
    .unwrap();
    assert_eq!(document["scenarios"].as_array().unwrap().len(), 3);
    assert_eq!(document["scenarios"][0]["explicit"], true);
    assert_eq!(document["scenarios"][1]["paused"], true);
    assert_eq!(
        document["selection"]["members"][0],
        serde_json::json!({
            "id": "system-scenario:fixture/both",
            "explicit": true,
            "reasons": [
                { "feature": "limit", "role": "primary" },
                { "feature": "exchange.gather", "role": "secondary" },
            ],
        }),
    );
    assert_eq!(
        document["selection"]["paused"][0]["id"],
        "system-scenario:connector/paimon-read-data"
    );
    assert_eq!(
        document["selection"]["empty"],
        serde_json::json!([
            { "feature": "paimon", "reason": "all members paused" },
            { "feature": "table-function", "reason": "no members on this side" },
        ]),
    );
    let runnable = runnable_feature_scenarios(&registry, &selected);
    assert_eq!(
        runnable
            .iter()
            .map(|scenario| scenario.name())
            .collect::<Vec<_>>(),
        ["fixture/both", "fixture/omitted"]
    );
    assert_eq!(
        document["batch_requirements"],
        serde_json::json!([{
            "launch_profile": "fault-scenario",
            "members": ["system-scenario:fixture/both", "system-scenario:fixture/omitted"]
        }])
    );
    assert!(expand_members(&registry, &[], &["system-scenario:fixture/missing".into()]).is_err());
}

#[test]
fn registry_limit_and_gather_selection_excludes_neighbors() {
    let scenarios = crate::scenarios::all();
    let selected =
        expand_members(&scenarios, &["limit".into(), "exchange.gather".into()], &[]).unwrap();
    let mut names = runnable_feature_scenarios(&scenarios, &selected)
        .into_iter()
        .map(Scenario::name)
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "connector/iceberg-cold-projection",
            "limit/distributed-stages",
            "limit/zero-before-sender-create"
        ]
    );
}

#[test]
fn definitions_preserve_member_and_container_ownership() {
    let scenarios = crate::scenarios::all();
    let declarations =
        declarations_for_test(&scenarios, &[], None, LaunchProfile::FaultScenario).unwrap();
    let entries = declarations["scenarios"].as_array().unwrap();
    for (name, module, kind) in [
        (
            "limit/distributed-stages",
            "query_lifecycle/distributed_limit.rs",
            "member",
        ),
        (
            "limit/zero-before-sender-create",
            "query_lifecycle/limit_zero.rs",
            "member",
        ),
        (
            "task-lifecycle/distributed-baseline",
            "query_lifecycle.rs",
            "container",
        ),
        (
            "deployment/role-directories-trino-484",
            "role_directories.rs",
            "container",
        ),
        (
            "deployment/role-health-trino-484",
            "role_directories/health.rs",
            "member",
        ),
        (
            "trino-interop/encoding-conformance",
            "trino_interop.rs",
            "container",
        ),
    ] {
        let entry = entries.iter().find(|entry| entry["name"] == name).unwrap();
        let definition = serde_json::json!({
            "path": format!("tests/system-test-runner/src/scenarios/{module}"),
            "kind": kind,
        });
        assert_eq!(entry["owned_inputs"][0], definition, "{name}");
    }
}

#[test]
fn union_batches_apply_only_owner_required_profiles() {
    let scenarios = crate::scenarios::all();
    let names = [
        "limit/distributed-stages",
        "query-output/typed-layout",
        "limit/zero-before-sender-create",
    ];
    let selected = names.map(|name| {
        scenarios
            .iter()
            .find(|scenario| scenario.name() == name)
            .unwrap()
            .as_ref()
    });
    let batches = launch_batches(&selected, LaunchProfile::Performance);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].profile, LaunchProfile::FaultScenario);
    assert_eq!(batches[0].scenarios[0].name(), names[0]);
    assert_eq!(batches[0].scenarios[1].name(), names[2]);
    assert_eq!(batches[1].profile, LaunchProfile::Performance);
    assert_eq!(batches[1].scenarios[0].name(), names[1]);
}

#[test]
fn readonly_preflight_runs_no_program_or_fixture() {
    let root = tempfile::tempdir().unwrap();
    let binary = root.path().join("not-an-executable");
    let template = root.path().join("role-template");
    let artifacts = root.path().join("artifacts");
    fs::write(&binary, "fake binary").unwrap();
    fs::create_dir_all(template.join("fe")).unwrap();
    fs::create_dir_all(template.join("be")).unwrap();
    for (cluster_size, valid) in [("2", false), ("3", true)] {
        let cli = Cli::parse(
            [
                "--check-run-inputs",
                "--member",
                "system-scenario:task-lifecycle/distributed-baseline",
                "--binary",
                binary.to_str().unwrap(),
                "--role-template-dir",
                template.to_str().unwrap(),
                "--artifact-root",
                artifacts.to_str().unwrap(),
                "--cluster-size",
                cluster_size,
            ]
            .map(str::to_owned),
        )
        .unwrap();
        let result = run_dispatch_with_reference_resolver(
            cli,
            crate::build_information::BuildInformation::fixture(),
            |_, _| panic!("preflight must not run reference resolution"),
        );
        if valid {
            result.unwrap();
        } else {
            assert!(format!("{:#}", result.unwrap_err()).contains("requires 3 workers"));
        }
        assert!(!artifacts.exists());
    }
}

#[test]
fn registry_listing_preserves_default_selection_and_explicit_opt_in() {
    let scenarios = crate::scenarios::all();
    let all = list_scenarios(&scenarios, false);
    let defaults = list_scenarios(&scenarios, true);
    let names = |selected: &[&dyn Scenario]| {
        selected
            .iter()
            .map(|scenario| scenario.name())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&defaults),
        names(&select(&scenarios, &[]).expect("default selection"))
    );
    assert_eq!(
        names(&all),
        scenarios
            .iter()
            .map(|scenario| scenario.name())
            .collect::<Vec<_>>()
    );
    assert!(!defaults.is_empty());
    assert!(
        defaults
            .iter()
            .all(|scenario| !scenario.is_explicit_stage())
    );
    let explicit = all
        .iter()
        .filter(|scenario| scenario.is_explicit_stage())
        .collect::<Vec<_>>();
    assert!(!explicit.is_empty());
    assert_eq!(all.len(), defaults.len() + explicit.len());
    for scenario in explicit {
        assert!(!names(&defaults).contains(&scenario.name()));
        if let Some(reason) = paused_reason(*scenario) {
            let error = select(&scenarios, &[scenario.name().to_string()])
                .err()
                .expect("disabled scenario must refuse explicit selection");
            assert!(error.to_string().contains(reason));
            continue;
        }
        let selected = select(&scenarios, &[scenario.name().to_string()]).expect("explicit opt-in");
        assert_eq!(names(&selected), vec![scenario.name()]);
    }
}

#[test]
fn paimon_and_cross_catalog_consumers_stay_explicit_and_selectable() {
    let scenarios = crate::scenarios::all();
    let defaults = list_scenarios(&scenarios, true);
    let expected = [
        "catalog-planning/direct-and-proxied-connector-rows",
        "query-cancel/held-iceberg-read",
        "catalog-planning/worker-memory-refusal-and-recovery",
        "catalog-planning/independent-progress-during-held-read",
        "catalog/connector-read-queued-progress",
        "scan/producer-readiness",
        "query-cancel/held-scan-producer",
    ];
    let mut consumers = std::collections::BTreeSet::new();
    for scenario in scenarios
        .iter()
        .filter(|s| s.name().contains("paimon") || expected.contains(&s.name()))
    {
        let name = scenario.name();
        assert!(consumers.insert(name));
        assert!(scenario.is_explicit_stage(), "{name}");
        assert!(scenario.declaration().heavy.is_some(), "{name}");
        assert!(!defaults.iter().any(|s| s.name() == name));
        assert_eq!(
            select(&scenarios, &[name.to_owned()]).unwrap()[0].name(),
            name
        );
    }
    for name in expected.into_iter().chain([
        "connector/paimon-hms",
        "connector/paimon-read-data",
        "connector/paimon-system-tables",
        "connector/paimon-pushdown",
    ]) {
        assert!(consumers.contains(name), "{name}");
    }
}

#[test]
fn empty_registry_rejects_unknown_selector() {
    assert!(select(&[], &["missing".to_string()]).is_err());
}

#[test]
fn default_selection_excludes_external_fixture_scenarios() {
    let scenarios = crate::scenarios::all();
    let selected = select(&scenarios, &[]).expect("select default system baseline");
    assert!(
        selected.iter().all(|scenario| {
            scenario.name() != "coordinator-lifecycle/blue-green-session-cutover"
        })
    );
    assert!(
        select(
            &scenarios,
            &["coordinator-lifecycle/blue-green-session-cutover".to_string()]
        )
        .expect("select explicit blue/green scenario")
        .iter()
        .any(|scenario| scenario.name() == "coordinator-lifecycle/blue-green-session-cutover")
    );
}

struct DispatchFixture {
    name: &'static str,
    workers: usize,
    profile: Option<LaunchProfile>,
    references: &'static [ReferenceInput],
}

impl Scenario for DispatchFixture {
    fn name(&self) -> &'static str {
        self.name
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("limit")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::default()
            .with_workers(self.workers)
            .with_references(self.references)
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.profile
    }

    fn configure_launch_profile(&self, _: LaunchProfile) {
        panic!("dispatch did not reach execution preparation")
    }

    fn run(&self, _: &mut ScenarioContext) -> Result<()> {
        panic!("dispatch did not reach scenario execution")
    }
}

fn dispatch_cli(root: &Path, selection: &[&str]) -> Cli {
    let binary = root.join("binary");
    let config = root.join("config");
    fs::write(&binary, "not an executable").unwrap();
    fs::create_dir_all(config.join("fe")).unwrap();
    fs::create_dir_all(config.join("be")).unwrap();
    Cli::parse(
        selection
            .iter()
            .copied()
            .chain([
                "--binary",
                binary.to_str().unwrap(),
                "--role-template-dir",
                config.to_str().unwrap(),
                "--artifact-root",
                root.to_str().unwrap(),
                "--launch-profile",
                "performance",
            ])
            .map(str::to_owned),
    )
    .unwrap()
}

#[test]
fn both_exact_spellings_preflight_later_profiles_before_the_resolver() {
    let registry: Vec<Box<dyn Scenario>> = vec![
        Box::new(DispatchFixture {
            name: "fixture/first",
            workers: 3,
            profile: Some(LaunchProfile::FaultScenario),
            references: &[ReferenceInput::TrinoImage],
        }),
        Box::new(DispatchFixture {
            name: "fixture/second",
            workers: 2,
            profile: None,
            references: &[],
        }),
    ];
    for args in [
        ["--only", "fixture/first", "--only", "fixture/second"],
        [
            "--member",
            "system-scenario:fixture/first",
            "--member",
            "system-scenario:fixture/second",
        ],
    ] {
        for check in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut cli = dispatch_cli(root.path(), &args);
            cli.check_run_inputs = check;
            let error = run_with_registry(
                cli,
                crate::build_information::BuildInformation::fixture(),
                &registry,
                |_, _| panic!("every selected profile must pass before reference resolution"),
            )
            .unwrap_err();
            let error = format!("{error:#}");
            assert!(
                error.contains("fixture/second") && error.contains("requires 2 workers"),
                "{error}"
            );
            assert!(!root.path().join("system-invocation.json").exists());
            assert!(!root.path().join("fixture-first").exists());
        }
    }
}

#[test]
fn resolution_failure_preserves_a_single_ordered_journal_before_every_launch() {
    use ReferenceInput::{TrinoImage, TrinoJdbcDriver};
    let registry: Vec<Box<dyn Scenario>> = vec![
        Box::new(DispatchFixture {
            name: "fixture/ordinary",
            workers: 3,
            profile: None,
            references: &[TrinoImage, TrinoJdbcDriver],
        }),
        Box::new(DispatchFixture {
            name: "fixture/fixed",
            workers: 3,
            profile: Some(LaunchProfile::FaultScenario),
            references: &[TrinoImage],
        }),
    ];
    for args in [
        [
            "--only",
            "fixture/fixed",
            "--only",
            "fixture/ordinary",
            "--only",
            "fixture/fixed",
        ],
        [
            "--member",
            "system-scenario:fixture/fixed",
            "--member",
            "system-scenario:fixture/ordinary",
            "--member",
            "system-scenario:fixture/fixed",
        ],
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut calls = 0;
        let error = run_with_registry(
            dispatch_cli(root.path(), &args),
            crate::build_information::BuildInformation::fixture(),
            &registry,
            |_, needed| {
                calls += 1;
                assert_eq!(*needed, BTreeSet::from([TrinoImage, TrinoJdbcDriver]));
                bail!("original reference resolution failed")
            },
        )
        .unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(error.to_string(), "original reference resolution failed");
        let journal: serde_json::Value =
            serde_json::from_slice(&fs::read(root.path().join("system-invocation.json")).unwrap())
                .unwrap();
        assert_eq!(journal["failure_phase"], "reference-resolution");
        assert_eq!(
            journal["batches"],
            serde_json::json!([
                {"launch_profile": "fault-scenario", "members": ["system-scenario:fixture/fixed"]},
                {"launch_profile": "performance", "members": ["system-scenario:fixture/ordinary"]},
            ])
        );
        for member in journal["members"].as_array().unwrap() {
            assert_eq!(member["state"], "not-started");
        }
        assert!(!root.path().join("fixture-fixed").exists());
        assert!(!root.path().join("fixture-ordinary").exists());
    }
}

#[test]
fn listing_options_never_resolve_reference_inputs() {
    for args in [
        &["--list"][..],
        &["--list-default"],
        &["--list-declarations"],
        &["--list-declarations", "--feature", "trino.interop"],
    ] {
        let cli = Cli::parse(args.iter().map(|arg| (*arg).to_owned())).unwrap();
        run_dispatch_with_reference_resolver(
            cli,
            crate::build_information::BuildInformation::fixture(),
            |_, _| panic!("listing must not resolve reference inputs"),
        )
        .unwrap();
    }
}

#[test]
fn paused_and_unknown_feature_runs_do_not_bind_runtime_inputs() {
    let cli = Cli::parse(["--feature", "paimon"].map(str::to_owned)).unwrap();
    run_with_registry(
        cli,
        crate::build_information::BuildInformation::fixture(),
        &[Box::new(FeatureFixture {
            name: "connector/paimon-read-data",
            features: ScenarioFeatures::primary("paimon"),
        })],
        |_, _| panic!("paused feature selection must not resolve reference inputs"),
    )
    .unwrap();
    let cli = Cli::parse(["--feature", "unknown-feature"].map(str::to_owned)).unwrap();
    let error = run_dispatch_with_reference_resolver(
        cli,
        crate::build_information::BuildInformation::fixture(),
        |_, _| panic!("unknown feature must not resolve reference inputs"),
    )
    .unwrap_err();
    assert!(error.to_string().contains("unknown requested feature"));
}

#[test]
fn default_selection_accepts_the_default_launch_inputs() {
    let scenarios = crate::scenarios::all();
    for scenario in select(&scenarios, &[]).expect("select default system baseline") {
        assert!(
            !matches!(
                scenario.declaration().fixture,
                ScenarioFixture::PrivateRest | ScenarioFixture::PublicationRest
            ),
            "default scenario {} requires private MinIO",
            scenario.name()
        );
        scenario
            .validate_runner_inputs(novarocks_cluster_harness::LaunchProfile::FaultScenario)
            .unwrap_or_else(|error| panic!("default scenario {}: {error:#}", scenario.name()));
    }
}
