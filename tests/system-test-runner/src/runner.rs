use crate::cli::Cli;
use crate::config::RunnerConfig;
use crate::invocation::{SystemInvocation, artifact_directory, profile_name, scenario_id};
use crate::scenario::{Scenario, ScenarioContext, ScenarioContextParams, ScenarioEvidenceOutcome};
use crate::scenario_settlement::ScenarioSettlement;
use crate::scenarios;
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::fixture_run::{FixtureBudgetExpired, RunBudget};
use novarocks_cluster_harness::reference_inputs::{self, ReferenceInput, ResolvedReference};
use novarocks_cluster_harness::{CrossProcessCluster, CrossProcessClusterOptions, LaunchProfile};
use novarocks_test_functional_catalog::{InputKind, Member, Selection, catalog};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

pub fn run(cli: Cli, build: crate::build_information::BuildInformation) -> Result<()> {
    run_dispatch(cli, build)
}

fn run_dispatch(cli: Cli, build: crate::build_information::BuildInformation) -> Result<()> {
    run_dispatch_with_reference_resolver(cli, build, reference_inputs::resolve_until)
}

fn run_dispatch_with_reference_resolver(
    cli: Cli,
    build: crate::build_information::BuildInformation,
    resolver: impl FnOnce(&Path, &BTreeSet<ReferenceInput>, &RunBudget) -> Result<ResolvedReference>,
) -> Result<()> {
    let scenarios = scenarios::all();
    validate_features(&scenarios)?;
    let selection = cli
        .has_functional_selectors()
        .then(|| expand_members(&scenarios, &cli.features, &cli.members))
        .transpose()?;
    if cli.list_declarations {
        println!(
            "{}",
            serde_json::to_string(&scenario_declarations(
                &scenarios,
                &cli.only,
                selection.as_ref(),
                cli.launch_profile,
            )?)?
        );
        return Ok(());
    }
    if cli.list || cli.list_default {
        for scenario in list_scenarios(&scenarios, cli.list_default)? {
            if let Some(reason) = scenarios::disabled_reason(scenario.name()) {
                println!("{} [DISABLED: {reason}]", scenario.name());
            } else {
                println!("{}", scenario.name());
            }
        }
        return Ok(());
    }
    let selected = if let Some(selection) = &selection {
        println!("{}", serde_json::json!({ "selection": selection }));
        let selected = runnable_feature_scenarios(&scenarios, selection);
        if selected.is_empty() {
            return Ok(());
        }
        selected
    } else {
        let selected = select(&scenarios, &cli.only)?;
        if selected.is_empty() {
            bail!("no system scenarios are registered");
        }
        selected
    };
    let mut config = RunnerConfig::from_cli(&cli, build)?;
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let batches = launch_batches(&selected, cli.launch_profile, selection.is_some());
    let check_static = selection.is_some() || cli.check_run_inputs;
    validate_run_inputs(&batches, &config, check_static)?;
    if cli.check_run_inputs {
        reference_inputs::check_static_inputs(&repository, &selected_reference_inputs(&selected))?;
    }
    if cli.check_run_inputs {
        return Ok(());
    }
    let mut invocation = selection
        .as_ref()
        .map(|_| {
            SystemInvocation::begin(
                &config.artifact_root,
                cli.fixture_budget_secs,
                &config.fixture_budget,
                batches
                    .iter()
                    .map(|batch| (batch.profile, batch.scenarios.clone())),
            )
        })
        .transpose()?;
    config.reference = match resolve_selected_reference(
        &selected,
        &repository,
        &config.fixture_budget,
        resolver,
    ) {
        Ok(reference) => reference,
        Err(error) => {
            if let Some(invocation) = &mut invocation {
                invocation.finish(Some("reference-resolution"))?;
            }
            return Err(error);
        }
    };
    let mut batch_config = config.clone();
    let mut index = 0;
    for batch in batches {
        batch_config.launch_profile = batch.profile;
        for scenario in batch.scenarios {
            if let Err(error) = batch_config.fixture_budget.check_work() {
                if let Some(invocation) = &mut invocation {
                    invocation.finish(Some("work-budget"))?;
                }
                return Err(error.context(format!(
                    "System invocation work budget exhausted before {}",
                    scenario.name()
                )));
            }
            let dispatch = invocation.as_mut().map(|record| (record, index));
            let result = run_one(scenario, &batch_config, dispatch);
            if let Some(invocation) = &mut invocation {
                if result.is_err() {
                    invocation.finish(Some("scenario"))?;
                }
            }
            result?;
            index += 1;
        }
    }
    if let Some(invocation) = &mut invocation {
        invocation.finish(None)?;
    }
    Ok(())
}

struct LaunchBatch<'a> {
    profile: LaunchProfile,
    scenarios: Vec<&'a dyn Scenario>,
}

fn launch_batches<'a>(
    selected: &[&'a dyn Scenario],
    ordinary: LaunchProfile,
    functional_selection: bool,
) -> Vec<LaunchBatch<'a>> {
    let mut batches: Vec<LaunchBatch<'a>> = Vec::new();
    for &scenario in selected {
        let profile = effective_profile(scenario, ordinary, functional_selection);
        if let Some(batch) = batches.iter_mut().find(|batch| batch.profile == profile) {
            batch.scenarios.push(scenario);
        } else {
            batches.push(LaunchBatch {
                profile,
                scenarios: vec![scenario],
            });
        }
    }
    batches
}

fn effective_profile(
    scenario: &dyn Scenario,
    ordinary: LaunchProfile,
    functional_selection: bool,
) -> LaunchProfile {
    if functional_selection {
        scenario.required_launch_profile().unwrap_or(ordinary)
    } else {
        ordinary
    }
}

fn validate_run_inputs(
    batches: &[LaunchBatch<'_>],
    config: &RunnerConfig,
    check_static: bool,
) -> Result<()> {
    if check_static {
        let contents = fs::read_to_string(&config.base_config_path)
            .context("read System base configuration")?;
        let settings = contents
            .parse::<toml::Value>()
            .context("parse System base configuration")?;
        anyhow::ensure!(
            settings
                .get("state_store")
                .is_some_and(toml::Value::is_table),
            "cross-process FE config requires [state_store]"
        );
    }
    for batch in batches {
        for scenario in &batch.scenarios {
            scenario
                .validate_runner_inputs(batch.profile)
                .with_context(|| format!("validate runner inputs for {}", scenario.name()))?;
            if check_static {
                scenario
                    .check_static_run_inputs(config.cluster_size, &config.fixture_budget)
                    .with_context(|| format!("check static run inputs for {}", scenario.name()))?;
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_features(scenarios: &[Box<dyn Scenario>]) -> Result<()> {
    let violations = scenarios
        .iter()
        .flat_map(|scenario| {
            let features = scenario.features();
            catalog()
                .member_violations(Some(features.primary), features.secondary.iter().copied())
                .into_iter()
                .map(|violation| format!("{}: {violation}", scenario_id(scenario.name())))
        })
        .collect::<Vec<_>>();
    anyhow::ensure!(
        violations.is_empty(),
        "invalid System feature declarations:\n{}",
        violations.join("\n")
    );
    Ok(())
}

fn expand_members(
    scenarios: &[Box<dyn Scenario>],
    features: &[String],
    members: &[String],
) -> Result<Selection> {
    Selection::expand(
        features,
        members,
        scenarios.iter().map(|scenario| {
            let features = scenario.features();
            Member {
                id: scenario_id(scenario.name()),
                primary: features.primary,
                secondary: features.secondary.to_vec(),
                paused_reason: scenarios::disabled_reason(scenario.name()),
            }
        }),
    )
}

fn feature_member_ids(selection: &Selection) -> BTreeSet<&str> {
    selection
        .members
        .iter()
        .map(|member| member.id.as_str())
        .collect()
}

fn runnable_feature_scenarios<'a>(
    scenarios: &'a [Box<dyn Scenario>],
    selection: &Selection,
) -> Vec<&'a dyn Scenario> {
    let members = feature_member_ids(selection);
    scenarios
        .iter()
        .filter(|scenario| {
            members.contains(scenario_id(scenario.name()).as_str())
                && scenarios::disabled_reason(scenario.name()).is_none()
        })
        .map(Box::as_ref)
        .collect()
}

fn resolve_selected_reference(
    selected: &[&dyn Scenario],
    repository: &Path,
    budget: &RunBudget,
    resolver: impl FnOnce(&Path, &BTreeSet<ReferenceInput>, &RunBudget) -> Result<ResolvedReference>,
) -> Result<ResolvedReference> {
    let needed = selected_reference_inputs(selected);
    if needed.is_empty() {
        return Ok(ResolvedReference::default());
    }
    resolver(repository, &needed, budget)
}

fn selected_reference_inputs(selected: &[&dyn Scenario]) -> BTreeSet<ReferenceInput> {
    selected
        .iter()
        .flat_map(|scenario| scenario.reference_inputs().iter().copied())
        .collect()
}

fn list_scenarios(
    scenarios: &[Box<dyn Scenario>],
    defaults_only: bool,
) -> Result<Vec<&dyn Scenario>> {
    if defaults_only {
        select(scenarios, &[])
    } else {
        Ok(scenarios.iter().map(|scenario| scenario.as_ref()).collect())
    }
}

fn scenario_declarations(
    scenarios: &[Box<dyn Scenario>],
    only: &[String],
    selection: Option<&Selection>,
    ordinary_profile: LaunchProfile,
) -> Result<serde_json::Value> {
    for requested in only {
        anyhow::ensure!(
            scenarios
                .iter()
                .any(|scenario| scenario.name() == requested),
            "unknown system scenario {requested}"
        );
    }
    let member_ids = selection.map(feature_member_ids);
    let mut owned_paths = BTreeMap::new();
    let entries = scenarios
        .iter()
        .filter(|scenario| {
            if let Some(members) = &member_ids {
                members.contains(scenario_id(scenario.name()).as_str())
            } else {
                only.is_empty() || only.iter().any(|requested| requested == scenario.name())
            }
        })
        .map(|scenario| {
            let paused_reason = scenarios::disabled_reason(scenario.name());
            let mut declaration = scenario.declaration();
            declaration.reference_inputs = scenario.reference_inputs().to_vec();
            anyhow::ensure!(
                !declaration.owned_inputs.is_empty(),
                "System scenario {} has no definition input",
                scenario.name()
            );
            for input in &declaration.owned_inputs {
                if let Some((kind, name)) =
                    owned_paths.insert(input.path.clone(), (input.kind, scenario.name()))
                {
                    anyhow::ensure!(
                        kind == input.kind,
                        "System definition input {} has conflicting kinds",
                        input.path
                    );
                    anyhow::ensure!(
                        kind != InputKind::Member || name == scenario.name(),
                        "System member input {} is shared by {name} and {}",
                        input.path,
                        scenario.name()
                    );
                }
            }
            Ok(serde_json::json!({
                "id": scenario_id(scenario.name()),
                "name": scenario.name(),
                "default": !scenario.is_explicit_stage() && paused_reason.is_none(),
                "explicit": scenario.is_explicit_stage(),
                "paused": paused_reason.is_some(),
                "paused_reason": paused_reason,
                "features": scenario.features(),
                "owned_inputs": declaration.owned_inputs,
                "launch_profile": profile_name(effective_profile(
                    scenario.as_ref(), ordinary_profile, true,
                )),
                "declaration": declaration,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut document = serde_json::json!({"schema": 1, "scenarios": entries});
    if let Some(selection) = selection {
        document["selection"] = serde_json::to_value(selection)?;
        let active = runnable_feature_scenarios(scenarios, selection);
        document["batch_requirements"] = serde_json::Value::Array(
            launch_batches(&active, ordinary_profile, true)
                .into_iter()
                .map(|batch| {
                    serde_json::json!({
                        "launch_profile": profile_name(batch.profile),
                        "members": batch.scenarios.iter()
                            .map(|scenario| scenario_id(scenario.name()))
                            .collect::<Vec<_>>(),
                    })
                })
                .collect(),
        );
    }
    Ok(document)
}

fn select<'a>(
    scenarios: &'a [Box<dyn Scenario>],
    only: &[String],
) -> Result<Vec<&'a dyn Scenario>> {
    if only.is_empty() {
        return Ok(scenarios
            .iter()
            .filter(|scenario| {
                !scenario.is_explicit_stage()
                    && scenarios::disabled_reason(scenario.name()).is_none()
            })
            .map(|scenario| scenario.as_ref())
            .collect());
    }
    let mut selected = Vec::with_capacity(only.len());
    for requested in only {
        let scenario = scenarios
            .iter()
            .find(|scenario| scenario.name() == requested)
            .map(|scenario| scenario.as_ref())
            .with_context(|| format!("unknown system scenario {requested}"))?;
        if let Some(reason) = scenarios::disabled_reason(scenario.name()) {
            bail!("system scenario {requested} is disabled: {reason}");
        }
        selected.push(scenario);
    }
    Ok(selected)
}

fn run_one(
    scenario: &dyn Scenario,
    config: &RunnerConfig,
    mut dispatch: Option<(&mut SystemInvocation<'_>, usize)>,
) -> Result<()> {
    if let Some(reason) = scenarios::disabled_reason(scenario.name()) {
        bail!("system scenario {} is disabled: {reason}", scenario.name());
    }
    if let Some((invocation, index)) = &mut dispatch {
        invocation.member_started(*index)?;
    }
    let scenario_root = config
        .artifact_root
        .join(artifact_directory(scenario.name()));
    fs::create_dir_all(&scenario_root)
        .with_context(|| format!("create scenario artifact root {}", scenario_root.display()))?;
    let settlement = ScenarioSettlement::new(scenario.name(), &scenario_root)?;
    if !scenario.reference_inputs().is_empty() {
        settlement.record_reference(
            &config
                .reference
                .subset(&scenario.reference_inputs().iter().copied().collect()),
        )?;
    }
    let result = run_one_inner(scenario, config, scenario_root, &settlement, &mut dispatch);
    let result = match settlement.write() {
        Ok(()) => result,
        Err(error) => {
            let bounded = result
                .as_ref()
                .err()
                .is_some_and(|error| observed_failure_presentation(error).is_some());
            finish_prelaunch_scenario(bounded, result.err(), Err(error), Ok(()))
        }
    };
    if let Some((invocation, index)) = dispatch {
        invocation.member_finished(index, result.is_ok(), settlement.published_registrations())?;
    }
    result
}

fn run_one_inner(
    scenario: &dyn Scenario,
    config: &RunnerConfig,
    scenario_root: std::path::PathBuf,
    settlement: &ScenarioSettlement,
    dispatch: &mut Option<(&mut SystemInvocation<'_>, usize)>,
) -> Result<()> {
    if let Some(reason) = scenarios::disabled_reason(scenario.name()) {
        bail!("system scenario {} is disabled: {reason}", scenario.name());
    }
    let bounded_binding = false;
    let preparation_budget = (|| -> Result<_> {
        config.fixture_budget.check_work()?;
        Ok(std::time::Instant::now()
            .checked_add(config.timeout)
            .context("system original scenario deadline overflow")?)
    })();
    let member_deadline = match preparation_budget {
        Ok(deadline) => deadline,
        Err(error) => {
            if error.is::<FixtureBudgetExpired>()
                && let Some((invocation, index)) = &mut *dispatch
            {
                invocation.member_deadline_reached(*index);
            }
            return finish_prelaunch_scenario(
                bounded_binding,
                Some(error),
                Ok(()),
                settlement.teardown(scenario),
            );
        }
    };
    let side_deadline = config.fixture_budget.work_deadline();
    let scenario_deadline = side_deadline.min(member_deadline);
    if let Some((invocation, index)) = &mut *dispatch
        && let Err(error) = invocation.member_deadline(
            *index,
            scenario_deadline,
            if side_deadline <= member_deadline {
                "work-budget"
            } else {
                "scenario-timeout"
            },
        )
    {
        return finish_prelaunch_scenario(
            bounded_binding,
            Some(error),
            Ok(()),
            settlement.teardown(scenario),
        );
    }
    let scenario_budget = config
        .fixture_budget
        .clone()
        .with_work_deadline_limit(scenario_deadline);
    let launch_config =
        match scenario.launch_config_with_fixture_run(&scenario_root, &scenario_budget) {
            Ok(config) => config,
            Err(error) => {
                if error.is::<FixtureBudgetExpired>()
                    && let Some((invocation, index)) = &mut *dispatch
                {
                    invocation.member_deadline_reached(*index);
                }
                return finish_prelaunch_scenario(
                    bounded_binding,
                    Some(error),
                    Ok(()),
                    settlement.teardown(scenario),
                );
            }
        };
    settlement.launch_config_succeeded();
    if let Some((invocation, index)) = dispatch
        && let Err(error) = invocation.member_resources(*index)
    {
        return finish_prelaunch_scenario(
            bounded_binding,
            Some(error),
            Ok(()),
            settlement.teardown(scenario),
        );
    }
    let root_observation_clock = match scenario.root_observation_deadline() {
        Ok(clock) => clock,
        Err(error) => {
            return finish_prelaunch_scenario(
                bounded_binding,
                Some(error),
                Ok(()),
                settlement.teardown(scenario),
            );
        }
    };
    let bounded_original = root_observation_clock.is_some();
    let original_deadline = root_observation_clock.map_or(scenario_deadline, |deadline| {
        deadline.min(scenario_deadline)
    });
    if original_deadline < scenario_deadline
        && let Some((invocation, index)) = &mut *dispatch
        && let Err(error) =
            invocation.member_deadline(*index, original_deadline, "original-observation")
    {
        return finish_prelaunch_scenario(
            bounded_original,
            Some(error),
            Ok(()),
            settlement.teardown(scenario),
        );
    }

    if bounded_original
        && (config.launch_profile != novarocks_cluster_harness::LaunchProfile::FaultScenario
            || config.cluster_size != 3)
    {
        return finish_observed_scenario(
            Some(anyhow::anyhow!(
                "original root observation requires fault-scenario 1FE+3BE before role launch"
            )),
            Ok(()),
            settlement.teardown(scenario),
        );
    }
    let test_sessions = match scenario.test_session_plan(
        &launch_config,
        &scenario_root,
        config.cluster_size,
        original_deadline,
    ) {
        Ok(plan) => plan,
        Err(error) => {
            return finish_prelaunch_scenario(
                bounded_original,
                Some(error),
                Ok(()),
                settlement.teardown(scenario),
            );
        }
    };

    let cluster_options = CrossProcessClusterOptions {
        binary: config.binary.clone(),
        base_config_path: config.base_config_path.clone(),
        // Reports and the retained scenario evidence live at `scenario_root`.
        // The harness may remove only this disposable child directory after a
        // successful scenario, while a failure keeps it for log inspection.
        runtime_root: scenario_root.join("runtime"),
        cluster_size: config.cluster_size,
        launch_profile: config.launch_profile,
        startup_timeout: config.timeout,
        child_environment: launch_config.child_environment,
        config_overlay: launch_config.config_overlay,
        rpc_trust_fixture: launch_config.rpc_trust_fixture,
    };
    if bounded_original
        && test_sessions.is_none()
        && (launch_config.rpc_root_reply_fault.is_some()
            || !launch_config
                .fault_proxies
                .backend_retained_byte_limits
                .is_empty())
    {
        return finish_observed_scenario(
            Some(anyhow::anyhow!(
                "original source requires direct original roles"
            )),
            Ok(()),
            settlement.teardown(scenario),
        );
    }
    settlement.cluster_launch_attempted();
    let prepared_check =
        |_artifact: &novarocks_cluster_harness::EffectiveLaunchConfigEvidence| -> Result<()> {
            anyhow::ensure!(
                std::time::Instant::now() < original_deadline,
                "original system preparation deadline expired"
            );
            anyhow::ensure!(
                std::time::Instant::now() < original_deadline,
                "original system preparation completion was late"
            );
            Ok(())
        };
    let handle = CrossProcessCluster::launch_with_fixture_budget(
        cluster_options,
        test_sessions,
        launch_config.fault_proxies,
        launch_config.rpc_root_reply_fault,
        Some(&prepared_check),
        None,
        scenario_budget.clone().with_work_deadline_limit(
            launch_config
                .startup_deadline
                .map_or(original_deadline, |deadline| {
                    deadline.min(original_deadline)
                }),
        ),
    )
    .with_context(|| format!("launch system scenario {}", scenario.name()));
    let handle = match handle {
        Ok(handle) => handle,
        Err(error) => {
            settlement.cluster_launch_failed(&error);
            if bounded_original {
                return finish_observed_scenario(
                    Some(error),
                    Ok(()),
                    settlement.teardown(scenario),
                );
            }
            return match settlement.teardown(scenario) {
                Ok(()) => Err(error),
                Err(teardown) => Err(anyhow::anyhow!(
                    "{error:#}; fixture teardown failed: {teardown:#}"
                )),
            };
        }
    };
    settlement.cluster_launched();
    let mut context = ScenarioContext::new(ScenarioContextParams {
        reference: config
            .reference
            .subset(&scenario.reference_inputs().iter().copied().collect()),
        name: scenario.name(),
        handle,
        scenario_root,
        timeout: config.timeout,
        original_deadline,
        fixture_budget: scenario_budget.with_work_deadline_limit(original_deadline),
        binary: config.binary.clone(),
        base_config_path: config.base_config_path.clone(),
        cluster_size: config.cluster_size,
        launch_profile: config.launch_profile,
        build: config.build,
    });
    context.action("cluster launched and topology barrier passed");
    let result = scenario.run(&mut context).and_then(|()| {
        if std::time::Instant::now() >= original_deadline {
            return Err(FixtureBudgetExpired.into());
        }
        Ok(())
    });
    if let Err(error) = &result {
        if error.is::<FixtureBudgetExpired>()
            && let Some((invocation, index)) = &mut *dispatch
        {
            invocation.member_deadline_reached(*index);
        }
        context.retain_artifacts();
        let evidence_path = match context.write_evidence(ScenarioEvidenceOutcome::Failed) {
            Ok(path) => path.display().to_string(),
            Err(_) if bounded_original => {
                "unavailable (original source evidence write failed)".to_string()
            }
            Err(evidence_error) => format!("unavailable ({evidence_error:#})"),
        };
        eprintln!(
            "scenario={} failed; actions={:?}; runtime_dir={}; evidence={}; diagnostics={}",
            context.name(),
            context.actions(),
            context.runtime_dir().display(),
            evidence_path,
            context.diagnostics()
        );
        let launch_profile = match config.launch_profile {
            novarocks_cluster_harness::LaunchProfile::FaultScenario => "fault-scenario",
            novarocks_cluster_harness::LaunchProfile::Performance => "performance",
        };
        eprintln!(
            "rerun: novarocks-system-tests --only {} --binary {} --config {} --artifact-root {} --cluster-size {} --timeout-secs {} --launch-profile {}",
            context.name(),
            config.binary.display(),
            config.base_config_path.display(),
            config.artifact_root.display(),
            config.cluster_size,
            config.timeout.as_secs(),
            launch_profile,
        );
        let cluster_cleanup = context.shutdown();
        settlement.cluster_shutdown(&cluster_cleanup);
        let fixture_cleanup = settlement.teardown(scenario);
        if bounded_original {
            return finish_observed_scenario(
                Some(result.expect_err("failed scenario retains its original error")),
                cluster_cleanup,
                fixture_cleanup,
            );
        }
        return match (cluster_cleanup, fixture_cleanup) {
            (Ok(()), Ok(())) => Err(anyhow::anyhow!(
                "scenario {} failed: {error:#}",
                context.name()
            )),
            (Err(cluster), Ok(())) => Err(anyhow::anyhow!(
                "scenario {} failed: {error:#}; cluster cleanup failed: {cluster:#}",
                context.name()
            )),
            (Ok(()), Err(fixture)) => Err(anyhow::anyhow!(
                "scenario {} failed: {error:#}; fixture teardown failed: {fixture:#}",
                context.name()
            )),
            (Err(cluster), Err(fixture)) => Err(anyhow::anyhow!(
                "scenario {} failed: {error:#}; cluster cleanup failed: {cluster:#}; fixture teardown failed: {fixture:#}",
                context.name()
            )),
        };
    }
    context.action("scenario assertions passed");
    let cluster_cleanup = context
        .shutdown()
        .with_context(|| format!("cleanup system scenario {}", context.name()));
    settlement.cluster_shutdown(&cluster_cleanup);
    let fixture_cleanup = settlement.teardown(scenario);
    if bounded_original {
        finish_observed_scenario(None, cluster_cleanup, fixture_cleanup)?;
    } else {
        match (cluster_cleanup, fixture_cleanup) {
            (Ok(()), Ok(())) => {}
            (Err(cluster), Ok(())) => return Err(cluster),
            (Ok(()), Err(fixture)) => {
                return Err(fixture)
                    .with_context(|| format!("teardown fixture for {}", scenario.name()));
            }
            (Err(cluster), Err(fixture)) => {
                return Err(anyhow::anyhow!(
                    "{cluster:#}; fixture teardown failed: {fixture:#}"
                ));
            }
        }
    }
    context.action("cluster and fixture cleanup passed");
    let evidence_path = context
        .write_evidence(ScenarioEvidenceOutcome::Passed)
        .with_context(|| format!("write passing scenario evidence for {}", context.name()))?;
    // The original deadline includes all final durable evidence. The outer
    // wrapper writes only on paths that have not already published this record.
    settlement.write()?;
    if let Some(deadline) = root_observation_clock {
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "neutral original role cleanup and final evidence exceeded prelaunch clock"
        );
    }
    println!(
        "scenario={} PASS evidence={}",
        scenario.name(),
        evidence_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenario::ScenarioFeatures;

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
            scenario_declarations(&scenarios, &[], None, LaunchProfile::FaultScenario).unwrap();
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
            assert_eq!(
                entry["paused"],
                scenarios::disabled_reason(scenario.name()).is_some()
            );
            assert!(
                !entry["owned_inputs"].as_array().unwrap().is_empty(),
                "{}",
                scenario.name()
            );
            let reference = serde_json::to_value(scenario.reference_inputs()).unwrap();
            if scenario.reference_inputs().is_empty() {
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
            if scenarios::disabled_reason(scenario.name()).is_some() {
                assert!(
                    entry["paused_reason"]
                        .as_str()
                        .is_some_and(|reason| !reason.is_empty())
                );
                assert_eq!(entry["default"], false);
                assert_eq!(
                    scenario_declarations(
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
            scenario_declarations(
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
        let document = scenario_declarations(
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
        assert!(
            expand_members(&registry, &[], &["system-scenario:fixture/missing".into()]).is_err()
        );
    }

    #[test]
    fn registry_limit_selection_excludes_neighbors() {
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
                "query-lifecycle/distributed-limit-stages",
                "query-lifecycle/limit-zero-unknown-sender"
            ]
        );
    }

    #[test]
    fn definitions_preserve_member_and_container_ownership() {
        let scenarios = crate::scenarios::all();
        let declarations =
            scenario_declarations(&scenarios, &[], None, LaunchProfile::FaultScenario).unwrap();
        let entries = declarations["scenarios"].as_array().unwrap();
        for (name, module, kind) in [
            (
                "query-lifecycle/distributed-limit-stages",
                "query_lifecycle/distributed_limit.rs",
                "member",
            ),
            (
                "query-lifecycle/limit-zero-unknown-sender",
                "query_lifecycle/limit_zero.rs",
                "member",
            ),
            (
                "query-lifecycle/distributed-baseline",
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
            assert_eq!(
                entry["owned_inputs"],
                serde_json::json!([{
                    "path": format!("tests/system-test-runner/src/scenarios/{module}"),
                    "kind": kind,
                }]),
                "{name}"
            );
        }
    }

    #[test]
    fn union_batches_apply_only_owner_required_profiles() {
        let scenarios = crate::scenarios::all();
        let names = [
            "query-lifecycle/distributed-limit-stages",
            "uea4/catalog-planning-smoke",
            "query-lifecycle/limit-zero-unknown-sender",
        ];
        let selected = names.map(|name| {
            scenarios
                .iter()
                .find(|scenario| scenario.name() == name)
                .unwrap()
                .as_ref()
        });
        let batches = launch_batches(&selected, LaunchProfile::Performance, true);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].profile, LaunchProfile::FaultScenario);
        assert_eq!(batches[0].scenarios[0].name(), names[0]);
        assert_eq!(batches[0].scenarios[1].name(), names[2]);
        assert_eq!(batches[1].profile, LaunchProfile::Performance);
        assert_eq!(batches[1].scenarios[0].name(), names[1]);
        let legacy = launch_batches(&selected, LaunchProfile::Performance, false);
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].profile, LaunchProfile::Performance);
    }

    #[test]
    fn readonly_preflight_runs_no_program_or_fixture() {
        let root = tempfile::tempdir().unwrap();
        let binary = root.path().join("not-an-executable");
        let config = root.path().join("config.toml");
        let artifacts = root.path().join("artifacts");
        fs::write(&binary, "fake binary").unwrap();
        fs::write(&config, "[state_store]\nprovider = \"sqlite\"\n").unwrap();
        for (cluster_size, valid) in [("2", false), ("3", true)] {
            let cli = Cli::parse(
                [
                    "--check-run-inputs",
                    "--member",
                    "system-scenario:query-lifecycle/distributed-limit-stages",
                    "--binary",
                    binary.to_str().unwrap(),
                    "--config",
                    config.to_str().unwrap(),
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
                |_, _, _| panic!("preflight must not run reference resolution"),
            );
            if valid {
                result.unwrap();
            } else {
                assert!(format!("{:#}", result.unwrap_err()).contains("requires 1FE+3BE"));
            }
            assert!(!artifacts.exists());
        }
    }

    #[test]
    fn registry_listing_preserves_default_selection_and_explicit_opt_in() {
        let scenarios = crate::scenarios::all();
        let all = list_scenarios(&scenarios, false).expect("list all scenarios");
        let defaults = list_scenarios(&scenarios, true).expect("list default scenarios");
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
            if let Some(reason) = crate::scenarios::disabled_reason(scenario.name()) {
                let error = select(&scenarios, &[scenario.name().to_string()])
                    .err()
                    .expect("disabled scenario must refuse explicit selection");
                assert!(error.to_string().contains(reason));
                continue;
            }
            let selected =
                select(&scenarios, &[scenario.name().to_string()]).expect("explicit opt-in");
            assert_eq!(names(&selected), vec![scenario.name()]);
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
        assert!(selected.iter().all(|scenario| {
            scenario.name() != "frontend-lifecycle/blue-green-session-cutover"
        }));
        assert!(
            select(
                &scenarios,
                &["frontend-lifecycle/blue-green-session-cutover".to_string()]
            )
            .expect("select explicit blue/green scenario")
            .iter()
            .any(|scenario| scenario.name() == "frontend-lifecycle/blue-green-session-cutover")
        );
    }

    #[test]
    fn selected_reference_components_are_unioned_and_resolved_once() {
        use ReferenceInput::{TrinoImage, TrinoJdbcDriver};
        let scenarios = crate::scenarios::all();
        let budget = RunBudget::from_environment(3600).unwrap();
        for (names, expected) in [
            (
                vec!["trino-interop/encoding-conformance"],
                BTreeSet::from([TrinoImage]),
            ),
            (
                vec![
                    "trino-interop/encoding-conformance",
                    "trino-interop/official-cli",
                ],
                BTreeSet::from([TrinoImage]),
            ),
            (
                vec![
                    "trino-interop/encoding-conformance",
                    "trino-interop/jdbc-probe",
                ],
                BTreeSet::from([TrinoImage, TrinoJdbcDriver]),
            ),
        ] {
            let names = names.into_iter().map(str::to_owned).collect::<Vec<_>>();
            let selected = select(&scenarios, &names).unwrap();
            let mut calls = 0;
            resolve_selected_reference(
                &selected,
                Path::new("repository"),
                &budget,
                |repository, actual, original| {
                    calls += 1;
                    assert_eq!(repository, Path::new("repository"));
                    assert_eq!(actual, &expected);
                    assert_eq!(original.deadline(), budget.deadline());
                    Ok(ResolvedReference::default())
                },
            )
            .unwrap();
            assert_eq!(calls, 1);
        }
        let defaults = select(&scenarios, &[]).unwrap();
        resolve_selected_reference(&defaults, Path::new("repository"), &budget, |_, _, _| {
            panic!("default selection must not resolve references")
        })
        .unwrap();
    }

    #[test]
    fn reference_failure_precedes_every_scenario_launch() {
        let root = tempfile::tempdir().unwrap();
        let binary = root.path().join("binary");
        let config = root.path().join("config");
        fs::write(&binary, "not an executable").unwrap();
        fs::write(&config, "not a server config").unwrap();
        let arguments = vec![
            "--only".to_owned(),
            "trino-interop/encoding-conformance".to_owned(),
            "--binary".to_owned(),
            binary.display().to_string(),
            "--config".to_owned(),
            config.display().to_string(),
            "--artifact-root".to_owned(),
            root.path().display().to_string(),
        ];
        let cli = Cli::parse(arguments).unwrap();
        let mut calls = 0;
        let error = run_dispatch_with_reference_resolver(
            cli,
            crate::build_information::BuildInformation::fixture(),
            |_, _, _| {
                calls += 1;
                bail!("original reference resolution failed")
            },
        )
        .unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(error.to_string(), "original reference resolution failed");
        assert!(
            !root
                .path()
                .join("trino-interop-encoding-conformance")
                .exists()
        );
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
                |_, _, _| panic!("listing must not resolve reference inputs"),
            )
            .unwrap();
        }
    }

    #[test]
    fn empty_and_paused_feature_runs_do_not_bind_runtime_inputs() {
        for id in ["table-function", "paimon"] {
            let cli = Cli::parse(["--feature", id].map(str::to_owned)).unwrap();
            run_dispatch_with_reference_resolver(
                cli,
                crate::build_information::BuildInformation::fixture(),
                |_, _, _| panic!("empty feature selection must not resolve reference inputs"),
            )
            .unwrap();
        }
        let cli = Cli::parse(["--feature", "unknown-feature"].map(str::to_owned)).unwrap();
        let error = run_dispatch_with_reference_resolver(
            cli,
            crate::build_information::BuildInformation::fixture(),
            |_, _, _| panic!("unknown feature must not resolve reference inputs"),
        )
        .unwrap_err();
        assert!(error.to_string().contains("unknown requested feature"));
    }

    #[test]
    fn default_selection_accepts_the_default_launch_inputs() {
        let scenarios = crate::scenarios::all();
        for scenario in select(&scenarios, &[]).expect("select default system baseline") {
            scenario
                .validate_runner_inputs(novarocks_cluster_harness::LaunchProfile::FaultScenario)
                .unwrap_or_else(|error| panic!("default scenario {}: {error:#}", scenario.name()));
        }
    }
}

// Ordinary preparation errors retain every source and show their full diagnostics.
// Exact and held fixtures use their bounded presentation below instead.
struct PrelaunchScenarioFailure {
    primary: Option<anyhow::Error>,
    settlement: Option<anyhow::Error>,
    fixture: Option<anyhow::Error>,
}
impl std::fmt::Display for PrelaunchScenarioFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("system scenario preparation failed")?;
        if let Some(error) = &self.primary {
            write!(f, "; primary: {error:#}")?;
        }
        if let Some(error) = &self.settlement {
            write!(f, "; settlement failed: {error:#}")?;
        }
        if let Some(error) = &self.fixture {
            write!(f, "; fixture teardown failed: {error:#}")?;
        }
        Ok(())
    }
}
impl std::fmt::Debug for PrelaunchScenarioFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for PrelaunchScenarioFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.primary
            .as_ref()
            .or(self.settlement.as_ref())
            .or(self.fixture.as_ref())
            .map(|error| error.as_ref())
    }
}
pub(crate) fn fixture_admission_rejected(error: &anyhow::Error) -> bool {
    if let Some(failure) = error.downcast_ref::<PrelaunchScenarioFailure>() {
        return failure.settlement.is_none()
            && failure.fixture.is_none()
            && failure
                .primary
                .as_ref()
                .is_some_and(fixture_admission_rejected);
    }
    if let Some(failure) = error.downcast_ref::<ObservedScenarioFailure>() {
        return failure.cluster.is_none()
            && failure.fixture.is_none()
            && failure
                .primary
                .as_ref()
                .is_some_and(fixture_admission_rejected);
    }
    error
        .chain()
        .any(|source| source.is::<novarocks_cluster_harness::fixture_run::FixtureBudgetRejected>())
}

fn finish_prelaunch_scenario(
    bounded: bool,
    primary: Option<anyhow::Error>,
    settlement: Result<()>,
    fixture: Result<()>,
) -> Result<()> {
    if bounded {
        return finish_observed_scenario(primary, settlement, fixture);
    }
    let settlement = settlement.err();
    let fixture = fixture.err();
    if settlement.is_none() && fixture.is_none() {
        return primary.map_or(Ok(()), Err);
    }
    Err(PrelaunchScenarioFailure {
        primary,
        settlement,
        fixture,
    }
    .into())
}

// Preserve original source and actual cleanup errors through bounded presentation.
struct ObservedScenarioFailure {
    primary: Option<anyhow::Error>,
    cluster: Option<anyhow::Error>,
    fixture: Option<anyhow::Error>,
}
impl std::fmt::Display for ObservedScenarioFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "observed scenario failed: primary={} role_cleanup={} fixture_cleanup={}",
            self.primary.is_some(),
            self.cluster.is_some(),
            self.fixture.is_some()
        )
    }
}
impl std::fmt::Debug for ObservedScenarioFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ObservedScenarioFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.primary
            .as_ref()
            .or(self.cluster.as_ref())
            .or(self.fixture.as_ref())
            .map(|error| error.as_ref())
    }
}
fn finish_observed_scenario(
    primary: Option<anyhow::Error>,
    cluster: Result<()>,
    fixture: Result<()>,
) -> Result<()> {
    let cluster = cluster.err();
    let fixture = fixture.err();
    if primary.is_none() && cluster.is_none() && fixture.is_none() {
        Ok(())
    } else {
        Err(ObservedScenarioFailure {
            primary,
            cluster,
            fixture,
        }
        .into())
    }
}
#[cfg(all(test, unix))]
mod observed_cleanup_tests {
    use super::*;
    #[test]
    fn cleanup_keeps_owned_primary_and_secondary_error_sources() {
        let primary = std::fs::File::open("/dev/null/no-original-file").unwrap_err();
        let error = finish_observed_scenario(
            Some(primary.into()),
            Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into()),
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into()),
        )
        .unwrap_err();
        let owned = error.downcast_ref::<ObservedScenarioFailure>().unwrap();
        assert!(
            owned
                .primary
                .as_ref()
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .is_some()
        );
        assert_eq!(
            owned
                .cluster
                .as_ref()
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::BrokenPipe
        );
        assert!(owned.fixture.is_some());
        assert!(finish_observed_scenario(None, Ok(()), Ok(())).is_ok());
    }
}

/// Original source errors can contain raw child output. Preserve them for
/// typed inspection while terminal presentation uses only the bounded verdict.
pub(crate) fn observed_failure_presentation(error: &anyhow::Error) -> Option<String> {
    error
        .chain()
        .find_map(|source| source.downcast_ref::<ObservedScenarioFailure>())
        .map(|failure| failure.to_string())
}

#[cfg(test)]
mod observed_presentation_tests {
    use super::*;
    #[test]
    fn terminal_presentation_does_not_expand_retained_raw_source_canary() {
        let canary = "0123456789abcdef0123456789abcdef";
        let original = std::io::Error::other(format!("actual child tail: {canary}"));
        let error = finish_observed_scenario(Some(original.into()), Ok(()), Ok(())).unwrap_err();
        // The original source remains inspectable; the main terminal path uses
        // this exact bounded formatter instead of anyhow's expanded chain.
        assert!(format!("{error:#}").contains(canary));
        let shown =
            observed_failure_presentation(&error.context("outer scenario context")).unwrap();
        assert!(shown.contains("primary=true"));
        assert!(!shown.contains(canary));
        assert!(observed_failure_presentation(&anyhow::anyhow!("ordinary")).is_none());
    }
}

#[cfg(test)]
mod neutral_root_prelaunch_tests {
    use super::*;
    use crate::scenario::ScenarioLaunchConfig;
    use novarocks_cluster_harness::LaunchProfile;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    #[derive(Clone, Copy)]
    enum Mode {
        LaunchFailure,
        ClockFailure,
        Neutral,
    }
    #[derive(Debug)]
    struct OriginalSource(Arc<u8>);
    impl std::fmt::Display for OriginalSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original prelaunch component source")
        }
    }
    impl std::error::Error for OriginalSource {}
    struct Fixture {
        mode: Mode,
        clock: Mutex<Option<Instant>>,
        primary: Arc<u8>,
        secondary: Arc<u8>,
        teardowns: AtomicUsize,
    }
    impl Fixture {
        fn new(mode: Mode) -> Self {
            Self {
                mode,
                clock: Mutex::new(None),
                primary: Arc::new(7),
                secondary: Arc::new(9),
                teardowns: AtomicUsize::new(0),
            }
        }
        fn error(source: &Arc<u8>) -> anyhow::Error {
            std::io::Error::other(OriginalSource(source.clone())).into()
        }
    }
    impl Scenario for Fixture {
        fn features(&self) -> crate::scenario::ScenarioFeatures {
            crate::scenario::ScenarioFeatures::primary("task.lifecycle")
        }

        fn name(&self) -> &'static str {
            "component/neutral-prelaunch-refusal"
        }
        fn launch_config(&self, _: &std::path::Path) -> Result<ScenarioLaunchConfig> {
            if matches!(self.mode, Mode::LaunchFailure) {
                return Err(Self::error(&self.primary).context("prepare original fixture"));
            }
            let mut clock = self.clock.lock().unwrap();
            assert!(clock.is_none());
            *clock = Some(Instant::now() + Duration::from_secs(20));
            Ok(ScenarioLaunchConfig::default())
        }
        fn root_observation_deadline(&self) -> Result<Option<Instant>> {
            if matches!(self.mode, Mode::ClockFailure) {
                return Err(Self::error(&self.primary));
            }
            Ok(*self.clock.lock().unwrap())
        }
        fn run(&self, _: &mut ScenarioContext) -> Result<()> {
            panic!("prelaunch refusal must never enter a role-backed scenario");
        }
        fn teardown(&self) -> Result<()> {
            self.teardowns.fetch_add(1, Ordering::SeqCst);
            if matches!(self.mode, Mode::LaunchFailure | Mode::ClockFailure) {
                Err(Self::error(&self.secondary).context("release original fixture"))
            } else {
                Ok(())
            }
        }
    }
    fn configuration(root: &std::path::Path) -> RunnerConfig {
        RunnerConfig {
            reference: Default::default(),
            build: crate::build_information::BuildInformation::fixture(),
            binary: root.join("no-binary"),
            base_config_path: root.join("no-config"),
            artifact_root: root.into(),
            cluster_size: 3,
            timeout: Duration::from_secs(20),
            fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget::from_environment(
                3600,
            )
            .unwrap(),
            launch_profile: LaunchProfile::FaultScenario,
        }
    }
    fn assert_source(error: &anyhow::Error, expected: &Arc<u8>) {
        let io = error.downcast_ref::<std::io::Error>().unwrap();
        let source = io
            .get_ref()
            .unwrap()
            .downcast_ref::<OriginalSource>()
            .unwrap();
        assert!(Arc::ptr_eq(&source.0, expected));
    }
    #[test]
    fn exhausted_original_budget_refuses_before_launch_config_side_effect() {
        use novarocks_cluster_harness::fixture_run::{FixturePolicy, RunBudget, ScratchIdentity};
        let root = tempfile::tempdir().unwrap();
        let fixture = Fixture::new(Mode::Neutral);
        let mut config = configuration(root.path());
        let created = 1_792_540_800_000;
        let identity = ScratchIdentity::create_at(
            "s3://novarocks/tests",
            created,
            "0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        // A valid admitted run with an already elapsed monotonic work clock.
        config.fixture_budget = RunBudget::admit_at(
            FixturePolicy::default(),
            identity,
            301,
            None,
            created,
            Instant::now() - Duration::from_secs(2),
        )
        .unwrap();
        let error = run_one(&fixture, &config, None).unwrap_err();
        assert!(error.is::<novarocks_cluster_harness::fixture_run::FixtureBudgetExpired>());
        assert!(fixture.clock.lock().unwrap().is_none());
        assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
        assert!(!fixture_admission_rejected(&error));
    }

    #[test]
    fn admission_is_blocked_only_when_cleanup_also_succeeds() {
        let rejection =
            || novarocks_cluster_harness::fixture_run::rejected(anyhow::anyhow!("invalid input"));
        assert!(fixture_admission_rejected(&rejection()));
        let clean = finish_observed_scenario(Some(rejection()), Ok(()), Ok(())).unwrap_err();
        assert!(fixture_admission_rejected(&clean));
        let cleanup_failure = finish_observed_scenario(
            Some(rejection()),
            Ok(()),
            Err(anyhow::anyhow!("cleanup failed")),
        )
        .unwrap_err();
        assert!(!fixture_admission_rejected(&cleanup_failure));
    }

    #[test]
    fn actual_launch_and_clock_errors_retain_both_original_sources_and_teardown_once() {
        let root =
            std::env::temp_dir().join(format!("novarocks-neutral-source-{}", std::process::id()));
        for mode in [Mode::LaunchFailure, Mode::ClockFailure] {
            let fixture = Fixture::new(mode);
            let outcome = run_one(&fixture, &configuration(&root), None);
            let cleanup = std::fs::remove_dir_all(&root);
            assert!(cleanup.is_ok());
            let error = outcome.unwrap_err();
            let failure = error.downcast_ref::<PrelaunchScenarioFailure>().unwrap();
            assert_source(failure.primary.as_ref().unwrap(), &fixture.primary);
            assert_source(failure.fixture.as_ref().unwrap(), &fixture.secondary);
            assert!(failure.settlement.is_none());
            assert!(observed_failure_presentation(&error).is_none());
            let shown = format!("{error:#}");
            assert!(shown.contains("original prelaunch component source"));
            if matches!(mode, Mode::LaunchFailure) {
                assert!(shown.contains(
                    "primary: prepare original fixture: original prelaunch component source"
                ));
            }
            assert!(shown.contains("fixture teardown failed: release original fixture: original prelaunch component source"));
            assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn neutral_topology_refusals_keep_one_original_teardown() {
        let root =
            std::env::temp_dir().join(format!("novarocks-neutral-topology-{}", std::process::id()));
        for (profile, count) in [
            (LaunchProfile::FaultScenario, 2),
            (LaunchProfile::Performance, 3),
        ] {
            let fixture = Fixture::new(Mode::Neutral);
            let mut config = configuration(&root);
            config.launch_profile = profile;
            config.cluster_size = count;
            let outcome = run_one(&fixture, &config, None);
            let cleanup = std::fs::remove_dir_all(&root);
            assert!(cleanup.is_ok());
            let error = outcome.unwrap_err();
            let failure = error.downcast_ref::<ObservedScenarioFailure>().unwrap();
            assert!(
                failure.primary.is_some() && failure.cluster.is_none() && failure.fixture.is_none()
            );
            assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
        }
    }
}

#[cfg(test)]
mod settlement_integration_tests {
    use super::*;
    use crate::scenario::ScenarioLaunchConfig;
    use novarocks_cluster_harness::resource_registration::{self, Registration};
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    struct Resource {
        registration: Registration,
        fail_cleanup: bool,
    }
    impl Drop for Resource {
        fn drop(&mut self) {
            self.registration
                .settle(&if self.fail_cleanup {
                    Err(anyhow::anyhow!("owner Drop cleanup failed"))
                } else {
                    Ok(())
                })
                .unwrap();
        }
    }
    struct Fixture {
        mode: &'static str,
        teardown_fails: bool,
        teardowns: AtomicUsize,
    }
    impl Scenario for Fixture {
        fn features(&self) -> crate::scenario::ScenarioFeatures {
            crate::scenario::ScenarioFeatures::primary("task.lifecycle")
        }

        fn name(&self) -> &'static str {
            "component/settlement-integration"
        }
        fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
            let resource = Resource {
                registration: resource_registration::register(
                    root,
                    "fake",
                    "new-resource",
                    "fake-project",
                )?,
                fail_cleanup: self.mode == "drop-fails",
            };
            if self.mode == "forgotten" {
                std::mem::forget(resource);
            } else {
                drop(resource);
            }
            if matches!(
                self.mode,
                "drop-fails" | "forgotten" | "launch-config-fails"
            ) {
                bail!("launch preparation failed after resource creation");
            }
            Ok(ScenarioLaunchConfig::default())
        }
        fn root_observation_deadline(&self) -> Result<Option<Instant>> {
            anyhow::ensure!(
                self.mode != "clock-fails",
                "original deadline capture failed"
            );
            Ok(None)
        }
        fn run(&self, _: &mut ScenarioContext) -> Result<()> {
            panic!("test never starts a working cluster")
        }
        fn teardown(&self) -> Result<()> {
            self.teardowns.fetch_add(1, Ordering::SeqCst);
            anyhow::ensure!(!self.teardown_fails, "fixture teardown failed");
            Ok(())
        }
    }
    fn config(root: &Path) -> RunnerConfig {
        RunnerConfig {
            reference: Default::default(),
            build: crate::build_information::BuildInformation::fixture(),
            binary: root.join("deliberately-missing-binary"),
            base_config_path: root.join("deliberately-missing-config"),
            artifact_root: root.to_owned(),
            cluster_size: 3,
            timeout: Duration::from_millis(100),
            fixture_budget: novarocks_cluster_harness::fixture_run::RunBudget::from_environment(
                3600,
            )
            .unwrap(),
            launch_profile: novarocks_cluster_harness::LaunchProfile::FaultScenario,
        }
    }
    #[test]
    fn actual_early_returns_report_owner_cleanup_without_inferring_from_empty_slots() {
        for mode in [
            "drop-fails",
            "forgotten",
            "launch-config-fails",
            "clock-fails",
            "cluster-fails",
        ] {
            for teardown_fails in [true, false] {
                let root = tempfile::tempdir().unwrap();
                let scenario_root = root.path().join("component-settlement-integration");
                let _old = resource_registration::register(
                    &scenario_root,
                    "fake",
                    "old-resource",
                    "old-project",
                )
                .unwrap();
                let fixture = Fixture {
                    mode,
                    teardown_fails,
                    teardowns: AtomicUsize::new(0),
                };
                assert!(run_one(&fixture, &config(root.path()), None).is_err());
                assert_eq!(fixture.teardowns.load(Ordering::SeqCst), 1);
                let record: serde_json::Value = serde_json::from_slice(
                    &fs::read(scenario_root.join("scenario-teardown.json")).unwrap(),
                )
                .unwrap();
                assert_eq!(
                    record["fixture"]["teardown"]["status"],
                    if teardown_fails { "failed" } else { "ok" }
                );
                let resources = record["fixture"]["resources"].as_array().unwrap();
                assert_eq!(resources.len(), 1, "old registration excluded");
                assert_eq!(resources[0]["id"], "new-resource");
                assert_eq!(
                    resources[0]["state"],
                    match mode {
                        "drop-fails" => "cleanup_failed",
                        "forgotten" => "unsettled",
                        _ => "released",
                    }
                );
                assert_eq!(
                    record["fixture"]["launch_config"],
                    if matches!(mode, "drop-fails" | "forgotten" | "launch-config-fails") {
                        "failed"
                    } else {
                        "ok"
                    }
                );
                assert_eq!(
                    record["cluster"]["launch"],
                    if mode == "cluster-fails" {
                        "failed"
                    } else {
                        "not_attempted"
                    }
                );
                assert_eq!(
                    record["cluster"]["partial_cleanup"],
                    if mode == "cluster-fails" {
                        serde_json::json!("monitor")
                    } else {
                        serde_json::Value::Null
                    }
                );
            }
        }
    }
}
