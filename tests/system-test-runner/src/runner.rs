// Design: ADR-0314 (docs/adr/ADR-0314-dispatch-system-scenarios-from-native-declarations.md)
mod inputs;
pub(crate) mod installation;
pub(crate) mod memory_trials;

use crate::cli::Cli;
use crate::config::RunnerConfig;
use crate::failures::{self, Source};
use crate::invocation::{SystemInvocation, artifact_directory, profile_name, scenario_id};
use crate::scenario::{Scenario, ScenarioContext, ScenarioContextParams, ScenarioEvidenceOutcome};
use crate::scenario_settlement::ScenarioSettlement;
use crate::scenarios;
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::reference_inputs::{self, ReferenceInput, ResolvedReference};
use novarocks_cluster_harness::{CrossProcessCluster, CrossProcessClusterOptions, LaunchProfile};
use novarocks_test_functional_catalog::{InputKind, Member, Selection, catalog};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::Instant;

/// The system read-only policy denies even authenticated metrics probes.
/// Obtain the expected roster from each just-launched role, independent of
/// the coordinator's own SQL view of active workers.
pub(crate) fn read_only_topology(
    fe: &novarocks_cluster_harness::process_resources::ProcessLaunchIdentity,
    workers: &[novarocks_cluster_harness::process_resources::ProcessLaunchIdentity],
    deadline: Instant,
) -> Result<bool> {
    use crate::actors::sql::{SqlSession, StatementFailure, TrinoValue};
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut expected = BTreeMap::new();
    let mut port = None;
    for (index, launch) in std::iter::once(fe).chain(workers).enumerate() {
        let ready = launch.ready.as_ref().context("missing original READY")?;
        let http = ready.http_port.context("missing public HTTP port")?;
        let get = |path: &str| {
            client
                .get(format!("http://127.0.0.1:{http}{path}"))
                .timeout(deadline.saturating_duration_since(Instant::now()))
        };
        let info: serde_json::Value = get("/v1/info").send()?.error_for_status()?.json()?;
        if info["starting"] == true {
            return Ok(false);
        }
        anyhow::ensure!(
            info["starting"] == false
                && info["state"] == "ACTIVE"
                && info["nodeId"] == ready.installation_node_id
                && info["coordinator"] == (index == 0)
                && info["environment"] == ready.environment,
            "public node info differs from launch {}",
            launch.role
        );
        let version = info["nodeVersion"]["version"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("missing public version")?;
        anyhow::ensure!(
            expected
                .insert(
                    ready.installation_node_id.clone(),
                    (version.to_owned(), index == 0)
                )
                .is_none(),
            "duplicate READY node"
        );
        let denied = |path: &str| -> Result<()> {
            let status = get(path)
                .header("X-Trino-User", "novarocks-test")
                .send()?
                .status();
            anyhow::ensure!(
                status == reqwest::StatusCode::FORBIDDEN,
                "{} {path} returned {status}",
                launch.role
            );
            Ok(())
        };
        denied("/metrics")?;
        if index == 0 {
            port = Some(http);
            denied("/novarocks/v1/workers")?;
        }
    }
    let mut sql = SqlSession::new("novarocks-test", port.context("no coordinator")?, deadline)?;
    let result = match sql
        .execute("SELECT node_id, node_version, coordinator, state FROM system.runtime.nodes")
    {
        Ok(result) => result,
        Err(StatementFailure::Trino(error)) if error.error_name == "SERVER_STARTING_UP" => {
            return Ok(false);
        }
        Err(error) => return Err(error.into()),
    };
    for row in result.rows {
        let [
            TrinoValue::Text(id),
            TrinoValue::Text(version),
            TrinoValue::Boolean(coordinator),
            TrinoValue::Text(state),
        ] = row.as_slice()
        else {
            bail!("unexpected runtime.nodes row");
        };
        anyhow::ensure!(
            expected.remove(id) == Some((version.clone(), *coordinator)),
            "SQL node {id} disagrees with public node info"
        );
        if state != "active" {
            return Ok(false);
        }
    }
    Ok(expected.is_empty())
}

pub fn run(cli: Cli, build: crate::build_information::BuildInformation) -> Result<()> {
    if cli.memory.trial == Some(crate::cli::Trial::Pair) && !cli.check_run_inputs {
        return memory_trials::run(cli, build);
    }
    run_dispatch(cli, build)
}

fn run_dispatch(cli: Cli, build: crate::build_information::BuildInformation) -> Result<()> {
    run_dispatch_with_reference_resolver(cli, build, reference_inputs::resolve)
}

fn run_dispatch_with_reference_resolver(
    cli: Cli,
    build: crate::build_information::BuildInformation,
    resolver: impl FnOnce(&Path, &BTreeSet<ReferenceInput>) -> Result<ResolvedReference>,
) -> Result<()> {
    let registry = scenarios::for_memory(cli.memory);
    run_with_registry(cli, build, &registry, resolver)
}

fn run_with_registry(
    cli: Cli,
    build: crate::build_information::BuildInformation,
    scenarios: &[Box<dyn Scenario>],
    resolver: impl FnOnce(&Path, &BTreeSet<ReferenceInput>) -> Result<ResolvedReference>,
) -> Result<()> {
    run_registry(cli, build, scenarios, resolver, None)
}

fn run_registry(
    cli: Cli,
    build: crate::build_information::BuildInformation,
    scenarios: &[Box<dyn Scenario>],
    resolver: impl FnOnce(&Path, &BTreeSet<ReferenceInput>) -> Result<ResolvedReference>,
    peer: Option<memory_trials::Peer>,
) -> Result<()> {
    validate_features(scenarios)?;
    if cli.list || cli.list_default {
        for scenario in list_scenarios(scenarios, cli.list_default) {
            if let Some(reason) = paused_reason(scenario) {
                println!("{} [DISABLED: {reason}]", scenario.name());
            } else {
                println!("{}", scenario.name());
            }
        }
        return Ok(());
    }

    let explicit_ids = explicit_ids(&cli);
    let selection = if cli.features.is_empty() && explicit_ids.is_empty() {
        None
    } else {
        Some(expand_members(scenarios, &cli.features, &explicit_ids)?)
    };
    let selected = ordered_scenarios(scenarios, selection.as_ref());
    let batches = launch_batches(&selected, cli.launch_profile);
    if cli.list_declarations {
        let discovered = if selection.is_none() {
            list_scenarios(scenarios, false)
        } else {
            selected
        };
        let declarations = scenario_declarations(
            &discovered,
            selection.as_ref(),
            &batches,
            cli.launch_profile,
        )?;
        println!("{}", serde_json::to_string(&declarations)?);
        return Ok(());
    }
    if let Some(selection) = &selection {
        // An explicit request remains direct even if a feature also selected it.
        for paused in &selection.paused {
            anyhow::ensure!(
                !explicit_ids.contains(&paused.id),
                "system scenario {} is disabled: {}",
                paused.id,
                paused.reason,
            );
        }
        if !cli.check_run_inputs {
            println!("{}", serde_json::json!({ "selection": selection }));
        }
    }
    if batches.is_empty() {
        if cli.check_run_inputs {
            println!(
                "{}",
                serde_json::json!({"selection":selection, "bindings":{}})
            );
        }
        return Ok(());
    }

    let mut memory_inputs = Vec::new();
    for scenario in batches.iter().flat_map(|b| &b.scenarios) {
        let roles = scenario.memory_trial_inputs()?;
        if roles.is_empty() {
            continue;
        }
        let copies = if cli.memory.trial == Some(crate::cli::Trial::Pair) {
            2
        } else {
            1
        };
        let host = memory_trials::resources::check(&roles, copies)?;
        memory_inputs.push(serde_json::json!({"member":scenario.name(),"host":host}));
    }
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut checks = inputs::Checks::default();
    checks.select(batches[0].scenarios[0], "runner configuration");
    if cli.check_run_inputs {
        let result = (|| {
            let config = RunnerConfig::from_cli(&cli, build)?;
            validate_run_inputs(&batches, &config, &repository, &mut checks)?;
            checks.preflight(&repository, &batches)
        })();
        let mut document = match &result {
            Ok(bindings) => serde_json::json!({"selection":selection, "bindings":bindings}),
            Err(error) => serde_json::json!({"selection":selection, "issue":checks.issue(error)}),
        };
        if !memory_inputs.is_empty() {
            document["memory_inputs"] = serde_json::json!(memory_inputs);
        }
        println!("{document}");
        return result.map(drop);
    }
    let mut config = RunnerConfig::from_cli(&cli, build)?;
    let handoff = std::env::var_os(inputs::BINDINGS);
    // Direct aggregate calls still reject invalid profiles before opening
    // their invocation. A manual member already passed that barrier.
    let needed = handoff
        .is_none()
        .then(|| validate_run_inputs(&batches, &config, &repository, &mut checks))
        .transpose()?;
    let artifact_root = config.artifact_root.clone();
    if !memory_inputs.is_empty() {
        fs::create_dir_all(&artifact_root)?;
        fs::write(
            artifact_root.join("memory-inputs.json"),
            serde_json::to_vec_pretty(&memory_inputs)?,
        )?;
    }
    let mut invocation = SystemInvocation::begin(
        &artifact_root,
        batches
            .iter()
            .map(|batch| (batch.profile, batch.scenarios.clone())),
    )?;
    let binding = (|| {
        let needed = match needed {
            Some(inputs) => inputs,
            None => validate_run_inputs(&batches, &config, &repository, &mut checks)?,
        };
        let mut reference = if needed.is_empty() {
            ResolvedReference::default()
        } else {
            resolver(&repository, &needed)?
        };
        let bindings = checks.bind(&repository, &batches, &mut reference)?;
        if let Some(path) = &handoff {
            inputs::verify_handoff(Path::new(&path), &bindings)?;
        }
        Ok((reference, bindings))
    })();
    let (reference, bindings) = match binding {
        Ok(inputs) => inputs,
        Err(error) => {
            if handoff.is_some() {
                invocation.member_failures(0, vec![Source::Preparation.at("reference-resolution")]);
            }
            return fail_invocation(&mut invocation, "reference-resolution", error);
        }
    };
    config.reference = reference;
    if let Some(peer) = peer {
        if let Err(error) = peer.bound(config.timeout) {
            return fail_invocation(&mut invocation, "paired-preflight", error);
        }
        config.peer = Some(peer);
    }
    let mut index = 0;
    for batch in batches {
        config.launch_profile = batch.profile;
        for scenario in batch.scenarios {
            let facts = &bindings[scenario_id(scenario.name())];
            let result = novarocks_cluster_harness::isolated_iceberg_rest::with_private_images(
                Some(&facts["private_images"]),
                || {
                    invocation.member_started(index)?;
                    invocation.member_inputs(index, facts.clone())?;
                    run_one(scenario, &config, Some((&mut invocation, index)))
                },
            );
            if let Err(error) = result {
                return fail_invocation(&mut invocation, "scenario", error);
            }
            index += 1;
        }
    }
    invocation.finish(None)
}

fn fail_invocation(
    invocation: &mut SystemInvocation<'_>,
    phase: &'static str,
    error: anyhow::Error,
) -> Result<()> {
    if let Err(record) = invocation.finish(Some(phase)) {
        return finish_prelaunch_scenario(false, Some(error), Err(record), Ok(()));
    }
    Err(error)
}

fn explicit_ids(cli: &Cli) -> Vec<String> {
    let mut seen = BTreeSet::new();
    cli.only
        .iter()
        .map(|name| scenario_id(name))
        .chain(cli.members.iter().cloned())
        .filter(|id| seen.insert(id.clone()))
        .collect()
}

struct LaunchBatch<'a> {
    profile: LaunchProfile,
    scenarios: Vec<&'a dyn Scenario>,
}

fn launch_batches<'a>(
    selected: &[&'a dyn Scenario],
    fallback: LaunchProfile,
) -> Vec<LaunchBatch<'a>> {
    let mut batches: Vec<LaunchBatch<'a>> = Vec::new();
    for &scenario in selected {
        if paused_reason(scenario).is_some() {
            continue;
        }
        let profile = scenario.required_launch_profile().unwrap_or(fallback);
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

fn validate_run_inputs(
    batches: &[LaunchBatch<'_>],
    config: &RunnerConfig,
    repository: &Path,
    checks: &mut inputs::Checks,
) -> Result<BTreeSet<ReferenceInput>> {
    let mut checked_references = BTreeSet::new();
    for batch in batches {
        for &scenario in &batch.scenarios {
            let declaration = scenario.declaration();
            checks.select(scenario, "runner profile");
            scenario
                .validate_runner_inputs(batch.profile)
                .with_context(|| format!("validate runner inputs for {}", scenario.name()))?;
            declaration
                .check_fixed_inputs(config.cluster_size)
                .inspect_err(|error| checks.input = error.to_string())
                .with_context(|| format!("check fixed run inputs for {}", scenario.name()))?;
            scenario
                .check_static_run_inputs(config.cluster_size)
                .inspect_err(|error| checks.input = error.to_string())
                .with_context(|| format!("check static run inputs for {}", scenario.name()))?;
            let needed = declaration
                .reference_inputs
                .into_iter()
                .filter(|input| checked_references.insert(*input))
                .collect::<BTreeSet<_>>();
            checks.input = format!("reference recipes {needed:?}");
            reference_inputs::check_static_inputs(repository, &needed)
                .with_context(|| format!("check reference recipes for {}", scenario.name()))?;
        }
    }
    Ok(checked_references)
}

fn paused_reason(scenario: &dyn Scenario) -> Option<&'static str> {
    scenario.declaration().paused_reason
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
    let mut names = BTreeSet::new();
    let mut artifact_directories = BTreeSet::new();
    for scenario in scenarios {
        let name = scenario.name();
        anyhow::ensure!(names.insert(name), "duplicate System scenario {name}");
        anyhow::ensure!(
            artifact_directories.insert(artifact_directory(name)),
            "System scenario {name} uses a shared artifact directory",
        );
        anyhow::ensure!(
            scenario.is_explicit_stage() || !scenario.declaration().fixture.uses_spark(),
            "default System scenario {name} depends on Spark; assert the stored objects directly or make it explicit",
        );
    }
    Ok(())
}

fn expand_members(
    scenarios: &[Box<dyn Scenario>],
    features: &[String],
    explicit: &[String],
) -> Result<Selection> {
    let mut selection = Selection::expand(
        features,
        explicit,
        scenarios.iter().map(|scenario| {
            let features = scenario.features();
            Member {
                id: scenario_id(scenario.name()),
                primary: features.primary,
                secondary: features.secondary.to_vec(),
                paused_reason: paused_reason(scenario.as_ref()),
            }
        }),
    )?;
    selection.explicit_members = explicit.to_vec();
    if features.is_empty() {
        let order = explicit
            .iter()
            .enumerate()
            .map(|(index, id)| (id.as_str(), index))
            .collect::<BTreeMap<_, _>>();
        selection
            .members
            .sort_by_key(|member| order[member.id.as_str()]);
        selection
            .paused
            .sort_by_key(|member| order[member.id.as_str()]);
    }
    Ok(selection)
}

fn ordered_scenarios<'a>(
    scenarios: &'a [Box<dyn Scenario>],
    selection: Option<&Selection>,
) -> Vec<&'a dyn Scenario> {
    let Some(selection) = selection else {
        return list_scenarios(scenarios, true);
    };
    let by_id = scenarios
        .iter()
        .map(|scenario| (scenario_id(scenario.name()), scenario.as_ref()))
        .collect::<BTreeMap<_, _>>();
    selection
        .members
        .iter()
        .map(|member| by_id[&member.id])
        .collect()
}

fn list_scenarios(scenarios: &[Box<dyn Scenario>], defaults_only: bool) -> Vec<&dyn Scenario> {
    scenarios
        .iter()
        .map(Box::as_ref)
        .filter(|&scenario| {
            !defaults_only || (!scenario.is_explicit_stage() && paused_reason(scenario).is_none())
        })
        .collect()
}

fn scenario_declarations(
    discovered: &[&dyn Scenario],
    selection: Option<&Selection>,
    batches: &[LaunchBatch<'_>],
    fallback: LaunchProfile,
) -> Result<serde_json::Value> {
    let planned_profiles = batches
        .iter()
        .flat_map(|batch| {
            batch
                .scenarios
                .iter()
                .map(|scenario| (scenario.name(), batch.profile))
        })
        .collect::<BTreeMap<_, _>>();
    let mut owned_paths = BTreeMap::new();
    let entries = discovered
        .iter()
        .map(|&scenario| {
            let declaration = scenario.declaration();
            let paused_reason = paused_reason(scenario);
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
            let profile = planned_profiles
                .get(scenario.name())
                .copied()
                .unwrap_or_else(|| scenario.required_launch_profile().unwrap_or(fallback));
            Ok(serde_json::json!({
                "id": scenario_id(scenario.name()),
                "name": scenario.name(),
                "default": !scenario.is_explicit_stage() && paused_reason.is_none(),
                "explicit": scenario.is_explicit_stage(),
                "paused": paused_reason.is_some(),
                "paused_reason": paused_reason,
                "features": scenario.features(),
                "owned_inputs": declaration.owned_inputs,
                "launch_profile": profile_name(profile),
                "declaration": declaration,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut document = serde_json::json!({"schema": 1, "scenarios": entries});
    if let Some(selection) = selection {
        document["selection"] = serde_json::to_value(selection)?;
    }
    document["batch_requirements"] = serde_json::Value::Array(
        batches.iter().map(|batch| {
            serde_json::json!({
                "launch_profile": profile_name(batch.profile),
                "members": batch.scenarios.iter().map(|scenario| scenario_id(scenario.name())).collect::<Vec<_>>(),
            })
        }).collect(),
    );
    Ok(document)
}

fn run_one(
    scenario: &dyn Scenario,
    config: &RunnerConfig,
    mut dispatch: Option<(&mut SystemInvocation<'_>, usize)>,
) -> Result<()> {
    if let Some(reason) = paused_reason(scenario) {
        bail!("system scenario {} is disabled: {reason}", scenario.name());
    }
    let scenario_root = config
        .artifact_root
        .join(artifact_directory(scenario.name()));
    fs::create_dir_all(&scenario_root)
        .with_context(|| format!("create scenario artifact root {}", scenario_root.display()))?;
    let settlement = ScenarioSettlement::new(scenario.name(), &scenario_root)?;
    let references = scenario
        .declaration()
        .reference_inputs
        .into_iter()
        .collect::<BTreeSet<_>>();
    let reference = config.reference.subset(&references);
    if !references.is_empty() {
        settlement.record_reference(&reference)?;
    }
    let result = run_one_inner(
        scenario,
        config,
        scenario_root,
        &settlement,
        &mut dispatch,
        reference,
    );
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
    if let Some((invocation, index)) = &mut dispatch
        && let Err(error) = &result
    {
        invocation.member_failures(*index, scenario_failures(error));
    }
    if let Some((invocation, index)) = dispatch
        && let Err(error) =
            invocation.member_finished(index, result.is_ok(), settlement.published_registrations())
    {
        return finish_prelaunch_scenario(false, result.err(), Err(error), Ok(()));
    }
    result
}

fn scenario_failures(error: &anyhow::Error) -> Vec<failures::Failure> {
    if let Some(causes) = error.downcast_ref::<failures::Failures>() {
        return causes.0.clone();
    }
    if let Some(observed) = error.downcast_ref::<ObservedScenarioFailure>() {
        let mut causes = observed
            .primary
            .as_ref()
            .map(scenario_failures)
            .unwrap_or_default();
        if observed.cluster.is_some() {
            causes.push(Source::Cleanup.at("cluster"));
        }
        if observed.fixture.is_some() {
            causes.push(Source::Cleanup.at("fixture"));
        }
        return causes;
    }
    if let Some(setup) = error.downcast_ref::<PrelaunchScenarioFailure>() {
        let mut causes = setup
            .primary
            .as_ref()
            .map(scenario_failures)
            .unwrap_or_default();
        if setup.settlement.is_some() {
            causes.push(Source::Observation.at("settlement"));
        }
        if setup.fixture.is_some() {
            causes.push(Source::Cleanup.at("fixture"));
        }
        return causes;
    }
    failures::causes(error)
}

fn run_one_inner(
    scenario: &dyn Scenario,
    config: &RunnerConfig,
    scenario_root: std::path::PathBuf,
    settlement: &ScenarioSettlement,
    dispatch: &mut Option<(&mut SystemInvocation<'_>, usize)>,
    reference: ResolvedReference,
) -> Result<()> {
    let bounded_binding = false;
    let Some(scenario_deadline) = Instant::now().checked_add(config.timeout) else {
        return finish_prelaunch_scenario(
            bounded_binding,
            Some(anyhow::anyhow!(
                "system original scenario deadline overflow"
            )),
            Ok(()),
            settlement.teardown(scenario),
        );
    };
    if let Some((invocation, index)) = &mut *dispatch
        && let Err(error) =
            invocation.member_deadline(*index, scenario_deadline, "scenario-timeout")
    {
        return finish_prelaunch_scenario(
            bounded_binding,
            Some(error),
            Ok(()),
            settlement.teardown(scenario),
        );
    }
    scenario.configure_launch_profile(config.launch_profile);
    // Dropped last, after the cluster and the scenario's own fixtures.
    let installation = if scenario.private_installation() {
        match installation::PrivateInstallation::create(&config.binary, &scenario_root) {
            Ok(installation) => Some(installation),
            Err(error) => {
                return finish_prelaunch_scenario(
                    bounded_binding,
                    Some(Source::Preparation.at("installation").attach(error)),
                    Ok(()),
                    settlement.teardown(scenario),
                );
            }
        }
    } else {
        None
    };
    let binary = installation
        .as_ref()
        .map_or_else(|| config.binary.clone(), |private| private.program());
    let launch_config = match scenario.launch_config_until(&scenario_root, scenario_deadline) {
        Ok(config) => config,
        Err(error) => {
            if Instant::now() >= scenario_deadline
                && let Some((invocation, index)) = &mut *dispatch
            {
                invocation.member_deadline_reached(*index);
            }
            let cleanup = settlement.teardown(scenario);
            let mut causes = vec![Source::Preparation.at("launch-config")];
            if cleanup.is_err() {
                causes.push(Source::Cleanup.at("fixture"));
            }
            return finish_prelaunch_scenario(bounded_binding, Some(error), Ok(()), cleanup)
                .map_err(|error| error.context(failures::Failures(causes)));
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

    let public_readiness = launch_config.config_overlay.read_only_topology.is_some();
    let cluster_options = CrossProcessClusterOptions {
        binary: binary.clone(),
        role_template_dir: launch_config
            .role_template_dir
            .unwrap_or_else(|| config.role_template_dir.clone()),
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
    let handle = CrossProcessCluster::launch_with_scenario_deadline(
        cluster_options,
        test_sessions,
        launch_config.fault_proxies,
        launch_config.rpc_root_reply_fault,
        Some(&prepared_check),
        None,
        launch_config
            .startup_deadline
            .map_or(original_deadline, |deadline| {
                deadline.min(original_deadline)
            }),
    )
    .with_context(|| format!("launch system scenario {}", scenario.name()));
    let handle = match handle {
        Ok(handle) => handle,
        Err(error) => {
            if Instant::now() >= original_deadline
                && let Some((invocation, index)) = &mut *dispatch
            {
                invocation.member_deadline_reached(*index);
            }
            settlement.cluster_launch_failed(&error);
            let error = Source::Preparation.at("cluster-launch").attach(error);
            if bounded_original {
                return finish_observed_scenario(
                    Some(error),
                    Ok(()),
                    settlement.teardown(scenario),
                );
            }
            return finish_prelaunch_scenario(
                false,
                Some(error),
                Ok(()),
                settlement.teardown(scenario),
            );
        }
    };
    settlement.cluster_launched();
    let mut context = ScenarioContext::new(ScenarioContextParams {
        reference,
        name: scenario.name(),
        handle,
        scenario_root,
        timeout: config.timeout,
        original_deadline,
        binary,
        role_template_dir: config.role_template_dir.clone(),
        role_template_sha256: config.role_template_sha256.clone(),
        cluster_size: config.cluster_size,
        launch_profile: config.launch_profile,
        build: config.build,
    });
    context.memory_peer = config.peer.clone();
    context.memory_warm = config.memory_warm;
    context.action(if public_readiness {
        "public information and SQL topology verified with management denied"
    } else {
        "cluster launched and topology barrier passed"
    });
    let name = context.name();
    let audit = name.starts_with("task-creation/")
        || name.starts_with("rpc-ingress/")
        || matches!(
            name,
            "task-execution/multicast-normal-close-keeps-sibling"
                | "task-execution/same-edge-normal-close-keeps-sibling"
                | "result-delivery/slow-client-progress"
                | "result-delivery/unread-client-progress"
                | "result-delivery/concurrent-results-drain"
                | "result-delivery/held-response-late-ack"
        );
    let result = (|| {
        if audit {
            context
                .start_work_audit()
                .map_err(|e| Source::Observation.at("start-work-audit").attach(e))?;
        }
        let run = scenario.run(&mut context);
        let run = failures::combine(
            run,
            context.finish_work_audit(),
            Source::Observation.at("work-audit"),
        );
        failures::combine(
            run,
            crate::scenario::check_scenario_deadline(original_deadline),
            Source::Timeout.at("scenario-deadline"),
        )
    })();
    if result.is_err() {
        if Instant::now() >= original_deadline
            && let Some((invocation, index)) = &mut *dispatch
        {
            invocation.member_deadline_reached(*index);
        }
        context.retain_artifacts();
        let evidence = context.write_evidence(ScenarioEvidenceOutcome::Failed);
        let evidence_path = match &evidence {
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
            "rerun: novarocks-system-tests --only {} --binary {} --role-template-dir {} --artifact-root {} --cluster-size {} --timeout-secs {} --launch-profile {}",
            context.name(),
            config.binary.display(),
            config.role_template_dir.display(),
            config.artifact_root.display(),
            config.cluster_size,
            config.timeout.as_secs(),
            launch_profile,
        );
        let cluster_cleanup = context.shutdown();
        settlement.cluster_shutdown(&cluster_cleanup);
        let fixture_cleanup = settlement.teardown(scenario);
        let result = failures::combine(
            result,
            evidence.map(drop),
            Source::Observation.at("failure-evidence"),
        );
        if bounded_original {
            return finish_observed_scenario(result.err(), cluster_cleanup, fixture_cleanup);
        }
        let result = failures::combine(
            result,
            cluster_cleanup,
            Source::Cleanup.at("cluster cleanup failed"),
        );
        return failures::combine(
            result,
            fixture_cleanup,
            Source::Cleanup.at("fixture teardown failed"),
        )
        .with_context(|| format!("scenario {} failed", context.name()));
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
        let result = failures::combine(
            Ok(()),
            cluster_cleanup,
            Source::Cleanup.at("cluster shutdown"),
        );
        failures::combine(
            result,
            fixture_cleanup,
            Source::Cleanup.at("fixture teardown"),
        )?;
    }
    context.action("cluster and fixture cleanup passed");
    let evidence_path = context
        .write_evidence(ScenarioEvidenceOutcome::Passed)
        .with_context(|| format!("write passing scenario evidence for {}", context.name()))
        .map_err(|e| Source::Observation.at("passing-evidence").attach(e))?;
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

/// Original source errors can contain raw child output. Preserve them for
/// typed inspection while terminal presentation uses only the bounded verdict.
pub(crate) fn observed_failure_presentation(error: &anyhow::Error) -> Option<String> {
    error
        .chain()
        .find_map(|source| source.downcast_ref::<ObservedScenarioFailure>())
        .map(|failure| failure.to_string())
}

#[cfg(test)]
mod tests;
