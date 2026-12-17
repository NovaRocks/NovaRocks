// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Finite MV-owned launch declarations and exact statement observation cleanup.

use crate::actors::sql::StatementResult;
use crate::scenario::ScenarioContext;
use crate::scenarios::paimon::scan_statement_actor::{ScanActor, combine};
use crate::scenarios::sql_execution_controls::SelectedStatement;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::test_sessions::{ClusterTestSessionPlan, RoleSlot};
use novarocks_dev_controls::session::DomainGrant;
use novarocks_observation_markers::ObservationAction;
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};

pub(in crate::scenarios) const REWRITE_SQL: &str =
    "SELECT k1, SUM(v2) FROM orders GROUP BY k1 ORDER BY k1";
pub(in crate::scenarios) const REWRITE_BINDING_TOKEN: &str = "mv-rewrite-final-target";
pub(in crate::scenarios) const STORAGE_REWRITE_TOKEN: &str = "mv-storage-final-target";
pub(in crate::scenarios) const FIRST_REFRESH_TOKEN: &str = "mv-first-refresh-staging";
pub(in crate::scenarios) const FIRST_REFRESH_SQL: &str =
    "REFRESH MATERIALIZED VIEW orders_start_fault_mv";

pub(in crate::scenarios) enum FeLaunchIntent {
    Ordinary,
    MvActions(Vec<DomainGrant>),
    ObservedMvActions(Vec<DomainGrant>),
    ObservedMvWriter {
        actions: Vec<DomainGrant>,
        token: &'static str,
    },
}

pub(in crate::scenarios) fn action(id: &str, parameters: Value) -> DomainGrant {
    DomainGrant {
        domain: "mv".into(),
        grant_id: id.into(),
        parameters,
    }
}

pub(in crate::scenarios) fn close_content_target(
    catalog: &str,
    namespace: &str,
    mv: &str,
    token: &str,
) -> DomainGrant {
    action(
        "close-content-target-enumeration",
        json!({"action":"mv-content-target-enumeration-close","catalog":catalog,"namespace":namespace,"mv":mv,"token":token}),
    )
}

pub(in crate::scenarios) fn omit_state_summary(
    catalog: &str,
    namespace: &str,
    mv: &str,
    token: &str,
) -> DomainGrant {
    action(
        token,
        json!({"action":"mv-omit-aggregate-state-summary","catalog":catalog,"namespace":namespace,"mv":mv,"token":token}),
    )
}

pub(in crate::scenarios) fn document_expiry(
    id: &str,
    catalog: &str,
    namespace: &str,
    mv: &str,
    token: &str,
    directory: Option<&Path>,
) -> DomainGrant {
    let mut parameters = json!({"action":"document-expiry","catalog":catalog,"namespace":namespace,"mv":mv,"token":token});
    if let Some(directory) = directory {
        parameters["directory"] = json!(directory);
    }
    action(id, parameters)
}

pub(in crate::scenarios) fn recovery(
    id: &str,
    catalog: &str,
    namespace: &str,
    mv: &str,
    phase: &str,
    token: &str,
    directory: &Path,
) -> Result<DomainGrant> {
    ensure!(
        matches!(
            phase,
            "source-pinned"
                | "source-prepared"
                | "aggregate-state-observed"
                | "aggregate-state-precommit"
                | "aggregate-state-committed"
                | "data-prepared"
                | "write-committed"
                | "publication-committed"
        ),
        "unknown MV recovery phase"
    );
    ensure!(
        directory.is_absolute(),
        "MV recovery directory must be absolute"
    );
    Ok(action(
        id,
        json!({"action":"recovery-hold","catalog":catalog,"namespace":namespace,"mv":mv,"phase":phase,"token":token,"directory":directory}),
    ))
}

pub(in crate::scenarios) fn rewrite(
    id: &str,
    catalog: &str,
    namespace: &str,
    run_token: &str,
    directory: &Path,
) -> DomainGrant {
    rewrite_for(id, catalog, namespace, REWRITE_SQL, run_token, directory)
}

pub(in crate::scenarios) fn rewrite_for(
    id: &str,
    catalog: &str,
    namespace: &str,
    sql: &str,
    run_token: &str,
    directory: &Path,
) -> DomainGrant {
    action(
        id,
        json!({"action":"rewrite-hold","catalog":catalog,"namespace":namespace,"sql":sql,"statement_run_token":run_token,"directory":directory}),
    )
}

fn mv_requirements() -> Vec<(String, String)> {
    ["novarocks-server", "novarocks-coordinator", "novarocks-mv"]
        .into_iter()
        .map(|owner| (owner.into(), "test-controls".into()))
        .collect()
}

fn statement_observer(plan: &ClusterTestSessionPlan) -> Result<DomainGrant> {
    Ok(DomainGrant {
        domain: "statement-observation".into(),
        grant_id: "exact-statement-observer".into(),
        parameters: json!({"action":"observe","bearer_secret":plan.fresh_domain_secret()?}),
    })
}

/// Append MV recovery launches after an independently authorized initial FE.
pub(in crate::scenarios) fn append_recovery_coordinator(
    plan: &mut ClusterTestSessionPlan,
    grants: Vec<DomainGrant>,
) -> Result<()> {
    let reference = plan.reserve_launch(RoleSlot::Coordinator)?;
    if grants.is_empty() {
        return plan.authorize_ordinary_launch(&reference);
    }
    plan.authorize_launch(&reference, grants, mv_requirements())
}

/// Empty intent slots select an uncontrolled successor explicitly. No action is
/// inferred from a scenario name or an inherited child environment.
pub(in crate::scenarios) fn plan(
    cluster_size: usize,
    original_deadline: Instant,
    coordinator_launches: Vec<FeLaunchIntent>,
) -> Result<ClusterTestSessionPlan> {
    ensure!(cluster_size == 3, "MV scenarios require 1FE+3BE");
    ensure!(
        !coordinator_launches.is_empty(),
        "MV plan has no coordinator launch"
    );
    let mut plan = ClusterTestSessionPlan::new(original_deadline)?;
    let mut observed_writer = coordinator_launches
        .iter()
        .filter_map(|launch| match launch {
            FeLaunchIntent::ObservedMvWriter { token, .. } => Some(*token),
            _ => None,
        });
    let writer_token = observed_writer.next();
    ensure!(
        observed_writer.next().is_none(),
        "MV plan declares more than one observed writer launch"
    );
    let writer_transport = writer_token
        .map(|_| plan.reserve_transport("mv-content-writer-observation"))
        .transpose()?;
    let mut writer_bindings = Vec::new();
    let mut backends = Vec::new();
    for index in 0..cluster_size {
        let backend = plan.reserve_launch(RoleSlot::Backend(index))?;
        let grant = if let Some((token, root)) = writer_token.zip(writer_transport.as_ref()) {
            let action = ObservationAction::ExchangeSnapshot.as_str();
            writer_bindings.push(DomainGrant {
                domain: "execution-observation".into(),
                grant_id: format!("bind-mv-writer-{index}"),
                parameters: json!({
                    "action": format!("bind-{action}"), "root": root, "backend_index": index,
                    "statement_run_token": token, "target_session_id": backend.session_id,
                    "target_process_receipt": backend.process_receipt,
                }),
            });
            Some(DomainGrant {
                domain: "execution-observation".into(),
                grant_id: format!("mv-writer-{index}"),
                parameters: json!({
                    "action": action, "root": root, "backend_index": index,
                    "statement_run_token": token, "target_session_id": backend.session_id,
                    "max_events": 16384,
                }),
            })
        } else {
            None
        };
        backends.push((backend, grant));
    }
    for intent in coordinator_launches {
        let reference = plan.reserve_launch(RoleSlot::Coordinator)?;
        let grants = match intent {
            FeLaunchIntent::Ordinary => {
                plan.authorize_ordinary_launch(&reference)?;
                continue;
            }
            FeLaunchIntent::MvActions(grants) => grants,
            FeLaunchIntent::ObservedMvActions(mut grants) => {
                grants.push(statement_observer(&plan)?);
                grants
            }
            FeLaunchIntent::ObservedMvWriter { mut actions, .. } => {
                actions.push(statement_observer(&plan)?);
                actions.append(&mut writer_bindings);
                actions
            }
        };
        ensure!(
            !grants.is_empty(),
            "controlled MV launch has no explicit action"
        );
        plan.authorize_launch(&reference, grants, mv_requirements())?;
    }
    for (reference, grant) in backends {
        if let Some(grant) = grant {
            plan.authorize_launch(
                &reference,
                vec![grant],
                vec![
                    ("novarocks-server".into(), "test-controls".into()),
                    ("novarocks-native-adapter".into(), "test-controls".into()),
                ],
            )?;
        } else {
            plan.authorize_ordinary_launch(&reference)?;
        }
    }
    plan.validate_selected_intents(cluster_size)?;
    Ok(plan)
}

pub(in crate::scenarios) fn first_refresh_plan(
    cluster_size: usize,
    original_deadline: Instant,
) -> Result<ClusterTestSessionPlan> {
    ensure!(cluster_size == 3, "MV first refresh requires 1FE+3BE");
    let mut plan = ClusterTestSessionPlan::new(original_deadline)?;
    let root = plan.reserve_transport("query-lifecycle-faults")?;
    let coordinator = plan.reserve_launch(RoleSlot::Coordinator)?;
    let backend = plan.reserve_launch(RoleSlot::Backend(0))?;
    let parameters = json!({"action":"bind-task-execution-failure","root":root,"backend_index":0,
        "statement_run_token":FIRST_REFRESH_TOKEN,"target_session_id":backend.session_id,
        "target_process_receipt":backend.process_receipt});
    let mut grants = vec![DomainGrant {
        domain: "native".into(),
        grant_id: "bind-first-refresh-failure".into(),
        parameters,
    }];
    grants.push(statement_observer(&plan)?);
    let mut requirements = mv_requirements();
    requirements.push(("novarocks-native-adapter".into(), "test-controls".into()));
    plan.authorize_launch(&coordinator, grants, requirements)?;
    plan.authorize_launch(
        &backend,
        vec![DomainGrant {
            domain: "native".into(),
            grant_id: "first-refresh-failure".into(),
            parameters: json!({"action":"task-execution-failure","root":root,"backend_index":0,
            "statement_run_token":FIRST_REFRESH_TOKEN,"target_session_id":backend.session_id}),
        }],
        [
            "novarocks-server",
            "novarocks-native-adapter",
            "novarocks-worker",
            "novarocks-execution",
        ]
        .into_iter()
        .map(|owner| (owner.into(), "test-controls".into()))
        .collect(),
    )?;
    for index in 1..cluster_size {
        let reference = plan.reserve_launch(RoleSlot::Backend(index))?;
        plan.authorize_ordinary_launch(&reference)?;
    }
    plan.validate_selected_intents(cluster_size)?;
    Ok(plan)
}

/// Keep the primary result and actual cleanup failure, without converting a
/// missing action or failed drain into a successful scenario.
pub(in crate::scenarios) fn with_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    combine(primary, cleanup)
}

pub(in crate::scenarios) struct ObservedQuery {
    actor: ScanActor<StatementResult>,
}

impl ObservedQuery {
    pub(in crate::scenarios) fn start(
        context: &mut ScenarioContext,
        catalog: &str,
        namespace: &str,
        run_token: &str,
    ) -> Result<Self> {
        Self::start_for(context, catalog, namespace, REWRITE_SQL, run_token, false)
    }

    pub(in crate::scenarios) fn start_for(
        context: &mut ScenarioContext,
        catalog: &str,
        namespace: &str,
        sql: &str,
        run_token: &str,
        selective_projection: bool,
    ) -> Result<Self> {
        let selected = SelectedStatement {
            sql: sql.into(),
            token: run_token.into(),
            faults: Vec::new(),
            deadline: context.deadline(),
        };
        let catalog = catalog.to_owned();
        let namespace = namespace.to_owned();
        let actor = ScanActor::start_with_setup(
            context,
            sql.into(),
            Some(selected),
            move |session| {
                session.execute(format!("USE {catalog}.{namespace}"))?;
                if selective_projection {
                    session.execute(
                        "SET SESSION novarocks_disable_optimizer_rules = 'PushDownPredicateScan'",
                    )?;
                    session
                        .execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
                }
                Ok(())
            },
            Ok,
        )?;
        Ok(Self { actor })
    }

    pub(in crate::scenarios) fn is_finished(&self) -> bool {
        self.actor.is_finished()
    }

    fn finish(self, context: &mut ScenarioContext, action: &str) -> Result<Vec<(i32, i64)>> {
        context.action(action);
        let result = context.remaining(action).and_then(|remaining| {
            self.actor
                .done
                .recv_timeout(remaining)
                .context("exact MV query did not finish")
                .and_then(|result| result.map_err(anyhow::Error::new))
        });
        // The original actor cancels a nonterminal failure, joins its reader,
        // and drains the same exact query binding with the original deadline.
        let result = self.actor.settle(context, result)?;
        crate::scenarios::mv_uea7::mv_rows(&result)
    }

    pub(in crate::scenarios) fn finish_after_release(
        self,
        context: &mut ScenarioContext,
        phase: Result<()>,
        release: Result<()>,
        action: &str,
    ) -> Result<Vec<(i32, i64)>> {
        let phase = with_cleanup(phase, release);
        let result = self.finish(context, action);
        match (phase, result) {
            (Ok(()), result) => result,
            (Err(primary), Ok(_)) => Err(primary),
            (Err(primary), Err(query)) => with_cleanup(Err(primary), Err(query)),
        }
    }
}

/// Each token belongs to one declared coordinator launch.
pub(in crate::scenarios) fn index_first(directory: &Path, token: &str) -> Result<DomainGrant> {
    ensure!(
        directory.is_absolute(),
        "MV first scan directory must be absolute"
    );
    std::fs::create_dir_all(directory)?;
    Ok(action(
        token,
        json!({"action":"index-first","token":token,"directory":directory}),
    ))
}

pub(in crate::scenarios) fn index_release(directory: &Path, token: &str) -> Result<()> {
    let staged = directory.join(format!("{token}.pending"));
    std::fs::write(&staged, token)?;
    std::fs::rename(staged, directory.join(format!("{token}.release")))?;
    Ok(())
}

pub(in crate::scenarios) fn index_events(log: &str, token: &str) -> Result<Vec<Value>> {
    let mut events = Vec::new();
    for line in log.split_inclusive('\n').filter(|l| l.ends_with('\n')) {
        if let Some((_, payload)) = line.split_once(novarocks_observation_markers::MV_INDEX_EVENT) {
            let event: Value = serde_json::from_str(payload.trim())?;
            if event["token"] == token {
                if let Some(first) = events.first() {
                    let first: &Value = first;
                    for key in ["session", "launch", "process"] {
                        ensure!(
                            first[key] == event[key],
                            "MV index token spans multiple {key} identities"
                        );
                    }
                }
                events.push(event);
            }
        }
    }
    Ok(events)
}

pub(in crate::scenarios) fn await_first_scan_hold(
    context: &mut ScenarioContext,
    token: &str,
) -> Result<()> {
    let hit = context.scenario_root().join(format!("{token}.hit"));
    while !hit.try_exists()? {
        let remaining = context.remaining("MV index first scan barrier")?;
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
    verify_first_scan_hold(context, token)
}

pub(in crate::scenarios) fn verify_first_scan_hold(
    context: &mut ScenarioContext,
    token: &str,
) -> Result<()> {
    let events = index_events(&context.handle().fe_log_contents()?, token)?;
    ensure!(
        events.len() == 1
            && events[0]["event"] == "hold"
            && events[0]["round"] == 0
            && events[0]["detail"]["stage"] == "First",
        "expected one unreleased first scan on the original FE: {events:?}"
    );
    context.action(format!("observed first scan barrier {}", events[0]));
    Ok(())
}

pub(in crate::scenarios) fn before_first_scan(
    context: &mut ScenarioContext,
    token: &str,
    foreground: impl FnOnce(&mut ScenarioContext) -> Result<()>,
) -> Result<()> {
    let result = await_first_scan_hold(context, token).and_then(|()| foreground(context));
    let release = (|| {
        index_release(context.scenario_root(), token)?;
        loop {
            let remaining = context.remaining("MV index first scan release")?;
            let events = index_events(&context.handle().fe_log_contents()?, token)?;
            if let [hold, released] = &events[..] {
                ensure!(
                    hold["event"] == "hold" && released["event"] == "released",
                    "unexpected first scan events: {events:?}"
                );
                context.action(format!("released first scan barrier {released}"));
                return Ok(());
            }
            ensure!(
                matches!(&events[..], [hold] if hold["event"] == "hold"),
                "lost first scan barrier before release: {events:?}"
            );
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    })();
    with_cleanup(result, release)
}
