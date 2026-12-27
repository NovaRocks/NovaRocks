// SPDX-License-Identifier: Apache-2.0
//! Compare the consumer receipt and original Worker facts by sequence.
//! Their clocks are independent.
use super::{WORKERS, await_idle};
use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    ScenarioObservation,
};
use crate::scenarios::{
    observation_records::{num, records},
    sql_execution_controls::{SqlIntentOwner, StatementSpec},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use novarocks_observation_markers::{
    COORDINATOR_ROOT_DELIVERED, ObservationAction, ROOT_QUEUE_PROGRESS, ROOT_READ_DECISION,
};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

const SQL: &str = "SELECT rpad('', 1048576 + sequential_number, 'q') AS payload FROM TABLE(sequence(1, 3)) ORDER BY sequential_number";
const WATERMARK: u64 = 32768;

#[derive(Default)]
pub(super) struct SmallWindow(SqlIntentOwner);
impl Scenario for SmallWindow {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.result")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(super::PROGRESS_INPUT)
            .with_workers(WORKERS)
            .with_heavy(crate::scenarios::declarations::EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind consumer receipts, reads and queue progress to the original Root",
            ))
    }
    fn name(&self) -> &'static str {
        "result-delivery/small-window-ack-progress"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        for index in 0..WORKERS {
            launch.config_overlay.set(
                RoleTarget::Be(index),
                RoleFile::Config,
                "sink.max-buffer-size",
                format!("{WATERMARK}B"),
            );
        }
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        backends: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut observations = Vec::new();
        for index in 0..backends {
            for action in [
                ObservationAction::ExchangeSnapshot,
                ObservationAction::RootAcknowledgement,
            ] {
                observations.push((index, action.as_str(), None));
            }
        }
        Ok(Some(self.0.freeze_root_observation(
            vec![StatementSpec {
                sql: SQL.into(),
                faults: vec![],
                observations,
            }],
            backends,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "small window requires three workers"
        );
        let epoch = Instant::now();
        await_idle(context, "small-window", "before", epoch)?;
        let deadline = context.deadline();
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(SQL)?;
        let id = pending.query_id.clone();
        let (pending, binding) = self.0.take(0)?.arm_pending(context, pending, SQL)?;
        let result = session.run_pending(pending);
        let idle = await_idle(context, "small-window", "after", epoch);
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&binding, deadline);
        let receipts = records(
            &context.handle().fe_log_contents()?,
            &[COORDINATOR_ROOT_DELIVERED],
        );
        let mut events = Vec::new();
        for index in 0..WORKERS {
            events.extend(records(
                &context.handle().be_current_log_contents(index)?,
                &[ROOT_QUEUE_PROGRESS, ROOT_READ_DECISION],
            ));
        }
        std::fs::write(
            context.scenario_root().join("small-window.json"),
            serde_json::to_vec_pretty(&json!({
                "query":id,"receipts":receipts,"worker":events,"terminal_pages":result.as_ref().ok().map(|r|r.pages),
                "idle":idle.is_ok(),"drained":drained.is_ok()
            }))?,
        )?;
        let result = result?;
        idle?;
        drained?;
        ensure!(
            result.query_id == id
                && result.is_result_set()
                && result.rows.len() == 3
                && result.pages > 0,
            "incomplete Trino continuation"
        );
        for (index, row) in result.rows.iter().enumerate() {
            let [TrinoValue::Text(text)] = row.as_slice() else {
                anyhow::bail!("expected one payload")
            };
            ensure!(
                text.len() == 1048577 + index && text.bytes().all(|byte| byte == b'q'),
                "payload at row {index} differs"
            );
        }
        verify(&id, &receipts, &events)
    }
}

fn verify(id: &str, receipts: &[Value], events: &[Value]) -> Result<()> {
    let first = receipts.first().context("missing FE receipt")?;
    let same = |row: &Value| {
        ["execution_id", "backend", "stage", "task"]
            .iter()
            .all(|key| first[*key].is_string() && row[*key] == first[*key])
    };
    ensure!(
        receipts.len() >= 3
            && receipts.iter().enumerate().all(|(i, r)| same(r)
                && r["client_query_id"] == id
                && num(r, "sequence").ok() == Some(i as u64 + 1)),
        "receipt identity or sequence changed"
    );
    let mut published = Vec::new();
    let mut delivered = Vec::new();
    let mut retired = Vec::new();
    let mut accepted = 0;
    let mut end = None;
    for event in events {
        ensure!(
            same(event) && num(event, "watermark_bytes")? == WATERMARK,
            "foreign Root or incorrect watermark"
        );
        let used = num(event, "queued_bytes")?;
        let applied = num(event, "accepted_consumed")?;
        if event["marker"] == ROOT_QUEUE_PROGRESS {
            let sequence = num(event, "sequence")?;
            if event["event"] == "published" {
                ensure!(used >= WATERMARK, "segment did not reach watermark");
                published.push(sequence);
            } else if event["event"] == "extended" {
                // The rest of the same input can still fill the unread tail.
                ensure!(
                    used >= WATERMARK && published.contains(&sequence),
                    "extension does not belong to a published segment"
                );
            } else {
                ensure!(
                    matches!(event["event"].as_str(), Some("fetch_ack" | "ack_only"))
                        && applied >= sequence
                        && used < WATERMARK,
                    "invalid queue retirement"
                );
                retired.push(sequence);
            }
            continue;
        }
        let wanted = num(event, "wanted")?;
        let consumed = num(event, "consumed")?;
        let terminal = num(event, "end_sequence")?;
        ensure!(applied >= accepted, "accepted frontier moved backwards");
        accepted = applied;
        if wanted == 0 {
            // The coordinator releases the node without waiting for this ACK, so
            // the Root can close between applying it and answering.
            ensure!(
                matches!(event["outcome"].as_str(), Some("ack_only" | "terminal"))
                    && end == Some(consumed)
                    && applied == consumed,
                "bad optional ACK"
            );
            continue;
        }
        ensure!(
            wanted == delivered.len() as u64 + 1
                && consumed <= delivered.len() as u64
                && applied == consumed,
            "carried ACK differs from FE receipt"
        );
        match event["outcome"].as_str() {
            Some("data") => {
                ensure!(
                    wanted == consumed + 1 && used >= WATERMARK,
                    "data was offered before prior retirement"
                );
                ensure!(
                    wanted != 1 || terminal == 0,
                    "first Data unexpectedly ended the stream"
                );
                delivered.push(wanted);
            }
            Some("end") => ensure!(terminal == wanted, "wrong standalone End"),
            Some("watermark") => ensure!(
                terminal == 0 && used >= WATERMARK,
                "early NotReady below watermark"
            ),
            Some("timeout") => ensure!(
                terminal == 0 && used < WATERMARK,
                "timed wait while saturated"
            ),
            _ => anyhow::bail!("unexpected read decision {event}"),
        }
        if terminal != 0 {
            ensure!(end.is_none_or(|prior| prior == terminal), "End changed");
            end = Some(terminal);
        }
    }
    let count = receipts.len() as u64;
    let expected = (1..=count).collect::<Vec<_>>();
    published.sort_unstable();
    retired.sort_unstable();
    ensure!(
        published == expected && delivered == expected && end == Some(count + 1),
        "missing publication, delivery or End"
    );
    ensure!(
        retired.len() >= expected.len() - 1 && expected.starts_with(&retired),
        "incomplete cumulative retirement"
    );
    Ok(())
}
