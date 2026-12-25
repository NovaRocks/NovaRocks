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

//! The client keeps reading through an outage of the Root Worker's data port.
use super::data_outage::{field, selected_execution};
use super::*;
use crate::scenarios::paimon::scan_statement_actor::combine;
use novarocks_observation_markers::{
    COORDINATOR_ROOT_READ_RECOVERED, TASK_PREPARED_CLIENT_ROOT, TASK_TERMINAL_RETAINED,
};

const ROWS: usize = 40_960;
const OUTAGE: Duration = Duration::from_secs(10);
/// The Root fragment sleeps and widens the rows. Its only input ends early, so
/// the cut port carries nothing but Root reads.
const QUERY: &str = "SELECT g, rpad(CAST(g AS VARCHAR), 512, 'x') \
    FROM (SELECT sequential_number AS g FROM TABLE(sequence(1, 40960)) LIMIT 40960) AS s \
    WHERE CASE WHEN g % 4096 = 0 THEN sleep(1) ELSE TRUE END";

#[derive(Default)]
pub(super) struct RootDataOutage {
    intent: SqlIntentOwner,
}

impl Scenario for RootDataOutage {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.result",
            secondary: &["query.recovery"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind the Root Worker and the end of its input before cutting its Data port",
            ))
    }

    fn name(&self) -> &'static str {
        "result-delivery/root-data-outage-recovers"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            fault_proxies: CrossProcessRpcFaultProxyConfig {
                backend_retained_byte_limits: (0..REQUIRED_BACKENDS)
                    .map(|i| (i, 64 * 1024))
                    .collect(),
            },
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![observed_statement(QUERY)],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let selected = self.intent.take(0)?;
        let before = context.process_ids().backends.clone();
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            context.scenario_root(),
        )?;
        let post = actor.submit(QUERY)?;
        let id = post.assert_success()?["id"]
            .as_str()
            .context("the statement has no query id")?
            .to_owned();
        let mut reader = Reader {
            actor: &actor,
            next: post.next_uri()?,
            seen: vec![0; ROWS],
            delivered: 0,
        };
        let observation = match selected.arm_client_query(context, &id, QUERY) {
            Ok(observation) => observation,
            Err(error) => return combine(Err(error), reader.cancel()),
        };
        let result = exercise(context, &selected, &mut reader, &before).and_then(|execution| {
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &observation,
                    true,
                    context.deadline(),
                )?;
            ensure!(
                terminal.attempt_id == 1 && terminal.execution_id.as_ref() == Some(&execution),
                "the query changed attempt: {terminal:?}"
            );
            Ok(())
        });
        let cancelled = if result.is_err() {
            reader.cancel()
        } else {
            Ok(())
        };
        let deadline = context.deadline();
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        combine(result, combine(cancelled, drained))
    }
}

struct Reader<'a> {
    actor: &'a TrinoClient,
    next: Option<String>,
    seen: Vec<u8>,
    delivered: usize,
}

impl Reader<'_> {
    /// Reads one page and counts each row by its number.
    fn page(&mut self) -> Result<()> {
        let uri = self.next.as_ref().context("the result already ended")?;
        let raw = self.actor.get(uri)?;
        let page = raw.assert_success()?;
        for row in page["data"].as_array().into_iter().flatten() {
            let number = row[0].as_u64().context("the row has no number")?;
            let text = row[1].as_str().context("the row has no text")?;
            ensure!(
                text.len() == 512
                    && text.trim_end_matches('x') == number.to_string()
                    && (1..=ROWS as u64).contains(&number),
                "row {number} has unexpected text"
            );
            self.seen[number as usize - 1] += 1;
            self.delivered += 1;
        }
        self.next = raw.next_uri()?;
        Ok(())
    }

    fn cancel(&mut self) -> Result<()> {
        match self.next.take() {
            Some(uri) => self.actor.delete(&uri).map(|_| ()),
            None => Ok(()),
        }
    }
}

struct Root {
    index: usize,
    execution: String,
    stage: String,
}

fn find_root(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<Option<Root>> {
    let Some(execution) = selected_execution(context, selected)? else {
        return Ok(None);
    };
    for index in 0..REQUIRED_BACKENDS {
        let log = context.handle().be_log_contents(index)?;
        if let Some(line) = log.lines().find(|line| {
            line.contains(TASK_PREPARED_CLIENT_ROOT)
                && field(line, "execution_id") == Some(&execution)
        }) {
            let stage = field(line, "stage")
                .context("the Root marker has no stage")?
                .to_owned();
            return Ok(Some(Root {
                index,
                execution,
                stage,
            }));
        }
    }
    Ok(None)
}

/// Whether the only Task that feeds the Root has finished on its Worker.
fn input_finished(context: &mut ScenarioContext, root: &Root) -> Result<bool> {
    let mut finished = false;
    for index in 0..REQUIRED_BACKENDS {
        let log = context.handle().be_log_contents(index)?;
        for line in log.lines().filter(|line| {
            line.contains(TASK_TERMINAL_RETAINED)
                && field(line, "execution_id") == Some(&root.execution)
        }) {
            ensure!(
                field(line, "stage") != Some(&root.stage),
                "the Root ended before the outage began: {line}"
            );
            ensure!(
                field(line, "state") == Some("FINISHED"),
                "the Root input failed: {line}"
            );
            finished = true;
        }
    }
    Ok(finished)
}

fn exercise(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    reader: &mut Reader<'_>,
    before: &[u32],
) -> Result<String> {
    while reader.delivered == 0 {
        reader.page()?;
    }
    let root = loop {
        if let Some(root) = find_root(context, selected)?
            && input_finished(context, &root)?
        {
            break root;
        }
        thread::sleep(
            RESOURCE_POLL_INTERVAL.min(context.remaining("await the Root input to end")?),
        );
    };
    ensure!(context.remaining("inject the Root Data outage")? > OUTAGE);
    let proxy = context.handle().rpc_data_fault_proxy(root.index)?;
    let start = proxy.rejected_connections();
    let at_cut = reader.delivered;
    ensure!(
        at_cut < ROWS,
        "every row arrived before the outage could begin"
    );
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Drop);
    let rejected = thread::scope(|scope| -> Result<u64> {
        // Reads must continue meanwhile, or no Root read meets the outage.
        let outage = scope.spawn(|| {
            thread::sleep(OUTAGE);
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
            proxy.rejected_connections() - start
        });
        let mut read = Ok(());
        while read.is_ok() && reader.next.is_some() {
            read = reader.page();
        }
        let rejected = outage
            .join()
            .map_err(|_| anyhow::anyhow!("the outage thread panicked"))?;
        read.context("the client read failed across the Root Data outage")?;
        Ok(rejected as u64)
    })?;
    ensure!(
        rejected > 0,
        "no reconnect reached the dropped Data listener"
    );
    ensure!(
        reader.seen.iter().all(|count| *count == 1),
        "some rows were lost or repeated across the outage: {} delivered",
        reader.delivered
    );
    ensure!(
        context.process_ids().backends == before,
        "a Worker process changed during the outage"
    );
    let recovered = loop {
        let log = context.handle().fe_log_contents()?;
        if let Some(line) = log.lines().find(|line| {
            line.contains(COORDINATOR_ROOT_READ_RECOVERED)
                && field(line, "execution_id") == Some(&root.execution)
        }) {
            break line.to_owned();
        }
        thread::sleep(RESOURCE_POLL_INTERVAL.min(context.remaining("await the recovery marker")?));
    };
    context.action(format!(
        "BE[{}] Data was down for {OUTAGE:?} after {at_cut} rows, rejected {rejected} connections, then every one of {ROWS} rows arrived once: {recovered}",
        root.index
    ));
    Ok(root.execution)
}
