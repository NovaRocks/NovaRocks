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

//! Original Trino cursors and one-shot holds shared by FE termination cases.

use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenario::{
    ScenarioContext, ScenarioDeclaration, ScenarioLaunchConfig, definition_input,
};
use crate::scenarios::paimon::scan_statement_actor::combine;
use crate::scenarios::sql_execution_controls::{SelectedStatement, SqlIntentOwner};
use crate::scenarios::trino_protocol::{
    query_observation::{OriginalQuery, with_original_query},
    require_error,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use novarocks_dev_controls::statement_work::HoldReceipt;
use novarocks_test_functional_catalog::InputKind;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

pub(in crate::scenarios) const TERMINATION: Duration = Duration::from_secs(3);

pub(in crate::scenarios) fn declare(declaration: &mut ScenarioDeclaration) {
    for path in [file!(), "src/scenarios/trino_protocol/query_observation.rs"] {
        declaration
            .owned_inputs
            .push(definition_input(path, InputKind::Container));
    }
}

pub(in crate::scenarios) fn configure(launch: &mut ScenarioLaunchConfig) {
    launch.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "task.termination-timeout",
        format!("{}s", TERMINATION.as_secs()),
    );
}

pub(in crate::scenarios) fn with_selected<T>(
    context: &mut ScenarioContext,
    step: &str,
    selected: &SelectedStatement,
    body: impl FnOnce(&mut ScenarioContext, &TrinoClient, &mut OriginalQuery, RawResponse) -> Result<T>,
) -> Result<T> {
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join(step),
    )?;
    with_selected_client(context, step, selected, actor, body)
}

/// The same hold for a client the scenario configured itself.
pub(in crate::scenarios) fn with_selected_client<T>(
    context: &mut ScenarioContext,
    step: &str,
    selected: &SelectedStatement,
    actor: TrinoClient,
    body: impl FnOnce(&mut ScenarioContext, &TrinoClient, &mut OriginalQuery, RawResponse) -> Result<T>,
) -> Result<T> {
    with_original_query(&actor, &selected.sql, |query| {
        let observation = selected.arm_client_query(context, &query.id, &selected.sql)?;
        query.observation = Some(observation.clone());
        let outcome = (|| {
            let first = query.get(&actor)?;
            first.assert_success()?;
            ensure!(query.open, "{step} completed before the selected hold");
            context.action(format!("{step} began as query {}", query.id));
            body(context, &actor, query, first)
        })();
        let deadline = context.deadline();
        combine(
            outcome,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, deadline),
        )
    })
}

pub(in crate::scenarios) fn replay(
    actor: &TrinoClient,
    query: &OriginalQuery,
    page: &RawResponse,
) -> Result<()> {
    ensure!(!query.open, "Replaying a non-terminal query");
    let repeated = actor.get(&query.uri)?;
    ensure!(
        repeated.status == page.status
            && repeated.body == page.body
            && repeated.semantic_headers() == page.semantic_headers(),
        "Terminal replay changed for query {}",
        query.id
    );
    Ok(())
}

pub(in crate::scenarios) fn cancel(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    query: &mut OriginalQuery,
    disposition: Option<&str>,
) -> Result<RawResponse> {
    let started = Instant::now();
    query.cancel(actor)?;
    let acknowledged = started.elapsed();
    let terminal = query.get(actor)?;
    let elapsed = started.elapsed();
    let value = require_error(&terminal, (3, "USER_CANCELED", "USER_ERROR"))?;
    ensure!(
        value["id"] == query.id,
        "Cancellation returned another query"
    );
    let message = value["error"]["message"]
        .as_str()
        .context("Missing Trino cancellation detail")?;
    if let Some(effect) = disposition {
        ensure!(
            message.contains(&format!("external effect disposition={effect}")),
            "Cancellation lost {effect}: {message}"
        );
    }
    let unknown = disposition == Some("CommitUnknown");
    ensure!(
        message.contains("do_not_retry=true") == unknown
            && message.contains("do not retry statement") == unknown,
        "Retry instruction disagrees with the handoff: {message}"
    );
    // The protocol GET long-polls for up to one second. Time both HTTP
    // exchanges against one termination window plus that transport budget.
    ensure!(
        elapsed < TERMINATION + Duration::from_secs(1),
        "Cancellation crossed a second wait: DELETE={acknowledged:?}, terminal={elapsed:?}"
    );
    context.action(format!("query {} USER_CANCELED effect={disposition:?}, DELETE={acknowledged:?}, terminal={elapsed:?}", query.id));
    replay(actor, query, &terminal)?;
    Ok(terminal)
}

pub(in crate::scenarios) fn require_ready(context: &mut ScenarioContext) -> Result<()> {
    context.recheck_live_process_launch_identities()?;
    for path in ["/readyz", "/cluster-readyz"] {
        let timeout = context.remaining(path)?.min(Duration::from_secs(1));
        let response = context.handle().coordinator_management_get(path, timeout)?;
        ensure!(
            response.status == 200,
            "Original coordinator {path} returned {}",
            response.status
        );
    }
    Ok(())
}

/// The private directory belongs to the pre-launch session, including on
/// failures. A reader never releases another nomination's operation.
pub(in crate::scenarios) struct Hold {
    directory: PathBuf,
    hit: HoldReceipt,
    released: bool,
}

fn receipt(context: &ScenarioContext, path: PathBuf) -> Result<HoldReceipt> {
    loop {
        if path.try_exists()? {
            return Ok(serde_json::from_slice(&fs::read(&path)?)?);
        }
        std::thread::sleep(
            context
                .remaining("observe selected FE hold")?
                .min(Duration::from_millis(20)),
        );
    }
}

impl Hold {
    pub(in crate::scenarios) fn entered(
        context: &mut ScenarioContext,
        intent: &SqlIntentOwner,
        selected: &SelectedStatement,
        point: &str,
    ) -> Result<Self> {
        let directory = intent.hold_directory(selected)?;
        let hit = receipt(context, directory.join("entered"))?;
        let held = Self {
            directory,
            hit,
            released: false,
        };
        ensure!(
            held.hit.token == selected.token
                && held.hit.action == point
                && held.hit.process == context.process_ids().coordinator
                && held.hit.session_key != 0
                && held.hit.generation != 0,
            "FE hold did not bind the selected statement"
        );
        held.require_pending()?;
        context.action(format!(
            "{point} entered on FE {} session {} generation {}",
            held.hit.process, held.hit.session_key, held.hit.generation
        ));
        Ok(held)
    }
    pub(in crate::scenarios) fn require_pending(&self) -> Result<()> {
        ensure!(
            !self.released
                && !self.directory.join("release").try_exists()?
                && !self.directory.join("released").try_exists()?,
            "FE hold ended early"
        );
        Ok(())
    }
    pub(in crate::scenarios) fn release(&mut self, context: &mut ScenarioContext) -> Result<()> {
        self.require_pending()?;
        fs::File::create_new(self.directory.join("release"))?;
        self.released = true;
        let exit = receipt(context, self.directory.join("released"))?;
        ensure!(exit == self.hit, "Released a different statement hold");
        context.action(format!(
            "{} released on the original statement",
            exit.action
        ));
        Ok(())
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if !self.released
            && let Err(error) = fs::File::create_new(self.directory.join("release"))
        {
            eprintln!("Release selected FE statement during cleanup failed: {error}");
        }
    }
}
