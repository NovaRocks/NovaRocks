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

use super::*;
use novarocks_observation_markers::{self as mark, ObservationAction};
use std::net::SocketAddr;

pub(super) fn declare(mut declaration: ScenarioDeclaration) -> ScenarioDeclaration {
    declaration
        .owned_inputs
        .push(crate::scenario::definition_input(
            file!(),
            novarocks_test_functional_catalog::InputKind::Container,
        ));
    declaration
}

pub(super) fn spec(sql: &str) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: vec![],
        observations: (0..REQUIRED_BACKENDS)
            .flat_map(|index| {
                [
                    ObservationAction::TaskProtocol,
                    ObservationAction::NodeExecutionLifecycle,
                ]
                .map(|a| (index, a.as_str(), Some(1)))
            })
            .collect(),
    }
}

pub(super) fn wait(context: &ScenarioContext, reason: &str) -> Result<()> {
    thread::sleep(context.remaining(reason)?.min(Duration::from_millis(20)));
    Ok(())
}

pub(super) fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let mut matches = line
        .split_ascii_whitespace()
        .filter_map(|part| part.split_once('='))
        .filter(|(k, _)| *k == name);
    let (_, value) = matches.next()?;
    matches.next().is_none().then_some(value)
}

pub(super) fn marked(line: &str, marker: &str) -> bool {
    line.split_ascii_whitespace().any(|part| part == marker)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stream {
    pub index: usize,
    pub backend: String,
    pub execution: String,
    pub generation: u64,
    pub connection: u64,
    pub peer: SocketAddr,
}

impl Stream {
    pub fn selected(
        context: &mut ScenarioContext,
        index: usize,
        selected: &SelectedStatement,
    ) -> Result<Self> {
        Self::selected_event(context, index, selected, "caught_up")
    }

    // Reconciliation can select a new generation whose initial snapshot
    // includes the withheld counter. It cannot report catch-up yet.
    pub fn counter_stream(
        context: &mut ScenarioContext,
        index: usize,
        selected: &SelectedStatement,
    ) -> Result<Self> {
        Self::selected_event(context, index, selected, "opened")
    }

    fn selected_event(
        context: &mut ScenarioContext,
        index: usize,
        selected: &SelectedStatement,
        event: &str,
    ) -> Result<Self> {
        let binding = context
            .handle()
            .selected_execution_observation_binding(
                index,
                ObservationAction::TaskProtocol.as_str(),
                &selected.token,
                Some(1),
            )?
            .context("missing original Task binding")?;
        let execution = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        Self::observed(
            context,
            index,
            binding.process()?.to_string(),
            execution,
            None,
            event,
        )
    }

    pub fn caught_up(
        context: &mut ScenarioContext,
        index: usize,
        backend: String,
        execution: String,
        generation: Option<u64>,
    ) -> Result<Self> {
        Self::observed(context, index, backend, execution, generation, "caught_up")
    }

    fn observed(
        context: &mut ScenarioContext,
        index: usize,
        backend: String,
        execution: String,
        generation: Option<u64>,
        event: &str,
    ) -> Result<Self> {
        let started = Instant::now();
        loop {
            ensure!(
                started.elapsed() < Duration::from_secs(5),
                "subscription did not report {event} in its original open budget: BE[{index}] backend={backend} execution={execution} generation={generation:?}"
            );
            let log = context.handle().be_log_contents(index)?;
            for line in log.lines().rev().filter(|line| {
                marked(line, mark::NODE_EXECUTION_SUBSCRIPTION)
                    && field(line, "backend") == Some(backend.as_str())
                    && field(line, "execution_id") == Some(execution.as_str())
                    && field(line, "event") == Some(event)
            }) {
                let seen = field(line, "generation")
                    .context("missing generation")?
                    .parse::<u64>()?;
                if generation.is_some_and(|expected| seen != expected) {
                    continue;
                }
                let stream = Self {
                    index,
                    backend: backend.clone(),
                    execution: execution.clone(),
                    generation: seen,
                    connection: field(line, "connection_id")
                        .context("missing connection")?
                        .parse()?,
                    peer: field(line, "peer").context("missing peer")?.parse()?,
                };
                ensure!(seen > 0, "zero subscription generation");
                if stream.exited(&log)? {
                    ensure!(
                        event == "opened",
                        "original subscription exited before observation: {stream:?}"
                    );
                    break;
                }
                context.action(format!("observed subscription {event}: {stream:?}"));
                return Ok(stream);
            }
            wait(
                context,
                "observe the selected original subscription after catch-up",
            )?;
        }
    }

    pub fn matches(&self, line: &str, marker: &str) -> bool {
        marked(line, marker)
            && field(line, "execution_id") == Some(self.execution.as_str())
            && field(line, "backend") == Some(self.backend.as_str())
    }

    pub fn event(&self, line: &str, event: &str) -> bool {
        self.matches(line, mark::NODE_EXECUTION_SUBSCRIPTION)
            && field(line, "event") == Some(event)
            && field(line, "generation").and_then(|v| v.parse().ok()) == Some(self.generation)
            && self.same_connection(line)
    }

    pub fn same_connection(&self, line: &str) -> bool {
        field(line, "connection_id").and_then(|v| v.parse().ok()) == Some(self.connection)
            && field(line, "peer").and_then(|v| v.parse().ok()) == Some(self.peer)
    }

    pub fn exited(&self, log: &str) -> Result<bool> {
        let exits = log
            .lines()
            .filter(|line| self.event(line, "exited"))
            .count();
        ensure!(exits <= 1, "duplicate stream exit: {self:?}");
        Ok(exits == 1)
    }

    pub fn await_exit(&self, context: &mut ScenarioContext) -> Result<()> {
        while !self.exited(&context.handle().be_log_contents(self.index)?)? {
            wait(context, "observe exact original stream exit")?;
        }
        Ok(())
    }

    pub fn sends(
        &self,
        context: &mut ScenarioContext,
        kind: &str,
        budget_ms: u64,
    ) -> Result<usize> {
        let mut count = 0;
        let mut remaining = budget_ms;
        for line in context.handle().fe_log_contents()?.lines().filter(|line| {
            self.matches(line, mark::NODE_EXECUTION_CLEANUP_SENT)
                && field(line, "kind") == Some(kind)
        }) {
            let wait = field(line, "wait_ms")
                .context("missing submitted cleanup budget")?
                .parse::<u64>()?;
            ensure!(
                wait > 0 && wait <= remaining,
                "cleanup attempt exceeded its original remaining budget {remaining}: {line}"
            );
            remaining = wait;
            count += 1;
        }
        context.action(format!("{} {}: {count} {kind} submissions, original {budget_ms}ms, final remaining {remaining}ms", self.backend,self.execution));
        Ok(count)
    }

    pub fn abandoned(
        &self,
        context: &mut ScenarioContext,
        selected: &SelectedStatement,
    ) -> Result<bool> {
        let [abandon, stop] =
            context
                .handle()
                .i4_node_execution_records(self.index, &selected.token, 1)?;
        let log = context.handle().be_log_contents(self.index)?;
        ensure!(
            !log.lines()
                .any(|line| self.matches(line, mark::NODE_EXECUTION_ABORT_APPLIED)),
            "FE Abort arrived before local abandonment: {self:?}"
        );
        let (Some(a), Some(s)) = (abandon, stop) else {
            return Ok(false);
        };
        let owner = field(&a, "coordinator").context("missing abandonment owner")?;
        let epoch = field(&a, "close_epoch").context("missing close epoch")?;
        ensure!(
            a.lines().count() == 1
                && s.lines().count() == 1
                && self.matches(&a, mark::NODE_EXECUTION_ABANDONED)
                && self.matches(&s, mark::NODE_EXECUTION_TERMINATION_COMPLETED)
                && field(&s, "cause") == Some("ABANDONED")
                && field(&s, "coordinator") == Some(owner)
                && epoch.parse::<u64>()? > 0
                && field(&s, "close_epoch") == Some(epoch)
                && log
                    .lines()
                    .any(|l| self.matches(l, mark::NODE_EXECUTION_HEADER_APPLIED)
                        && field(l, "coordinator") == Some(owner))
                && self.exited(&log)?,
            "unmatched local abandonment records: {a:?}, {s:?}, {self:?}"
        );
        context.action(format!("matched {} and {}", a.trim(), s.trim()));
        Ok(true)
    }

    pub fn retired_abort(
        &self,
        context: &mut ScenarioContext,
        selected: &SelectedStatement,
    ) -> Result<()> {
        let count = self.sends(context, "Abort", REMOTE_CLEANUP_TIMEOUT_MS)?;
        ensure!(count > 0, "missing original FE Abort attempt: {self:?}");
        while !self.abandoned(context, selected)? {
            wait(
                context,
                "observe BE abandonment while Abort remains blocked",
            )?;
        }
        ensure!(
            self.sends(context, "Abort", REMOTE_CLEANUP_TIMEOUT_MS)? == count,
            "new Abort after cleanup retirement: {self:?}"
        );
        context.action(format!("original Abort sends remained at {count} from remote-unknown retirement through BE abandonment"));
        Ok(())
    }
}
