// SPDX-License-Identifier: Apache-2.0

//! Synchronous clients keep the original continuations until retirement.
//! A first GET can precede authorization. Only admission events plus the
//! coordinator's counts establish that a particular request is waiting.

use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenario::ScenarioContext;
use crate::scenarios::query_concurrency::{IO_TIMEOUT_CAP, bounded_io_timeout, coordinator_state};
use crate::scenarios::trino_protocol::{
    query_observation::{OriginalQuery, observe, with_original_query},
    require_error,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

pub(super) const SOURCE: &str = file!();
pub(super) const ONE: &str = "SELECT 1";
const MULTI: &str = "SELECT sequential_number, rpad('', 600000, 'z') FROM TABLE(sequence(1, 4)) ORDER BY sequential_number";
const REJECTIONS: &str =
    "novarocks_coordinator_workload_admission_rejected_total{kind=\"statement\"} ";
pub(super) type Group = &'static [&'static str];
pub(super) type Code = (i64, &'static str, &'static str);
pub(super) const INTERNAL: Code = (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR");
pub(super) const FULL: Code = (131074, "QUERY_QUEUE_FULL", "INSUFFICIENT_RESOURCES");
pub(super) const FULL_MESSAGE: &str = "Too many queued queries for the selected resource group";

pub(super) struct Terminal {
    pub id: String,
    uri: String,
    response: RawResponse,
}

impl Terminal {
    pub fn replay(&self, actor: &TrinoClient) -> Result<()> {
        let replay = actor.get(&self.uri)?;
        ensure!(
            replay.status == self.response.status
                && replay.body == self.response.body
                && replay.semantic_headers() == self.response.semantic_headers(),
            "terminal replay changed for {}",
            self.id
        );
        Ok(())
    }
}

pub(super) struct Trial<'a> {
    pub context: &'a mut ScenarioContext,
    alice: TrinoClient,
    pub restricted: TrinoClient,
    pub observer: TrinoClient,
    pub blind: TrinoClient,
    held: BTreeMap<&'static str, Held>,
}

fn check_id(query: &OriginalQuery, page: &Value) -> Result<()> {
    ensure!(
        page["id"] == query.id,
        "page lost the original ID {}",
        query.id
    );
    Ok(())
}

fn detail(query: &OriginalQuery) -> Result<Value> {
    // QueryDetails::read verifies the original POST identity.
    query.details.read(Some(false))?.assert_success()
}

// Query details alone are safe during an idle recovery window. The
// independent system table check below submits a new statement.
pub(in crate::scenarios::query_concurrency) fn await_queued(
    query: &OriginalQuery,
    name: &str,
    deadline: Instant,
) -> Result<Value> {
    loop {
        let info = detail(query)?;
        ensure!(
            info["state"] == "QUEUED" && info["nova"]["grantedAt"].is_null(),
            "{name} escaped queue: {info}"
        );
        if info["nova"]["queuedAt"].is_string() {
            return Ok(info);
        }
        ensure!(
            Instant::now() < deadline,
            "{name} never entered the queue: {info}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

// Empty expected segments denote a request that failed before submission.
fn path(info: &Value, group: Group) -> Result<()> {
    if group.is_empty() {
        ensure!(
            info.get("resourceGroupId").is_none()
                && info["nova"].get("resourceGroupWaitMillis").is_none(),
            "failed before admission but published a group: {info}"
        );
    } else {
        ensure!(
            info["resourceGroupId"] == json!(group)
                && info["nova"]["resourceGroupWaitMillis"].is_u64(),
            "expected path {group:?}: {info}"
        );
    }
    Ok(())
}

fn table(
    observer: &TrinoClient,
    query: &OriginalQuery,
    group: Group,
    state: Option<&str>,
    error: Option<Code>,
) -> Result<()> {
    let row =
        observe(observer, &query.id)?.with_context(|| format!("missing query {}", query.id))?;
    let expected = if group.is_empty() {
        Value::Null
    } else {
        json!(group)
    };
    ensure!(
        row["resource_group_id"] == expected
            && state.is_none_or(|value| row["state"] == value)
            && row["error_code"] == json!(error.map(|code| code.1))
            && row["error_type"] == json!(error.map(|code| code.2)),
        "unexpected queries row, expected {group:?} in {state:?}: {row:?}"
    );
    Ok(())
}

fn check_terminal(
    observer: &TrinoClient,
    query: &OriginalQuery,
    group: Group,
    response: RawResponse,
    error: Option<Code>,
    message: Option<&str>,
) -> Result<(Terminal, Value)> {
    let page = match error {
        None => response.assert_success()?,
        Some(code) => require_error(&response, code)?,
    };
    check_id(query, &page)?;
    let state = if error.is_some() {
        "FAILED"
    } else {
        "FINISHED"
    };
    ensure!(
        !query.open
            && page.get("nextUri").is_none()
            && page.get("data").is_none()
            && page["stats"]["state"] == state,
        "invalid terminal for {}: {page}",
        query.id
    );
    let info = detail(query)?;
    path(&info, group)?;
    ensure!(
        info["state"] == state && info["queryStats"]["endTime"].is_string(),
        "expected terminal state {state}: {info}"
    );
    if let Some((code, name, kind)) = error {
        ensure!(
            info["errorCode"] == json!({"code":code,"name":name,"type":kind})
                && !page["error"].to_string().contains("private-marker")
                && !info["failureInfo"].to_string().contains("private-marker"),
            "terminal error differs from query detail: {info}"
        );
        if let Some(message) = message {
            ensure!(
                page["error"]["message"] == message
                    && info["failureInfo"]["message"] == message
                    && info["failureInfo"]["errorCode"] == info["errorCode"],
                "expected {message:?}, got {} and {}",
                page["error"],
                info["failureInfo"]
            );
        }
    }
    table(observer, query, group, Some(state), error)?;
    Ok((
        Terminal {
            id: query.id.clone(),
            uri: query.uri.clone(),
            response,
        },
        info,
    ))
}

enum Admission {
    Refused,
    Waiting,
    Withdrawn,
    Running { waited: bool },
    Released { waited: bool },
}

fn events(info: &Value, expected: Admission) -> Result<()> {
    use Admission::*;
    let queued = match expected {
        Refused => false,
        Waiting | Withdrawn => true,
        Running { waited } | Released { waited } => waited,
    };
    let nova = &info["nova"];
    for (field, expected) in [
        ("queuedAt", queued),
        ("dequeuedAt", queued && !matches!(expected, Waiting)),
        (
            "grantedAt",
            matches!(expected, Running { .. } | Released { .. }),
        ),
        ("releasedAt", matches!(expected, Released { .. })),
    ] {
        let observed = nova.get(field);
        ensure!(
            if expected {
                observed.is_some_and(Value::is_string)
            } else {
                observed.is_none()
            },
            "expected {field} presence={expected} for {}: {nova}",
            info["queryId"]
        );
    }
    if !queued && info.get("resourceGroupId").is_some() {
        ensure!(
            nova["resourceGroupWaitMillis"] == 0,
            "direct decision reported a wait: {nova}"
        );
    }
    Ok(())
}

impl<'a> Trial<'a> {
    pub fn new(context: &'a mut ScenarioContext, directory: &str) -> Result<Self> {
        let actor = |user: &str| {
            TrinoClient::new(
                context.trino_port(),
                user,
                context.deadline(),
                &context.scenario_root().join(directory).join(user),
            )
        };
        Ok(Self {
            alice: actor("alice")?,
            restricted: actor("restricted")?,
            observer: actor("observer")?,
            blind: actor("blind")?,
            held: BTreeMap::new(),
            context,
        })
    }

    pub fn source(&self, source: &str) -> TrinoClient {
        self.alice.with_session(&[("x-trino-source", source)])
    }

    // Reserve one normal management I/O interval for cancellation on timeout.
    fn deadline(&self) -> Result<Instant> {
        let remaining = self.context.remaining("advance resource group queries")?;
        ensure!(
            remaining > IO_TIMEOUT_CAP,
            "only query cleanup time remains"
        );
        Ok(
            (Instant::now() + Duration::from_secs(30))
                .min(self.context.deadline() - IO_TIMEOUT_CAP),
        )
    }

    pub fn rejected(&mut self) -> Result<u64> {
        let timeout = bounded_io_timeout(self.context, "scrape coordinator admission counter")?;
        let response = self
            .context
            .handle()
            .coordinator_management_get("/metrics", timeout)?;
        ensure!(
            response.status == 200 && !response.body.contains("private-marker"),
            "metrics unavailable or disclosed a dynamic group"
        );
        let mut samples = response
            .body
            .lines()
            .filter_map(|line| line.strip_prefix(REJECTIONS));
        let value = samples
            .next()
            .context("missing statement admission rejection counter")?
            .trim()
            .parse()?;
        ensure!(
            samples.next().is_none(),
            "duplicate statement rejection counter"
        );
        self.context.action(format!("observed {REJECTIONS}{value}"));
        Ok(value)
    }

    pub fn select(&mut self, actor: &TrinoClient, sql: &str, group: Group) -> Result<()> {
        self.complete(actor, sql, group, None, None)?;
        Ok(())
    }

    pub fn refuse(
        &mut self,
        actor: &TrinoClient,
        sql: &str,
        group: Group,
        code: Code,
        message: Option<&str>,
    ) -> Result<Terminal> {
        self.complete(actor, sql, group, Some(code), message)
    }

    pub fn full(&mut self, source: &str, sql: &str, group: Group) -> Result<()> {
        self.refuse(&self.source(source), sql, group, FULL, Some(FULL_MESSAGE))?;
        Ok(())
    }

    fn complete(
        &mut self,
        actor: &TrinoClient,
        sql: &str,
        group: Group,
        error: Option<Code>,
        message: Option<&str>,
    ) -> Result<Terminal> {
        let deadline = self.deadline()?;
        self.heartbeat()?;
        let terminal = with_original_query(actor, sql, |query| {
            let mut rows = Vec::new();
            let response = loop {
                ensure!(Instant::now() < deadline, "no terminal for {}", query.id);
                let reply = query.get(actor)?;
                if !query.open {
                    break reply;
                }
                let page = reply.assert_success()?;
                check_id(query, &page)?;
                if let Some(data) = page["data"].as_array() {
                    rows.extend(data.iter().cloned());
                }
            };
            let (terminal, info) =
                check_terminal(&self.observer, query, group, response, error, message)?;
            if error.is_some() {
                ensure!(rows.is_empty(), "refusal delivered data for {}", query.id);
                events(&info, Admission::Refused)?;
            } else {
                events(&info, Admission::Released { waited: false })?;
                if sql.starts_with("EXPLAIN (TYPE VALIDATE)") {
                    ensure!(rows == [json!([true])], "wrong validation result: {rows:?}");
                    ensure!(
                        info["nova"]["executions"]
                            .as_array()
                            .is_some_and(Vec::is_empty),
                        "validation created a distributed execution: {info}"
                    );
                } else if sql.starts_with("EXPLAIN ANALYZE") {
                    ensure!(
                        rows.iter()
                            .any(|row| row[0].as_str().is_some_and(|s| s.contains(" / Rows: 4")))
                            && info["nova"]["executions"]
                                .as_array()
                                .is_some_and(|executions| !executions.is_empty()),
                        "expected a distributed profile for four rows: {rows:?}"
                    );
                } else {
                    ensure!(rows == [json!([1])], "wrong SELECT result: {rows:?}");
                }
            }
            Ok(terminal)
        })?;
        self.context.action(format!(
            "{} terminal {:?}",
            terminal.id,
            error.map(|code| code.1)
        ));
        self.check()?;
        Ok(terminal)
    }
}

struct Held {
    actor: TrinoClient,
    query: OriginalQuery,
    group: Group,
    started_queued: bool,
    rows: usize,
}

impl Held {
    fn next_data(&mut self, deadline: Instant) -> Result<()> {
        ensure!(
            self.query.open && Instant::now() < deadline,
            "no next data page for {}",
            self.query.id
        );
        let page = self.query.get(&self.actor)?.assert_success()?;
        check_id(&self.query, &page)?;
        ensure!(
            self.query.open,
            "early terminal for {} after {} rows",
            self.query.id,
            self.rows
        );
        for row in page["data"].as_array().into_iter().flatten() {
            self.rows += 1;
            ensure!(
                row[0] == self.rows
                    && row[1].as_str().is_some_and(
                        |value| value.len() == 600000 && value.bytes().all(|byte| byte == b'z')
                    ),
                "missing or damaged row {} for {}",
                self.rows,
                self.query.id
            );
        }
        Ok(())
    }

    fn pause(&mut self, deadline: Instant) -> Result<()> {
        while self.rows == 0 {
            self.next_data(deadline)?;
        }
        ensure!(self.rows < 4, "no unconsumed data for {}", self.query.id);
        Ok(())
    }

    fn check(&self) -> Result<()> {
        self.query.heartbeat(&self.actor)?;
        let info = detail(&self.query)?;
        path(&info, self.group)?;
        ensure!(info["state"] != "FAILED", "unexpected failure: {info}");
        if self.rows == 0 {
            events(&info, Admission::Waiting)?;
            ensure!(
                info["state"] == "QUEUED" && info["queryStats"]["executionStartTime"].is_null(),
                "queued request started: {info}"
            );
        } else {
            let waited = self.started_queued;
            let expected = if self.rows == 4 {
                Admission::Released { waited }
            } else {
                Admission::Running { waited }
            };
            events(&info, expected)?;
        }
        Ok(())
    }

    fn cleanup(&mut self) -> Result<()> {
        if self.query.open {
            let cancel = self.actor.delete(&self.query.uri)?;
            ensure!(
                matches!(cancel.status, 204 | 404),
                "cleanup DELETE returned {}",
                cancel.status
            );
            if cancel.status == 204 {
                let last = self.query.get(&self.actor)?;
                ensure!(
                    last.status == 404 || last.status == 200 && !self.query.open,
                    "cleanup did not retire the continuation"
                );
            }
        }
        let info = detail(&self.query)?;
        ensure!(
            matches!(info["state"].as_str(), Some("FINISHED" | "FAILED")),
            "cleanup lost the original terminal: {info}"
        );
        Ok(())
    }
}

impl Trial<'_> {
    fn heartbeat(&self) -> Result<()> {
        for held in self.held.values() {
            held.query.heartbeat(&held.actor)?;
        }
        Ok(())
    }

    // A multi-page request outlives its submit call. Register it before
    // claiming it, so even a failed first GET has an owner for cleanup.
    fn start(
        &mut self,
        name: &'static str,
        actor: TrinoClient,
        group: Group,
        waiting: bool,
    ) -> Result<()> {
        let deadline = self.deadline()?;
        self.heartbeat()?;
        ensure!(!self.held.contains_key(name), "duplicate holder {name}");
        let post = actor.submit(MULTI)?;
        let details = actor.bind_query_details(&post)?;
        let query = OriginalQuery {
            id: details.id().into(),
            details,
            uri: post.next_uri()?.context("POST omitted continuation")?,
            open: true,
            observation: None,
        };
        self.context
            .action(format!("{name} submitted as {} for {group:?}", query.id));
        self.held.insert(
            name,
            Held {
                actor,
                query,
                group,
                started_queued: waiting,
                rows: 0,
            },
        );
        let held = self.held.get_mut(name).context("lost submitted query")?;
        ensure!(post.assert_success()?["stats"]["state"] == "QUEUED");
        if waiting {
            held.next_data(deadline)?;
            ensure!(held.rows == 0, "{name} returned data instead of waiting");
            await_queued(&held.query, name, deadline)?;
        } else {
            held.pause(deadline)?;
        }
        held.check()?;
        table(
            &self.observer,
            &held.query,
            group,
            waiting.then_some("QUEUED"),
            None,
        )?;
        self.check()
    }

    pub fn hold(&mut self, name: &'static str, source: &str, group: Group) -> Result<()> {
        self.start(name, self.source(source), group, false)
    }

    pub fn queue(&mut self, name: &'static str, source: &str, group: Group) -> Result<()> {
        self.start(name, self.source(source), group, true)
    }

    pub fn queue_priority(
        &mut self,
        name: &'static str,
        source: &str,
        group: Group,
        priority: u32,
    ) -> Result<()> {
        let actor = self
            .source(source)
            .with_session(&[("x-trino-session", &format!("query_priority={priority}"))]);
        self.start(name, actor, group, true)
    }

    // Observe exact occupancy only after the independent SQL observer has
    // consumed its result. An extra or missing grant cannot hide behind a
    // correct total because we verify the events for every open cursor.
    pub fn check(&mut self) -> Result<()> {
        let mut running = 0;
        let mut waiting = 0;
        for (name, held) in &self.held {
            held.check().with_context(|| format!("checking {name}"))?;
            if held.rows == 0 {
                waiting += 1;
            } else if held.rows < 4 {
                running += 1;
            }
        }
        let deadline = self.deadline()?;
        loop {
            let state = coordinator_state(self.context)?;
            let governance = &state.workload.governance;
            if (governance.admitted_queries, governance.queued_queries) == (running, waiting) {
                self.context
                    .action(format!("observed {running} admitted and {waiting} queued"));
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "expected {running} admitted and {waiting} queued, got {}",
                state.diagnostic()
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    pub fn winner(&mut self, candidates: &[&'static str]) -> Result<&'static str> {
        let deadline = self.deadline()?;
        loop {
            let mut winner = None;
            for &name in candidates {
                let held = &self.held[name];
                ensure!(held.rows == 0, "{name} was already running");
                let info = detail(&held.query)?;
                path(&info, held.group)?;
                ensure!(
                    info["state"] != "FAILED",
                    "{name} failed instead of advancing: {info}"
                );
                if info["nova"]["grantedAt"].is_string() {
                    ensure!(
                        winner.replace(name).is_none(),
                        "two grants for one slot: {candidates:?}"
                    );
                }
            }
            if let Some(name) = winner {
                let held = self.held.get_mut(name).context("lost winner")?;
                held.pause(deadline)?;
                table(&self.observer, &held.query, held.group, None, None)?;
                self.context
                    .action(format!("{name} received the next grant"));
                self.check()?;
                return Ok(name);
            }
            ensure!(Instant::now() < deadline, "no grant among {candidates:?}");
            self.heartbeat()?;
            thread::sleep(Duration::from_millis(25));
        }
    }

    pub fn grant(&mut self, expected: &'static str) -> Result<()> {
        let candidates: Vec<_> = self
            .held
            .iter()
            .filter(|(_, h)| h.rows == 0)
            .map(|(&name, _)| name)
            .collect();
        let winner = self.winner(&candidates)?;
        ensure!(
            winner == expected,
            "expected {expected} to advance, got {winner}"
        );
        Ok(())
    }

    pub fn id(&self, name: &str) -> &str {
        &self.held[name].query.id
    }

    pub fn cancel_waiter(&mut self, name: &str) -> Result<()> {
        let deadline = self.deadline()?;
        let held = self.held.get_mut(name).context("missing waiter")?;
        ensure!(held.rows == 0 && held.started_queued);
        let response = self.observer.request(
            reqwest::Method::PUT,
            &format!("{}/killed", held.query.details.uri()),
            Some("cancel resource group waiter"),
            &[],
        )?;
        ensure!(
            response.status == 202,
            "management kill returned {}",
            response.status
        );
        let response = loop {
            ensure!(Instant::now() < deadline, "no kill receipt for {name}");
            let response = held.query.get(&held.actor)?;
            if !held.query.open {
                break response;
            }
            check_id(&held.query, &response.assert_success()?)?;
        };
        check_terminal(
            &self.observer,
            &held.query,
            held.group,
            response,
            Some((38, "ADMINISTRATIVELY_KILLED", "USER_ERROR")),
            None,
        )?;
        loop {
            let info = detail(&held.query)?;
            if info["nova"]["dequeuedAt"].is_string() {
                events(&info, Admission::Withdrawn)?;
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "cancelled {name} was never removed"
            );
            thread::sleep(Duration::from_millis(25));
        }
        self.held.remove(name);
        self.check()
    }

    pub fn last_data(&mut self, name: &str) -> Result<()> {
        let deadline = self.deadline()?;
        self.heartbeat()?;
        let held = self.held.get_mut(name).context("missing holder")?;
        ensure!(
            (1..4).contains(&held.rows),
            "{name} did not pause with unconsumed rows"
        );
        while held.rows < 4 {
            held.next_data(deadline)?;
        }
        ensure!(held.rows == 4, "{name} returned extra rows");
        // Leave the terminal URI unread. Settlement can lag the last HTTP
        // response, so await release on this ID independently of statistics.
        loop {
            let info = detail(&held.query)?;
            ensure!(
                info["state"] != "FAILED",
                "{name} failed at last data: {info}"
            );
            if info["state"] == "FINISHED" && info["nova"]["releasedAt"].is_string() {
                return held.check();
            }
            ensure!(
                Instant::now() < deadline,
                "last data did not release {name}: {info}"
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    pub fn terminal(&mut self, name: &str, replay: bool) -> Result<()> {
        let deadline = self.deadline()?;
        let held = self.held.get_mut(name).context("missing completion")?;
        ensure!(held.rows == 4);
        let response = loop {
            ensure!(Instant::now() < deadline, "missing terminal for {name}");
            let response = held.query.get(&held.actor)?;
            if !held.query.open {
                break response;
            }
            let page = response.assert_success()?;
            check_id(&held.query, &page)?;
            ensure!(page.get("data").is_none(), "received more data for {name}");
        };
        let (terminal, info) = check_terminal(
            &self.observer,
            &held.query,
            held.group,
            response,
            None,
            None,
        )?;
        events(
            &info,
            Admission::Released {
                waited: held.started_queued,
            },
        )?;
        if replay {
            terminal.replay(&held.actor)?;
        }
        self.held.remove(name);
        Ok(())
    }

    pub fn finish(&mut self, name: &str) -> Result<()> {
        self.last_data(name)?;
        self.terminal(name, false)?;
        // With waiters the next step verifies the exact winner and totals.
        if self.held.values().all(|held| held.rows != 0) {
            self.check()?;
        }
        Ok(())
    }

    pub fn empty(&mut self) -> Result<()> {
        ensure!(
            self.held.is_empty(),
            "unfinished queries: {:?}",
            self.held.keys()
        );
        self.check()
    }

    pub fn cleanup(&mut self) -> Result<()> {
        let mut failures = Vec::new();
        // Withdraw waiters first so cancelling a holder need not start work.
        let mut leftovers: Vec<_> = std::mem::take(&mut self.held).into_iter().collect();
        leftovers.sort_by_key(|(_, held)| held.rows);
        for (name, mut held) in leftovers {
            let result = held.cleanup();
            self.context
                .action(format!("cleanup {name} {}: {result:?}", held.query.id));
            if let Err(error) = result {
                failures.push(format!("{name}: {error:#}"));
            }
        }
        if !failures.is_empty() {
            bail!("original request cleanup failed: {failures:?}");
        }
        Ok(())
    }
}
