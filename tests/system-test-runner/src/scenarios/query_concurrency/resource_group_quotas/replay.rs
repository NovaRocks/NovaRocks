// SPDX-License-Identifier: Apache-2.0

//! Rebuild a single root's balance from reads, never from reported deltas.
//! Delivery can race across the two observers. Only the queue's sequence
//! orders commits, and only its committed second boundary restores credit.

use super::super::node_execution::{field, marked};
use super::{Quota, ScenarioContext};
use crate::scenarios::statement_usage::{Summary, Total};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_observation_markers::{
    ADMISSION_QUOTA, QUOTA_APPLIED, QUOTA_GRANTED, QUOTA_QUEUED, QUOTA_RETURNED,
};
use serde::Serialize;
use serde_json::json;

pub(super) const SOURCE: &str = file!();

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Limits {
    soft_cpu_ms: Option<u64>,
    hard_cpu_ms: Option<u64>,
    hard_bytes: Option<u64>,
    cpu_rate: Option<u64>,
    scan_rate: Option<u64>,
}

impl Quota {
    fn limits(self) -> Limits {
        match self {
            // 5 ms per 250 ms period. The omitted soft limit equals the hard limit.
            Self::Cpu => Limits {
                soft_cpu_ms: Some(5),
                hard_cpu_ms: Some(5),
                hard_bytes: None,
                cpu_rate: Some(20),
                scan_rate: None,
            },
            // 256 kB per second, in binary units.
            Self::Scan => Limits {
                soft_cpu_ms: None,
                hard_cpu_ms: None,
                hard_bytes: Some(262_144),
                cpu_rate: None,
                scan_rate: Some(262_144),
            },
        }
    }
}

#[derive(Debug, Serialize)]
struct Sample {
    read: Total,
    previous: Total,
    delta: Total,
}

#[derive(Debug, Serialize)]
struct Event<'a> {
    statement: (u64, u64),
    request: u128,
    sequence: u128,
    at_ns: u128,
    second: u64,
    kind: &'a str,
    running: u32,
    queued: u32,
    limits: Limits,
    spent: Total,
    cpu_blocked: bool,
    scan_blocked: bool,
    sample: Option<Sample>,
}

impl<'a> Event<'a> {
    fn parse(line: &'a str) -> Result<Self> {
        let value =
            |name: &str| field(line, name).with_context(|| format!("missing quota field {name}"));
        let optional = |name| -> Result<Option<u64>> {
            match value(name)? {
                "none" => Ok(None),
                v => Ok(Some(v.parse()?)),
            }
        };
        let kind = value("event")?;
        let sample = match kind {
            QUOTA_GRANTED | QUOTA_QUEUED => {
                for key in [
                    "cpu_ms",
                    "total_bytes",
                    "previous_cpu_ms",
                    "previous_bytes",
                    "delta_cpu_ms",
                    "delta_bytes",
                ] {
                    ensure!(
                        optional(key)?.is_none(),
                        "unexpected {key} sample at {kind}"
                    );
                }
                None
            }
            QUOTA_APPLIED | QUOTA_RETURNED => Some(Sample {
                read: Total {
                    cpu_ms: value("cpu_ms")?.parse()?,
                    bytes: value("total_bytes")?.parse()?,
                },
                previous: Total {
                    cpu_ms: value("previous_cpu_ms")?.parse()?,
                    bytes: value("previous_bytes")?.parse()?,
                },
                delta: Total {
                    cpu_ms: value("delta_cpu_ms")?.parse()?,
                    bytes: value("delta_bytes")?.parse()?,
                },
            }),
            other => bail!("unknown quota event: {other}"),
        };
        ensure!(
            value("depth")? == "1"
                && value("hard_concurrency")? == "2"
                && value("effective_concurrency")? == "2"
                && value("concurrency_full")? == "false",
            "unexpected ancestor or concurrency restriction at {kind}"
        );
        Ok(Self {
            statement: (
                value("session_key")?.parse()?,
                value("statement_generation")?.parse()?,
            ),
            request: value("request_id")?.parse()?,
            sequence: value("sequence")?.parse()?,
            at_ns: value("at_ns")?.parse()?,
            second: value("boundary_seconds")?.parse()?,
            kind,
            running: value("running")?.parse()?,
            queued: value("queued")?.parse()?,
            limits: Limits {
                soft_cpu_ms: optional("soft_cpu_ms")?,
                hard_cpu_ms: optional("hard_cpu_ms")?,
                hard_bytes: optional("hard_bytes")?,
                cpu_rate: optional("cpu_rate")?,
                scan_rate: optional("scan_rate")?,
            },
            spent: Total {
                cpu_ms: value("spent_cpu_ms")?.parse()?,
                bytes: value("spent_bytes")?.parse()?,
            },
            cpu_blocked: value("cpu_blocked")?.parse()?,
            scan_blocked: value("scan_blocked")?.parse()?,
            sample,
        })
    }

    fn blocked(&self) -> bool {
        self.cpu_blocked || self.scan_blocked
    }
}

pub(super) fn applied(context: &mut ScenarioContext, quota: Quota, token: &str) -> Result<bool> {
    let log = context.handle().fe_log_contents()?;
    for line in log.split_inclusive('\n').filter(|line| {
        line.ends_with('\n') && marked(line, ADMISSION_QUOTA) && field(line, "token") == Some(token)
    }) {
        let event = Event::parse(line)?;
        ensure!(
            event.kind != QUOTA_RETURNED,
            "permit returned while holding rows"
        );
        if event.kind == QUOTA_APPLIED && event.blocked() {
            ensure!(
                event.limits == quota.limits() && event.running == 1 && event.queued == 0,
                "unexpected refresh: {event:?}"
            );
            context.action(format!("refresh before successor: {event:?}"));
            return Ok(true);
        }
    }
    Ok(false)
}

fn recover(spent: Total, limits: &Limits, seconds: u64) -> Total {
    if seconds == 0 {
        return spent;
    }
    // A dimension without a limit is cleared at the next full second.
    Total {
        cpu_ms: limits
            .cpu_rate
            .map_or(0, |r| spent.cpu_ms.saturating_sub(seconds * r)),
        bytes: limits
            .scan_rate
            .map_or(0, |r| spent.bytes.saturating_sub(seconds * r)),
    }
}

fn charge(
    event: &Event<'_>,
    usage: &Summary,
    applied: &mut Total,
    spent: &mut Total,
) -> Result<()> {
    let Some(sample) = &event.sample else {
        return Ok(());
    };
    let read = sample.read;
    ensure!(
        usage.settled.covers(read),
        "quota read exceeds final Task sum {:?}",
        usage.settled
    );
    if event.kind == QUOTA_RETURNED {
        ensure!(
            read.covers(usage.before_return),
            "quota return precedes the original statement read {:?}",
            usage.before_return
        );
    }
    let delta = Total {
        cpu_ms: read.cpu_ms.saturating_sub(applied.cpu_ms),
        bytes: read.bytes.saturating_sub(applied.bytes),
    };
    ensure!(
        sample.previous == *applied && sample.delta == delta,
        "expected previous {applied:?} and delta {delta:?}"
    );
    ensure!(
        event.kind == QUOTA_RETURNED || delta != Total::default(),
        "ineffective refresh"
    );
    applied.cpu_ms += delta.cpu_ms;
    applied.bytes += delta.bytes;
    spent.cpu_ms += delta.cpu_ms;
    spent.bytes += delta.bytes;
    Ok(())
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    quota: Quota,
    ids: [String; 2],
    tokens: [&str; 2],
    usage: [Summary; 2],
    sources: Option<super::client::Sources>,
) -> Result<()> {
    let log = context.handle().fe_log_contents()?;
    let mut events = Vec::new();
    for line in log.lines().filter(|line| marked(line, ADMISSION_QUOTA)) {
        if let Some(owner) = tokens
            .iter()
            .position(|token| field(line, "token") == Some(*token))
        {
            events.push((owner, Event::parse(line)?));
        }
    }
    events.sort_by_key(|(_, event)| event.sequence);
    let statements = usage.each_ref().map(|summary| {
        json!({
            "statement":summary.statement, "execution":summary.execution, "workers":summary.workers,
            "before_return":summary.before_return, "settled":summary.settled,
        })
    });
    std::fs::write(
        context
            .scenario_root()
            .join(format!("{}-admission.json", quota.source())),
        serde_json::to_vec_pretty(
            &json!({"queries":ids,"statements":statements,"events":events,"holderSources":sources}),
        )?,
    )?;
    ensure!(
        ids[0] != ids[1]
            && usage[0].statement != usage[1].statement
            && usage[0].execution != usage[1].execution,
        "queries shared an identity"
    );
    let limits = quota.limits();
    if let Some(limit) = limits.hard_bytes {
        let sources = sources.context("missing holder source counts")?;
        let charged = usage[0].before_return.bytes;
        ensure!(
            sources.cached_by_worker.len() > 1
                && sources
                    .cached_by_worker
                    .keys()
                    .chain(sources.external_by_worker.keys())
                    .all(|id| usage[0].workers.contains(id))
                && sources.external < limit
                && limit <= charged
                && sources.cached <= usage[0].settled.bytes,
            "expected hot input to cross the quota before return: {sources:?}, charged={charged}, limit={limit}"
        );
    }
    let mut requests = [None; 2];
    let mut applied = [Total::default(); 2];
    let mut spent = Total::default();
    let mut second = 0;
    let mut at_ns = 0;
    let mut sequence = 0;
    let mut charged = false;
    let mut phase = Phase::Initial;
    for (owner, event) in &events {
        let statement = &usage[*owner];
        ensure!(
            event.statement == statement.statement
                && *requests[*owner].get_or_insert(event.request) == event.request
                && event.limits == limits,
            "unexpected quota identity or settings: {event:?}"
        );
        ensure!(
            event.sequence > sequence
                && event.at_ns >= at_ns
                && event.second >= second
                && u128::from(event.second) <= event.at_ns / 1_000_000_000,
            "inconsistent queue time: {event:?}"
        );
        let elapsed = event.second - second;
        spent = recover(spent, &limits, elapsed);
        charge(event, statement, &mut applied[*owner], &mut spent)
            .with_context(|| format!("charge at {event:?}"))?;
        ensure!(
            event.spent == spent
                && event.cpu_blocked == limits.hard_cpu_ms.is_some_and(|hard| spent.cpu_ms >= hard)
                && event.scan_blocked == limits.hard_bytes.is_some_and(|hard| spent.bytes >= hard),
            "expected balance {spent:?}, observed {event:?}"
        );
        // Grants are captured immediately before taking a place. Queuing
        // and returning are captured after the respective count changes.
        use Phase::*;
        phase = match (phase, *owner, event.kind, event.running, event.queued) {
            (Initial, 0, QUOTA_GRANTED, 0, 0) if !event.blocked() => Held,
            (Held, 0, QUOTA_APPLIED, 1, 0) => {
                charged |= event.blocked();
                Held
            }
            (Held, 1, QUOTA_QUEUED, 1, 1) if charged && event.blocked() => Waiting,
            (Waiting, 0, QUOTA_APPLIED, 1, 1) => Waiting,
            (Waiting, 0, QUOTA_RETURNED, 0, 1) if event.blocked() => Idle,
            (Idle, 1, QUOTA_GRANTED, 0, 1)
                if !event.blocked() && elapsed > 0 && event.at_ns > at_ns =>
            {
                context.action(format!(
                    "{quota:?} {} returned at {at_ns}ns, {} granted at {}ns after {elapsed} recovery seconds, balance {spent:?}",
                    ids[0], ids[1], event.at_ns,
                ));
                Granted
            }
            (Granted, 1, QUOTA_APPLIED, 1, 0) => Granted,
            (Granted, 1, QUOTA_RETURNED, 0, 0) => Done,
            _ => bail!(
                "unexpected event in {phase:?} for {}: {event:?}",
                ids[*owner]
            ),
        };
        second = event.second;
        at_ns = event.at_ns;
        sequence = event.sequence;
    }
    ensure!(
        matches!(phase, Phase::Done) && requests[0] != requests[1],
        "incomplete quota history: {phase:?}, requests={requests:?}"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    Initial,
    Held,
    Waiting,
    Idle,
    Granted,
    Done,
}
