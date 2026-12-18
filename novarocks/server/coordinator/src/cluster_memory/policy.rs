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

//! Pure comparison and ordered submission for one published view.

use super::{
    ClusterMemoryFailure as Reason, LowMemoryKillerPolicy as Policy, MemoryCandidate, MemoryEnd,
    QueryId,
    view::{Balance, Scores},
};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Stage {
    Limit,
    Pressure,
}

pub(super) trait Originals {
    type Observation;
    fn open(&mut self, stage: Stage, scores: &Scores) -> Vec<MemoryCandidate>;
    /// Only a newly accepted original Root decision returns an observation.
    fn submit(
        &mut self,
        candidate: MemoryCandidate,
        reason: Reason,
        balance: Balance,
    ) -> Option<Self::Observation>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Wait {
    Pending,
    Positive,
    Cleared,
    Other,
    Supervised,
    SuspectedLeak,
}

pub(super) fn previous(end: Option<MemoryEnd>, positive: bool, now: Instant) -> Wait {
    match end {
        None => Wait::Pending,
        Some(MemoryEnd::Supervised) => Wait::Supervised,
        Some(MemoryEnd::Business {
            at,
            failure: Some(Reason::Pressure),
        }) => {
            if !positive {
                Wait::Cleared
            } else if now.saturating_duration_since(at) > Duration::from_secs(60) {
                Wait::SuspectedLeak
            } else {
                Wait::Positive
            }
        }
        Some(MemoryEnd::Business { .. }) => Wait::Other,
    }
}

fn exceeded(candidate: MemoryCandidate, bytes: u128) -> Option<Reason> {
    let limits = candidate.limits;
    if bytes > u128::from(limits.user_bytes) {
        Some(Reason::UserLimit(limits.user_bytes))
    } else if bytes > u128::from(limits.total_bytes) {
        Some(Reason::TotalLimit(limits.total_bytes))
    } else {
        None
    }
}

pub(super) enum Decision<T> {
    Limit,
    Waiting,
    NoTrigger,
    Refused,
    Pressure(QueryId, T),
}

// Design: ADR-0341 (docs/adr/ADR-0341-arbitrate-cluster-memory-on-the-original-query.md)
pub(super) fn arbitrate<O: Originals>(
    scores: &Scores,
    policy: Policy,
    waiting: bool,
    originals: &mut O,
) -> Decision<O::Observation> {
    let mut accepted = false;
    for candidate in originals.open(Stage::Limit, scores) {
        let Some(&balance) = scores.queries.get(&candidate.query) else {
            continue;
        };
        if let Some(reason) = exceeded(candidate, balance.total) {
            accepted |= originals.submit(candidate, reason, balance).is_some();
        }
    }
    if accepted {
        return Decision::Limit;
    }
    if waiting {
        return Decision::Waiting;
    }

    // A new sample authorizes pressure only where an eligible query can
    // contribute. Ranking, in contrast, uses all still usable observations.
    let mut trigger = false;
    let mut best = None;
    for candidate in originals.open(Stage::Pressure, scores) {
        let Some(&balance) = scores.queries.get(&candidate.query) else {
            continue;
        };
        trigger |= balance.fresh_pressure;
        let score = match policy {
            Policy::TotalReservationOnBlockedNodes => balance.blocked,
            Policy::TotalReservation => balance.total,
        };
        if score > 0
            && best
                .as_ref()
                .is_none_or(|(old, leader, _): &(u128, MemoryCandidate, Balance)| {
                    score > *old || (score == *old && candidate.query < leader.query)
                })
        {
            best = Some((score, candidate, balance));
        }
    }
    if !trigger {
        return Decision::NoTrigger;
    }
    let (_, candidate, balance) =
        best.expect("positive pressure contributes in both scoring domains");
    match originals.submit(candidate, Reason::Pressure, balance) {
        Some(end) => Decision::Pressure(candidate.query, end),
        None => Decision::Refused,
    }
}

#[cfg(test)]
mod tests;
