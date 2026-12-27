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

//! Graph-bounded, charged expansion of accepted destination facts. No queued
//! transport position or I/O capability is owned by these pure cursors.
use super::EdgeOpenTracker;

use novarocks_execution_types::{ExchangeEdgeId, TaskIdentity};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DerivedEdgeEffect {
    Close {
        producer: TaskIdentity,
        edge: ExchangeEdgeId,
        destination: TaskIdentity,
    },
    Open {
        producer: TaskIdentity,
        edge: ExchangeEdgeId,
    },
}
impl DerivedEdgeEffect {
    pub(crate) const fn producer(self) -> TaskIdentity {
        match self {
            Self::Close { producer, .. } | Self::Open { producer, .. } => producer,
        }
    }
}
/// The producer rechecks demand and confirmation before freezing an open.
pub(crate) fn destination(
    tracker: &mut EdgeOpenTracker,
    destination: TaskIdentity,
    closed: bool,
) -> Vec<DerivedEdgeEffect> {
    let mut effects = Vec::new();
    let opens = if closed {
        let result = tracker.note_normally_closed(destination);
        for c in result.closed() {
            let edge = c.edge_id();
            effects.extend(tracker.producers_of(edge).iter().map(|&producer| {
                DerivedEdgeEffect::Close {
                    producer,
                    edge,
                    destination,
                }
            }));
        }
        result
            .opened()
            .iter()
            .map(|o| o.edge_id())
            .collect::<Vec<_>>()
    } else {
        tracker
            .note_created(destination)
            .into_iter()
            .map(|o| o.edge_id())
            .collect()
    };
    for edge in opens {
        effects.extend(
            tracker
                .producers_of(edge)
                .iter()
                .map(|&producer| DerivedEdgeEffect::Open { producer, edge }),
        );
    }
    effects
}
#[cfg(test)]
mod tests;
