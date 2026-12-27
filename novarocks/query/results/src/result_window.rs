// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::ResultError;
use novarocks_resource_api::{CountedPosition, PositionCount};
pub(crate) mod retained_bytes;
use retained_bytes::RetainedBytes;
pub use retained_bytes::{ResponseBytes, ResultPayloadBytes, ResultReplayBytes, ResultReplayUsage};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultWindowClass {
    Client,
    Local,
    Internal,
    Closing,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultClosingCut {
    AcceptedCancellation,
    OriginatingFailure,
}
impl ResultWindowClass {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Client => 0,
            Self::Local => 1,
            Self::Internal => 2,
            Self::Closing => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResultCapacitySnapshot {
    /// Actual live holders by class. Byte observations are shared by the
    /// original statement, including delegated work and immutable replies.
    pub held_positions: [usize; 4],
    pub retained_bytes: u64,
    pub peak_retained_bytes: u64,
    /// Buffers, system snapshots, internal data, immutable pages and socket
    /// responses. The last two measure wire references and can overlap.
    pub current_bytes: [u64; 5],
    pub peak_bytes: [u64; 5],
}

#[derive(Default)]
struct Counts {
    usage: Arc<retained_bytes::Usage>,
    windows: [PositionCount; 4],
}

impl Counts {
    fn snapshot(&self) -> ResultCapacitySnapshot {
        self.usage.snapshot(ResultCapacitySnapshot {
            held_positions: self.windows.each_ref().map(PositionCount::get),
            ..Default::default()
        })
    }
}

#[derive(Clone, Default)]
pub struct QueryResults(Arc<Counts>);

impl QueryResults {
    pub fn snapshot(&self) -> ResultCapacitySnapshot {
        self.0.snapshot()
    }

    pub fn statement(&self) -> StatementResults {
        let counts = Arc::new(Counts {
            windows: self.0.windows.each_ref().map(PositionCount::per_statement),
            ..Default::default()
        });
        let internal = Arc::new(RetainedBytes::new(
            counts.usage.clone(),
            self.0.usage.clone(),
        ));
        StatementResults {
            counts,
            process: self.0.usage.clone(),
            internal,
        }
    }
}

/// History only needs the counters. It never retains a grant or data.
#[derive(Clone)]
pub struct ResultObservation(Arc<Counts>);

impl std::fmt::Debug for ResultObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.snapshot().fmt(f)
    }
}

impl ResultObservation {
    pub fn snapshot(&self) -> ResultCapacitySnapshot {
        self.0.snapshot()
    }
}

#[derive(Clone)]
pub struct StatementResults {
    counts: Arc<Counts>,
    process: Arc<retained_bytes::Usage>,
    internal: Arc<RetainedBytes>,
}

impl StatementResults {
    pub fn observation(&self) -> ResultObservation {
        ResultObservation(self.counts.clone())
    }

    pub fn preparation(&self) -> ResultWindowAlias {
        ResultWindowAlias {
            budget: self.internal.clone(),
            window: None,
        }
    }

    pub fn admission_count(&self, class: ResultWindowClass) -> Result<PositionCount, ResultError> {
        match class {
            ResultWindowClass::Client | ResultWindowClass::Local => {
                Ok(self.counts.windows[class.index()].clone())
            }
            _ => Err(ResultError::Conflict),
        }
    }

    pub fn adopt(
        &self,
        class: ResultWindowClass,
        position: CountedPosition,
    ) -> Result<ResultWindowGrant, ResultError> {
        if !position.belongs_to(&self.admission_count(class)?) {
            return Err(ResultError::Conflict);
        }
        Ok(self.grant(class, position, None))
    }

    /// A maintenance statement can produce Local output after its Internal work.
    pub fn local(&self) -> ResultWindowGrant {
        let class = ResultWindowClass::Local;
        self.grant(class, self.counts.windows[class.index()].acquire(), None)
    }

    pub fn internal(&self) -> ResultWindowGrant {
        let class = ResultWindowClass::Internal;
        self.grant(class, self.counts.windows[class.index()].acquire(), None)
    }

    /// Query selects the cut at the original decision before calling this.
    pub fn closing(&self, cut: ResultClosingCut) -> ResultWindowGrant {
        let class = ResultWindowClass::Closing;
        self.grant(
            class,
            self.counts.windows[class.index()].acquire(),
            Some(cut),
        )
    }

    fn grant(
        &self,
        class: ResultWindowClass,
        position: CountedPosition,
        cut: Option<ResultClosingCut>,
    ) -> ResultWindowGrant {
        let budget = if class == ResultWindowClass::Internal {
            self.internal.clone()
        } else {
            Arc::new(RetainedBytes::new(
                self.counts.usage.clone(),
                self.process.clone(),
            ))
        };
        ResultWindowGrant {
            window: Arc::new(Window {
                class,
                position,
                cut,
            }),
            budget,
        }
    }
}

struct Window {
    class: ResultWindowClass,
    position: CountedPosition,
    cut: Option<ResultClosingCut>,
}

#[must_use = "retain the grant or an alias through the final use of its window"]
pub struct ResultWindowGrant {
    window: Arc<Window>,
    budget: Arc<RetainedBytes>,
}

impl ResultWindowGrant {
    pub fn class(&self) -> ResultWindowClass {
        self.window.class
    }
    pub fn closing_cut(&self) -> Option<ResultClosingCut> {
        self.window.cut
    }
    pub fn has_retained_aliases(&self) -> bool {
        Arc::strong_count(&self.window) > 1
    }
    pub fn belongs_to(&self, statement: &StatementResults) -> bool {
        self.window
            .position
            .belongs_to(&statement.counts.windows[self.class().index()])
    }
    pub fn retain_alias(&self) -> ResultWindowAlias {
        ResultWindowAlias {
            budget: self.budget.clone(),
            window: Some(self.window.clone()),
        }
    }
}

#[derive(Clone)]
pub struct ResultWindowAlias {
    budget: Arc<RetainedBytes>,
    window: Option<Arc<Window>>,
}

impl ResultWindowAlias {
    pub fn class(&self) -> ResultWindowClass {
        self.window
            .as_ref()
            .map_or(ResultWindowClass::Internal, |w| w.class)
    }
    pub fn is_preparation(&self) -> bool {
        self.window.is_none()
    }
    pub fn belongs_to(&self, statement: &StatementResults) -> bool {
        match &self.window {
            Some(w) => w
                .position
                .belongs_to(&statement.counts.windows[w.class.index()]),
            None => Arc::ptr_eq(&self.budget, &statement.internal),
        }
    }
    pub fn shares_capacity_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.budget, &other.budget)
    }
}
