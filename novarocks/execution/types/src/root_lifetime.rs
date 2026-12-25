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

//! Why a Root stopped serving reads, and when the FE may stop reading it.

use crate::identity::TaskIdentity;
use crate::root_result::RootResultEnd;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootRetentionClose {
    NodeExecutionReleased,
    NodeExecutionAborted,
    Abandoned,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootLifetimeError {
    Closed,
    ConflictingEnd,
    ReadNotConverged,
}
impl std::fmt::Display for RootLifetimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed => "root retention is closed",
            Self::ConflictingEnd => "root terminal publication is immutable",
            Self::ReadNotConverged => {
                "root read cannot seal before local End and root terminal evidence"
            }
        })
    }
}
impl std::error::Error for RootLifetimeError {}

/// FE's local receipt frontier and the originating control observation are
/// independent. Optional final ACK is deliberately absent from this gate.
#[derive(Clone, Debug)]
pub struct RootReadConvergence {
    task: TaskIdentity,
    consumed_end: Option<RootResultEnd>,
    root_finished_observed: bool,
    sealed: bool,
}
impl RootReadConvergence {
    pub const fn new(task: TaskIdentity) -> Self {
        Self {
            task,
            consumed_end: None,
            root_finished_observed: false,
            sealed: false,
        }
    }
    pub fn consume_end(&mut self, end: RootResultEnd) -> Result<(), RootLifetimeError> {
        if self.sealed {
            return Err(RootLifetimeError::Closed);
        }
        if self.consumed_end.is_some_and(|consumed| consumed != end) {
            return Err(RootLifetimeError::ConflictingEnd);
        }
        self.consumed_end = Some(end);
        Ok(())
    }
    pub fn observe_root_finished(&mut self) {
        self.root_finished_observed = true;
    }
    pub const fn can_seal_normal(&self) -> bool {
        self.consumed_end.is_some() && self.root_finished_observed
    }
    pub fn seal_normal(&mut self) -> Result<RootReadSealed, RootLifetimeError> {
        if !self.can_seal_normal() {
            return Err(RootLifetimeError::ReadNotConverged);
        }
        self.sealed = true;
        Ok(RootReadSealed { task: self.task })
    }
    /// Only the owner of an originating failure/cancellation observation calls
    /// this path. Its failure evidence remains with that owner, not a root ACK.
    pub fn seal_terminated(&mut self) -> RootReadSealed {
        self.sealed = true;
        RootReadSealed { task: self.task }
    }
    pub const fn sealed(&self) -> bool {
        self.sealed
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootReadSealed {
    task: TaskIdentity,
}
impl RootReadSealed {
    pub const fn task(self) -> TaskIdentity {
        self.task
    }
}

impl novarocks_failure_types::FailureProjection for RootLifetimeError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        let (class, code) = match self {
            Self::Closed => (FailureClass::Control, 220),
            Self::ConflictingEnd => (FailureClass::Invariant, 221),
            // 222-224 are retired and must not be reused.
            Self::ReadNotConverged => (FailureClass::Invariant, 225),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use std::num::NonZeroU64;
    fn task() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }
    fn end() -> RootResultEnd {
        RootResultEnd {
            sequence: NonZeroU64::new(3).unwrap(),
            output_rows: 7,
        }
    }
    #[test]
    fn seal_accepts_both_observation_orders_without_a_final_ack() {
        for end_first in [false, true] {
            let mut read = RootReadConvergence::new(task());
            if end_first {
                read.consume_end(end()).unwrap();
            } else {
                read.observe_root_finished();
            }
            assert!(read.seal_normal().is_err());
            if end_first {
                read.observe_root_finished();
            } else {
                read.consume_end(end()).unwrap();
            }
            let seal = read.seal_normal().unwrap();
            assert_eq!(seal.task(), read.task);
            assert!(read.sealed());
            assert!(read.consume_end(end()).is_err());
        }
    }
}
