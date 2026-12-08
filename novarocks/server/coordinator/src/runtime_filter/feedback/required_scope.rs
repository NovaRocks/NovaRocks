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
//! Required presence outcomes for deferred aggregate-repair scans.

use std::sync::Mutex;
use std::task::{Context, Poll};

use arrow::datatypes::DataType;
use futures::task::AtomicWaker;
use novarocks_execution::runtime_filter::contribution::MembershipValues;
use novarocks_execution::runtime_filter::feedback_domain::RuntimeFilterFeedbackDomain;

use crate::query_execution::attempt_initialization::{
    AttemptScopePresence, ScopeEmptyIssuer, ScopePresence,
};
use crate::query_execution::contract::{DistributedQueryError, DistributedQueryErrorKind};

use super::TerminalFeedback;

enum Observation {
    Pending(ScopeEmptyIssuer),
    Resolved(ScopePresence),
    Closed,
}

pub(super) struct RequiredScopeFeedback {
    observation: Mutex<Observation>,
    wake: AtomicWaker,
}

impl RequiredScopeFeedback {
    pub(super) fn new(issuer: ScopeEmptyIssuer) -> Self {
        Self {
            observation: Mutex::new(Observation::Pending(issuer)),
            wake: AtomicWaker::new(),
        }
    }

    pub(super) fn observe(&self, present: bool) {
        let mut observation = self.observation.lock().expect("required scope feedback");
        let Observation::Pending(issuer) =
            std::mem::replace(&mut *observation, Observation::Closed)
        else {
            return;
        };
        *observation = Observation::Resolved(if present {
            ScopePresence::Present
        } else {
            ScopePresence::Empty(issuer.authorize_empty())
        });
        drop(observation);
        self.wake.wake();
    }

    pub(super) fn close(&self) {
        *self.observation.lock().expect("required scope feedback") = Observation::Closed;
        self.wake.wake();
    }
}

impl AttemptScopePresence for RequiredScopeFeedback {
    fn poll_presence(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ScopePresence, DistributedQueryError>> {
        self.wake.register(cx.waker());
        match &*self.observation.lock().expect("required scope feedback") {
            Observation::Pending(_) => Poll::Pending,
            Observation::Resolved(ScopePresence::Present) => {
                Poll::Ready(Ok(ScopePresence::Present))
            }
            Observation::Resolved(ScopePresence::Empty(proof)) => {
                Poll::Ready(Ok(ScopePresence::Empty(proof.clone())))
            }
            Observation::Closed => Poll::Ready(Err(DistributedQueryError::new(
                DistributedQueryErrorKind::Failed,
                "required aggregate group scope closed before split opening",
            ))),
        }
    }
}

pub(super) fn decode_presence(
    outcome: TerminalFeedback<'_>,
    budget: usize,
) -> Result<bool, String> {
    let TerminalFeedback::CanonicalDomain(encoded) = outcome else {
        return Err("required aggregate group scope reported unavailable".into());
    };
    let decoded = RuntimeFilterFeedbackDomain::decode(encoded, &DataType::Boolean, budget)
        .map_err(|error| error.to_string())?;
    if let RuntimeFilterFeedbackDomain::Exact(domain) = decoded
        && !domain.contains_null()
        && let MembershipValues::Boolean(values) = domain.values()
    {
        if values.is_empty() {
            return Ok(false);
        }
        if values.len() == 1 && values.contains(&true) {
            return Ok(true);
        }
    }
    Err("required aggregate group scope must report exact true or the empty domain".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution::runtime_filter::contribution::ValueDomainDelta;

    const BUDGET: usize = 1024;

    fn encoded(values: impl IntoIterator<Item = bool>, contains_null: bool) -> Vec<u8> {
        let delta = ValueDomainDelta::new(MembershipValues::boolean(values), contains_null);
        RuntimeFilterFeedbackDomain::Exact(delta)
            .encode(BUDGET)
            .unwrap()
    }

    #[test]
    fn required_scope_accepts_only_clean_boolean_presence() {
        for (values, expected) in [(vec![], false), (vec![true], true)] {
            let bytes = encoded(values, false);
            assert_eq!(
                decode_presence(TerminalFeedback::CanonicalDomain(&bytes), BUDGET),
                Ok(expected)
            );
        }
        for bytes in [
            encoded([false], false),
            encoded([false, true], false),
            encoded([], true),
            RuntimeFilterFeedbackDomain::All.encode(BUDGET).unwrap(),
            vec![0],
        ] {
            assert!(decode_presence(TerminalFeedback::CanonicalDomain(&bytes), BUDGET).is_err());
        }
        assert!(decode_presence(TerminalFeedback::Unavailable, BUDGET).is_err());
    }
}
