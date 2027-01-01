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
use crate::runtime_filter::fixture::WorkerRuntimeFilterFixture;
use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
use std::sync::Barrier;

fn part(key: i64) -> MembershipCollector {
    collector(RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::int64([key]),
        false,
    )))
}

fn collector(domain: RuntimeFilterFeedbackDomain) -> MembershipCollector {
    let RuntimeFilterExecutionContract::Membership(schema) =
        WorkerRuntimeFilterFixture::membership()
            .producer_contract()
            .contract()
            .clone()
    else {
        unreachable!()
    };
    MembershipCollector::from_domain(
        schema,
        MembershipLimits::new(0, 1024, 0, |_, _, _, _| None),
        domain,
    )
    .unwrap()
}

#[test]
fn last_arrival_cannot_publish_while_another_merge_owns_unique_keys() {
    for (first, second, last) in [(1, 7, 12), (12, 7, 1)] {
        for cancel in [false, true] {
            let state = Mutex::new(MembershipUnion::default());
            let started = Barrier::new(2);
            let release = Barrier::new(2);
            let finished = Mutex::new(Vec::new());
            let submit = |key, block| {
                let mut once = block;
                let members = part(key);
                MembershipUnion::accept(
                    &state,
                    key,
                    members.fingerprint(),
                    members,
                    3,
                    |current, next| {
                        if std::mem::take(&mut once) {
                            started.wait();
                            release.wait();
                        }
                        current.union(next).map_err(membership_error)
                    },
                    |members| {
                        finished.lock().unwrap().push(members.into_domain());
                        Ok(RuntimeFilterSubmitOutcome::Completed)
                    },
                )
                .unwrap()
            };
            assert_eq!(
                submit(first, false),
                RuntimeFilterSubmitOutcome::AwaitingProducers
            );
            std::thread::scope(|scope| {
                // Delay just the first merge. If this caller returns to find
                // another partial, it must also merge that one.
                let delayed = scope.spawn(|| submit(second, true));
                started.wait();
                let duplicate = submit(second, false);
                let accepted = submit(last, false);
                let published = !finished.lock().unwrap().is_empty();
                if cancel {
                    state.lock().unwrap().sealed = true;
                }
                release.wait();
                assert_eq!(duplicate, RuntimeFilterSubmitOutcome::Duplicate);
                assert_eq!(accepted, RuntimeFilterSubmitOutcome::AwaitingProducers);
                assert!(!published);
                delayed.join().unwrap();
            });
            let expected = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
                MembershipValues::int64([1, 7, 12]),
                false,
            ));
            assert_eq!(
                finished.into_inner().unwrap(),
                if cancel { vec![] } else { vec![expected] }
            );
        }
    }
}

#[test]
fn an_unconstrained_arrival_publishes_during_another_merge() {
    let state = Mutex::new(MembershipUnion::default());
    let started = Barrier::new(2);
    let release = Barrier::new(2);
    let finished = Mutex::new(Vec::new());
    let submit = |key: i64, members: MembershipCollector, block: bool| {
        MembershipUnion::accept(
            &state,
            key,
            members.fingerprint(),
            members,
            4,
            |current, next| {
                if block {
                    started.wait();
                    release.wait();
                }
                current.union(next).map_err(membership_error)
            },
            |members| {
                finished.lock().unwrap().push(members.into_domain());
                Ok(RuntimeFilterSubmitOutcome::Completed)
            },
        )
        .unwrap()
    };
    assert_eq!(
        submit(1, part(1), false),
        RuntimeFilterSubmitOutcome::AwaitingProducers
    );
    std::thread::scope(|scope| {
        let delayed = scope.spawn(|| submit(7, part(7), true));
        started.wait();
        let absorbing = submit(12, collector(RuntimeFilterFeedbackDomain::All), false);
        let published = finished.lock().unwrap().len();
        release.wait();
        assert_eq!(absorbing, RuntimeFilterSubmitOutcome::Completed);
        assert_eq!(published, 1);
        assert_eq!(
            delayed.join().unwrap(),
            RuntimeFilterSubmitOutcome::TerminalNoop
        );
    });
    assert_eq!(
        submit(19, part(19), false),
        RuntimeFilterSubmitOutcome::TerminalNoop
    );
    assert_eq!(
        finished.into_inner().unwrap(),
        [RuntimeFilterFeedbackDomain::All]
    );
}
