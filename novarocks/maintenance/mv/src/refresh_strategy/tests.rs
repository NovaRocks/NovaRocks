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
use RefreshAction::*;
use RefreshReason::*;

fn inputs() -> RefreshFacts {
    RefreshFacts {
        forced: false,
        unchanged: false,
        first: false,
        state: StateProgress::Aligned,
        binding_changed: false,
        usable_baseline: true,
        policy: PolicyComparison::default(),
        restricted: false,
        equivalence: Equivalence::NotProven,
        shape_supported: true,
        source_capable: true,
    }
}

#[test]
fn a_pending_state_beats_skip_but_not_forced_recomputation() {
    let mut f = inputs();
    f.unchanged = true;
    assert_eq!(f.decide(), Skip);
    f.state = StateProgress::Ready;
    assert_eq!(f.decide(), PublishState);
    f.forced = true;
    assert_eq!(f.decide(), Complete(IncrementalRefreshDisabled));
    f.forced = false;
    f.state = StateProgress::Leading;
    f.binding_changed = true;
    f.usable_baseline = false;
    f.policy.changed = true;
    assert_eq!(f.decide(), NeedWindow);
}

#[test]
fn policy_results_require_only_semantically_relevant_history() {
    let mut f = inputs();
    f.equivalence = Equivalence::MissingHistory;
    f.shape_supported = false;
    f.source_capable = false;
    assert_eq!(f.decide(), Complete(UnsupportedShape));
    f.restricted = true;
    assert_eq!(f.decide(), NeedEquivalence);
    f.equivalence = Equivalence::Proven;
    assert_eq!(f.decide(), Advance);
    f.policy.unknown = true;
    assert_eq!(f.decide(), Complete(DependencyFreshnessUnknown));
    f.policy.changed = true;
    assert_eq!(f.decide(), Complete(PolicyDependencyChanged));
    f.usable_baseline = false;
    assert_eq!(f.decide(), Complete(NoUsableBaseline));
    f.binding_changed = true;
    assert_eq!(f.decide(), Complete(BindingChanged));
    f.state = StateProgress::Rebuild;
    assert_eq!(f.decide(), Complete(StateRebuildRequired));
    f.state = StateProgress::Unsupported;
    assert_eq!(f.decide(), Complete(StateLayoutUnsupported));
    f.first = true;
    assert_eq!(f.decide(), Complete(FirstRefresh));
}
