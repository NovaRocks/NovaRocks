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

//! Precedence shared by ordinary refresh, aggregate maintenance and EXPLAIN.
//! The caller supplies evidence from the original statement, never a live catalog.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshReason {
    IncrementalRefreshDisabled,
    SourcesUnchanged,
    StateReady,
    FirstRefresh,
    StateLayoutUnsupported,
    StateRebuildRequired,
    BindingChanged,
    NoUsableBaseline,
    PolicyDependencyChanged,
    DependencyFreshnessUnknown,
    NoLogicalChanges,
    UnsupportedShape,
    SourceCapabilityUnavailable,
    ChangeWindowUnavailable,
    OnlyApplicableStrategy,
    CostBased,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PolicyComparison {
    pub changed: bool,
    pub unknown: bool,
}

impl PolicyComparison {
    pub fn reusable(self) -> bool {
        !self.changed && !self.unknown
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateProgress {
    Aligned,
    Ready,
    Leading,
    Unsupported,
    Rebuild,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefreshAction {
    Complete(RefreshReason),
    Skip,
    PublishState,
    Advance,
    NeedEquivalence,
    NeedWindow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Equivalence {
    Proven,
    MissingHistory,
    NotProven,
}

pub struct RefreshFacts {
    pub forced: bool,
    pub unchanged: bool,
    pub first: bool,
    pub state: StateProgress,
    pub binding_changed: bool,
    pub usable_baseline: bool,
    pub policy: PolicyComparison,
    pub restricted: bool,
    pub equivalence: Equivalence,
    pub shape_supported: bool,
    pub source_capable: bool,
}

// Design: ADR-0430 (docs/adr/ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md)
impl RefreshFacts {
    pub fn decide(&self) -> RefreshAction {
        use RefreshAction::*;
        use RefreshReason::*;
        use StateProgress::*;
        if self.forced {
            return Complete(IncrementalRefreshDisabled);
        }
        // A leading T has already been checked against its own author, layout,
        // and endpoints. The old S may be ineligible for a delta independently.
        match self.state {
            Ready => return PublishState,
            Leading => (),
            _ if self.first => return Complete(FirstRefresh),
            Unsupported => return Complete(StateLayoutUnsupported),
            Rebuild => return Complete(StateRebuildRequired),
            Aligned => {
                if self.binding_changed {
                    return Complete(BindingChanged);
                }
                if !self.usable_baseline {
                    return Complete(NoUsableBaseline);
                }
                if self.policy.changed {
                    return Complete(PolicyDependencyChanged);
                }
                if self.policy.unknown {
                    return Complete(DependencyFreshnessUnknown);
                }
                if self.unchanged {
                    return Skip;
                }
                match self.equivalence {
                    Equivalence::Proven => return Advance,
                    Equivalence::MissingHistory if self.restricted => return NeedEquivalence,
                    _ => (),
                }
            }
        }
        if !self.shape_supported {
            Complete(UnsupportedShape)
        } else if !self.source_capable {
            Complete(SourceCapabilityUnavailable)
        } else {
            NeedWindow
        }
    }
}

#[cfg(test)]
mod tests;
