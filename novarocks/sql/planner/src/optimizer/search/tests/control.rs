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

use super::super::*;
use novarocks_scalar_types::{CompileControlError, MAX_UNOBSERVED_COMPILE_WORK};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};

// Modes stop at actual search entry, a complete work quantum, the final
// partial quantum, or the empty-group finish respectively.
struct Control {
    mode: AtomicU8,
    error: CompileControlError,
    observed: Mutex<Vec<(CompilePhase, u32)>>,
}

impl Control {
    fn new(error: CompileControlError, mode: u8) -> Self {
        Self {
            mode: AtomicU8::new(mode),
            error,
            observed: Mutex::default(),
        }
    }
}

impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut observed = self.observed.lock().expect("observations");
        observed.push((phase, units));
        assert!(units <= MAX_UNOBSERVED_COMPILE_WORK);
        let stop = match self.mode.load(Ordering::SeqCst) {
            0 => false,
            1 => true,
            2 => units == MAX_UNOBSERVED_COMPILE_WORK,
            3 => units > 0 && units < MAX_UNOBSERVED_COMPILE_WORK,
            4 => observed.len() == 2,
            _ => unreachable!("fixture mode"),
        };
        if stop {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}

fn errors() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}

fn stats() -> OptimizerStatsInput {
    super::legacy_stats_input(super::make_table_stats())
}

fn scan_alternatives(count: usize) -> (Memo, GroupId) {
    assert!(count > 0);
    let (mut memo, group) = super::single_scan_memo();
    let op = memo.groups[group].physical_exprs[0].op.clone();
    for id in 1..count {
        memo.push_alternative(
            group,
            super::super::super::memo::MExpr {
                id,
                op: op.clone(),
                children: Vec::new(),
            },
        );
    }
    assert_eq!(memo.groups[group].physical_exprs.len(), count);
    // Prepare real group statistics before the observed search so this
    // test reaches the physical candidate loop rather than interrupting
    // the new representative-derivation fallback first.
    crate::optimizer::stats::derive_group_statistics(
        &mut memo,
        &stats(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    (memo, group)
}

fn logical_only_scan() -> (Memo, GroupId) {
    let (mut memo, group) = super::single_scan_memo();
    let physical = memo.groups[group].physical_exprs.remove(0);
    let Operator::PhysicalScan(scan) = physical.op else {
        panic!("scan fixture")
    };
    memo.push_alternative(
        group,
        super::super::super::memo::MExpr {
            id: physical.id,
            op: Operator::LogicalScan(scan),
            children: Vec::new(),
        },
    );
    assert!(memo.groups[group].physical_exprs.is_empty());
    assert_eq!(memo.groups[group].logical_exprs.len(), 1);
    (memo, group)
}

#[test]
fn search_entry_preserves_control_before_cache_cycle_or_infeasibility() {
    let (memo, group) = super::single_scan_memo();
    let (logical, logical_group) = logical_only_scan();
    let required = PhysicalPropertySet::any();
    for error in errors() {
        let control = Control::new(error.clone(), 1);
        let mut search = SearchContext::new(stats(), CostOptions::default(), &control);
        assert_eq!(
            search.optimize_group(&memo, group, &required),
            Err(SqlCompileError::from(error.clone()))
        );
        assert!(search.winners.is_empty());
        assert!(search.in_progress.is_empty());
        assert_eq!(
            *control.observed.lock().unwrap(),
            vec![(CompilePhase::Validate, 0)]
        );

        control.mode.store(0, Ordering::SeqCst);
        let cost = search.optimize_group(&memo, group, &required).unwrap();
        assert!(cost.is_finite());
        let cached_index = search.winners[&(group, required.clone())].expr_index;
        control.mode.store(1, Ordering::SeqCst);
        assert_eq!(
            search.optimize_group(&memo, group, &required),
            Err(SqlCompileError::from(error.clone()))
        );
        assert_eq!(search.winners.len(), 1);
        assert_eq!(
            search.winners[&(group, required.clone())].expr_index,
            cached_index
        );

        let mut logical_search = SearchContext::new(stats(), CostOptions::default(), &control);
        assert_eq!(
            logical_search.optimize_group(&logical, logical_group, &required),
            Err(SqlCompileError::from(error.clone()))
        );
        assert!(logical_search.winners.is_empty());
        assert!(logical_search.in_progress.is_empty());

        // Exercise the actual cycle-guard fast path, with a key already
        // owned by an outer search invocation, without changing the memo.
        let mut cyclic = SearchContext::new(stats(), CostOptions::default(), &control);
        cyclic.in_progress.insert((group, required.clone()));
        assert_eq!(
            cyclic.optimize_group(&memo, group, &required),
            Err(SqlCompileError::from(error))
        );
        assert!(cyclic.winners.is_empty());
    }
}

#[test]
fn wide_real_search_stops_at_positive_quantum_without_publishing_a_winner() {
    let (memo, group) = scan_alternatives(320);
    let required = PhysicalPropertySet::any();
    for error in errors() {
        let control = Control::new(error.clone(), 2);
        let mut search = SearchContext::new(stats(), CostOptions::default(), &control);
        assert_eq!(
            search.optimize_group(&memo, group, &required),
            Err(SqlCompileError::from(error))
        );
        assert!(search.winners.is_empty());
        assert!(search.in_progress.is_empty());
        assert_eq!(
            *control.observed.lock().unwrap(),
            vec![
                (CompilePhase::Validate, 0),
                (CompilePhase::Validate, 0),
                (CompilePhase::Validate, 0),
                (CompilePhase::Validate, MAX_UNOBSERVED_COMPILE_WORK),
            ]
        );

        // The interrupted invocation did not leave a cycle sentinel or a
        // fake Infinity winner. A separately permitted search still picks
        // the original first-inserted equal-cost physical alternative.
        control.mode.store(0, Ordering::SeqCst);
        let cost = search.optimize_group(&memo, group, &required).unwrap();
        assert!(cost.is_finite());
        assert_eq!(search.winners[&(group, required.clone())].expr_index, 0);
        assert!(search.in_progress.is_empty());
    }
}

#[test]
fn final_control_failure_does_not_publish_computed_or_infeasible_winners() {
    let (mut memo, group) = super::single_scan_memo();
    crate::optimizer::stats::derive_group_statistics(
        &mut memo,
        &stats(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let (logical, logical_group) = logical_only_scan();
    let required = PhysicalPropertySet::any();
    for error in errors() {
        let control = Control::new(error.clone(), 3);
        let mut search = SearchContext::new(stats(), CostOptions::default(), &control);
        assert_eq!(
            search.optimize_group(&memo, group, &required),
            Err(SqlCompileError::from(error.clone()))
        );
        assert!(search.winners.is_empty());
        assert!(search.in_progress.is_empty());
        let observed = control.observed.lock().unwrap();
        assert_eq!(observed.len(), 4);
        assert!(
            observed[..3]
                .iter()
                .all(|event| *event == (CompilePhase::Validate, 0))
        );
        assert!(observed[3].1 > 0 && observed[3].1 < MAX_UNOBSERVED_COMPILE_WORK);
        drop(observed);

        let empty_control = Control::new(error.clone(), 4);
        let mut empty_search = SearchContext::new(stats(), CostOptions::default(), &empty_control);
        assert_eq!(
            empty_search.optimize_group(&logical, logical_group, &required),
            Err(SqlCompileError::from(error))
        );
        assert!(empty_search.winners.is_empty());
        assert!(empty_search.in_progress.is_empty());
        assert_eq!(
            *empty_control.observed.lock().unwrap(),
            vec![(CompilePhase::Validate, 0), (CompilePhase::Validate, 0)]
        );
    }
}

#[test]
fn successful_controlled_search_keeps_cost_ties_enforcers_and_infeasibility() {
    let (memo, group) = scan_alternatives(320);
    let (logical, logical_group) = logical_only_scan();
    let control = Control::new(CompileControlError::Cancelled, 0);
    let mut search = SearchContext::new(stats(), CostOptions::default(), &control);
    let any = PhysicalPropertySet::any();
    let cost = search.optimize_group(&memo, group, &any).unwrap();
    let cached = search.optimize_group(&memo, group, &any).unwrap();
    assert_eq!(cost, cached);
    assert_eq!(search.winners[&(group, any)].expr_index, 0);
    let gather = PhysicalPropertySet::gather();
    let gathered = search.optimize_group(&memo, group, &gather).unwrap();
    assert!(gathered.is_finite());
    assert!(search.winners[&(group, gather)].enforcers.first().is_some());
    let mut logical_search = SearchContext::new(stats(), CostOptions::default(), &control);
    assert!(
        logical_search
            .optimize_group(&logical, logical_group, &PhysicalPropertySet::any())
            .unwrap()
            .is_infinite()
    );
    assert!(
        control
            .observed
            .lock()
            .unwrap()
            .iter()
            .any(|(_, units)| { *units == MAX_UNOBSERVED_COMPILE_WORK })
    );
}
