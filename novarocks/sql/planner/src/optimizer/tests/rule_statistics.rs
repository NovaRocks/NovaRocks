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

//! What one memo rule leaves in the statistics, and which names are rules.

use super::super::*;
use crate::compiler::SqlRuleRecord;
use crate::optimizer::memo::MExpr;
use crate::optimizer::operator::{LimitOp, ValuesOp};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rule::{NewExpr, RuleType};
use std::sync::Mutex;

fn limit(limit: i64) -> Operator {
    Operator::LogicalLimit(LimitOp {
        requires_order: false,
        limit: Some(limit),
        offset: None,
        with_ties: false,
    })
}

fn expr(memo: &mut Memo, op: Operator, children: Vec<memo::GroupId>) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op,
        children,
    }
}

/// Lifts the limit of the input. Only a limit of 1 over a limit takes part.
struct LiftInputLimit;

impl Rule for LiftInputLimit {
    fn name(&self) -> &str {
        "LiftInputLimit"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(limit) if limit.limit == Some(1))
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Limit,
            children: vec![Pattern::Op {
                kind: OpKind::Limit,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn apply(
        &self,
        _: &MExpr,
        _: &mut Memo,
        _: &dyn PureCompileControl,
    ) -> Result<Vec<NewExpr>, SqlCompileError> {
        unreachable!("the rule reads its binding")
    }

    fn apply_bound(
        &self,
        binding: &binder::Binding,
        memo: &mut Memo,
        _: &dyn PureCompileControl,
    ) -> Result<Vec<NewExpr>, SqlCompileError> {
        Ok(vec![NewExpr {
            op: binding.op(memo, 1).clone(),
            children: binding.children(1).to_vec(),
        }])
    }
}

/// A limit of 1 whose input has one expression per entry of `inputs`, checked
/// once. `known` is already an alternative of the root.
fn lift(inputs: &[i64], known: i64) -> SqlRuleRecord {
    let mut memo = Memo::new();
    let values = Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    });
    let leaf = expr(&mut memo, values, vec![]);
    let leaf = memo.new_group(leaf);
    let first = expr(&mut memo, limit(inputs[0]), vec![leaf]);
    let input = memo.new_group(first);
    for &other in &inputs[1..] {
        let other = expr(&mut memo, limit(other), vec![leaf]);
        memo.push_alternative(input, other);
    }
    let root = expr(&mut memo, limit(1), vec![input]);
    let root = memo.new_group(root);
    let known = expr(&mut memo, limit(known), vec![leaf]);
    memo.push_alternative(root, known);

    let recorder = RuleRecorder::default();
    let control = test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    check_memo_rule(
        &LiftInputLimit,
        &mut memo,
        (root, 0),
        control,
        &mut work,
        &recorder,
    )
    .unwrap();
    work.finish().unwrap();
    record_of(&recorder, "LiftInputLimit")
}

fn record_of(recorder: &RuleRecorder, name: &str) -> SqlRuleRecord {
    let seen = Arc::new(Mutex::new(None));
    let sink = Arc::clone(&seen);
    let name = name.to_string();
    recorder.hand_over(Some(&move |statistics| {
        *sink.lock().unwrap() = statistics.get(&name).cloned();
    }));
    let record = seen.lock().unwrap().take();
    record.expect("the rule was recorded")
}

#[test]
fn a_candidate_that_exists_is_an_execution_without_a_change() {
    let record = lift(&[5], 5);
    assert_eq!((record.checks, record.applied), (1, 0));
    assert_eq!((record.executions, record.matches), (1, 0));
    assert_eq!(record.failures, 0);
    assert!(record.execution_nanos <= record.check_nanos);
}

#[test]
fn two_bindings_are_one_check_and_two_executions() {
    let record = lift(&[5, 6], 5);
    assert_eq!((record.checks, record.applied), (1, 1));
    assert_eq!((record.executions, record.matches), (2, 1));
    assert!(record.execution_nanos <= record.check_nanos);
}

#[test]
fn a_shape_that_does_not_match_is_a_check_without_an_execution() {
    let mut memo = Memo::new();
    let values = Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    });
    let leaf = expr(&mut memo, values, vec![]);
    let leaf = memo.new_group(leaf);
    let root = expr(&mut memo, limit(1), vec![leaf]);
    memo.new_group(root);
    let recorder = RuleRecorder::default();
    explore(
        &mut memo,
        &[Box::new(LiftInputLimit)],
        &options::OptimizerOptions::default_settings(),
        test_optimizer_control(),
        &recorder,
    )
    .unwrap();
    let record = record_of(&recorder, "LiftInputLimit");
    assert_eq!((record.checks, record.applied), (1, 0));
    assert_eq!((record.executions, record.matches), (0, 0));
}

#[test]
fn every_rule_has_one_name_and_whole_plan_steps_have_none() {
    let names = optimizer_rule_names();
    let distinct: HashSet<_> = names.iter().map(String::as_str).collect();
    assert_eq!(distinct.len(), names.len());
    for rule in crate::planner::imv_rewrite::pipeline::build_imv_pipeline().rule_names() {
        assert!(distinct.contains(rule), "{rule}");
    }
    for rule in ["ReorderJoins", cascades_rules::mv_rewrite::RULE_NAME] {
        assert!(distinct.contains(rule), "{rule}");
    }
    for step in [
        COST_BASED_SEARCH,
        "ReorderSemiAntiJoins",
        cse_pass::CSE_RULE,
        crate::planner::physical::runtime_filter_placement::RUNTIME_FILTER_RULE,
    ] {
        assert!(!distinct.contains(step), "{step}");
    }
}
