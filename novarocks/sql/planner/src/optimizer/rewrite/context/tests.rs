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

//! Inspect internal rule selection, traversal or trace state during rewriting.

use super::*;
use crate::optimizer::rewrite::phase::RewritePhase;

#[derive(Debug, PartialEq, Eq)]
struct TestExtension {
    value: i32,
}

#[test]
fn query_context_uses_disabled_rules() {
    let ctx = RewriteContext::for_query(vec!["RuleA".to_string()]);
    assert_eq!(ctx.consumer(), RewriteConsumer::Query);
    assert_eq!(
        ctx.policy().failure_policy,
        RewriteFailurePolicy::CollectDiagnostics
    );
    assert_eq!(ctx.policy().max_iterations, 8);
    assert!(!ctx.is_rule_enabled("RuleA"));
    assert!(ctx.is_rule_enabled("RuleB"));
}

#[test]
fn context_exposes_mutable_policy_and_trace() {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.policy_mut().max_iterations = 3;
    ctx.trace_mut().phase_started(RewritePhase::Validation);

    assert_eq!(ctx.policy().max_iterations, 3);
    assert_eq!(ctx.trace().events().len(), 1);
}

#[test]
fn mv_context_defaults_to_fail_fast() {
    let ctx = RewriteContext::for_mv_refresh(Vec::<String>::new());
    assert_eq!(ctx.consumer(), RewriteConsumer::MaterializedViewRefresh);
    assert_eq!(ctx.policy().failure_policy, RewriteFailurePolicy::FailFast);
}

#[test]
fn context_extension_round_trips() {
    let mut ctx = RewriteContext::for_mv_refresh(Vec::<String>::new());
    ctx.set_extension(TestExtension { value: 7 });
    assert_eq!(
        ctx.extension::<TestExtension>(),
        Some(&TestExtension { value: 7 })
    );
    assert!(ctx.extension::<String>().is_none());
}

#[test]
fn query_context_exposes_stats_input() {
    use crate::optimizer::statistics::TableStatistics;
    use std::collections::HashMap;

    let mut stats = HashMap::new();
    stats.insert(
        "db.tbl".to_string(),
        TableStatistics {
            row_count: 10,
            column_stats: HashMap::new(),
        },
    );

    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_query_stats_input(OptimizerStatsInput::from_test_table_statistics(&stats));

    assert!(
        ctx.query_stats_input()
            .unwrap()
            .test_table_statistics()
            .unwrap()
            .contains_key("db.tbl")
    );
}

#[test]
fn column_ref_factory_can_be_set_and_read() {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    assert!(ctx.column_ref_factory().is_none());
    let factory = Rc::new(RefCell::new(ColumnRefFactory::default()));
    ctx.set_column_ref_factory(Rc::clone(&factory));
    assert!(ctx.column_ref_factory().is_some());
}

#[test]
fn existing_optimizer_deadline_is_typed_and_clone_borrows_same_request() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut ctx = RewriteContext::for_query_with_settings(
        Default::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        &control,
    );
    ctx.set_deadline(Instant::now() - std::time::Duration::from_millis(1));
    let cloned = ctx.clone();
    assert!(std::ptr::eq(ctx.control, cloned.control));
    assert_eq!(
        ctx.check_deadline("test"),
        Err(SqlCompileError::DeadlineExceeded)
    );
}
