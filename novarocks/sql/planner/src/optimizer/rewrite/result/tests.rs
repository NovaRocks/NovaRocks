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
use crate::optimizer::operator::{Operator, ValuesOp};
use crate::optimizer::opt_expr::OptExpr;

#[test]
fn rejected_diagnostic_preserves_rule_and_message() {
    let diagnostic = RewriteDiagnostic::rejected("RuleA", "unsupported join shape");
    assert_eq!(diagnostic.rule, "RuleA");
    assert_eq!(diagnostic.message, "unsupported join shape");
    assert_eq!(diagnostic.kind, RewriteDiagnosticKind::Rejected);
}

#[test]
fn error_diagnostic_preserves_rule_and_message() {
    let diagnostic = RewriteDiagnostic::error("RuleB", "rewrite failed");
    assert_eq!(diagnostic.rule, "RuleB");
    assert_eq!(diagnostic.message, "rewrite failed");
    assert_eq!(diagnostic.kind, RewriteDiagnosticKind::Error);
}

#[test]
fn rewrite_result_variants_hold_payloads() {
    assert!(matches!(RewriteResult::Unchanged, RewriteResult::Unchanged));

    let changed = RewriteResult::Changed(OptExpr::new(
        Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        vec![],
    ));
    assert!(matches!(
        changed,
        RewriteResult::Changed(OptExpr {
            op: Operator::LogicalValues(_),
            ..
        })
    ));

    let rejected = RewriteResult::Rejected(RewriteDiagnostic::rejected("RuleC", "not applicable"));
    let RewriteResult::Rejected(diagnostic) = rejected else {
        panic!("expected rejected result");
    };
    assert_eq!(diagnostic.rule, "RuleC");
    assert_eq!(diagnostic.message, "not applicable");
}
