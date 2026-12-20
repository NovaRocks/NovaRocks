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
use crate::optimizer::memo::{LogicalProperties, MExpr};
use crate::optimizer::operator::ValuesOp;
use novarocks_scalar_types::CompileControlError;
use std::sync::atomic::{AtomicBool, Ordering};

struct Once {
    remaining: AtomicBool,
    error: CompileControlError,
}
impl PureCompileControl for Once {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        if units > 0 && self.remaining.swap(false, Ordering::Relaxed) {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}
#[test]
fn search_statistics_control_one_shot_failure_is_not_empty_group_fallback() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut memo = Memo::new();
        let root = memo.new_group(MExpr {
            id: 0,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        for id in 1..320 {
            memo.add_expr_to_group(
                root,
                MExpr {
                    id,
                    op: Operator::LogicalValues(ValuesOp {
                        rows: vec![],
                        columns: vec![],
                    }),
                    children: vec![],
                },
            );
        }
        assert_eq!(memo.groups[root].logical_exprs.len(), 320);
        let control = Once {
            remaining: AtomicBool::new(true),
            error: error.clone(),
        };
        let stats_input = OptimizerStatsInput::from_test_table_statistics(&HashMap::new());
        let result = stats_for_group(&memo.groups[root], &memo, &stats_input, &control);
        assert!(matches!(
            (result, error),
            (
                Err(SqlCompileError::Cancelled),
                CompileControlError::Cancelled
            ) | (
                Err(SqlCompileError::DeadlineExceeded),
                CompileControlError::DeadlineExceeded
            ) | (
                Err(SqlCompileError::ResourceExhausted),
                CompileControlError::ResourceExhausted
            )
        ));
        control.checkpoint(CompilePhase::Validate, 256).unwrap();
        assert!(memo.groups[root].logical_props.is_none());
    }
}
#[test]
fn search_statistics_control_keeps_empty_group_and_cached_statistics_distinct() {
    let mut memo = Memo::new();
    let root = memo.new_group(MExpr {
        id: 0,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    memo.groups[root].logical_exprs.clear();
    let stats_input = OptimizerStatsInput::from_test_table_statistics(&HashMap::new());
    let control = crate::optimizer::test_optimizer_control();
    let empty = stats_for_group(&memo.groups[root], &memo, &stats_input, control).unwrap();
    assert_eq!(empty.output_row_count, 1.0);
    assert_eq!(
        empty.row_count_confidence,
        crate::optimizer::statistics::Confidence::Fallback
    );
    memo.groups[root].logical_props = Some(LogicalProperties::new(vec![], 73.0));
    let cached = stats_for_group(&memo.groups[root], &memo, &stats_input, control).unwrap();
    assert_eq!(cached.output_row_count, 73.0);
}
