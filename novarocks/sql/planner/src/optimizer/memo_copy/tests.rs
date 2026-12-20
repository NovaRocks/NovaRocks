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

//! Observe memo insertion and its original cancellation checkpoints.

use super::*;
use crate::optimizer::operator::{CTEProduceOp, UnionOp, ValuesOp};
use novarocks_scalar_types::CompileControlError;
use std::sync::{Arc, Mutex};

struct Control {
    units: Mutex<Vec<u32>>,
    fail_at: Option<u32>,
    error: CompileControlError,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.units.lock().unwrap().push(units);
        if self.fail_at == Some(units) {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}
fn control(fail_at: Option<u32>, error: CompileControlError) -> Control {
    Control {
        units: Mutex::new(Vec::new()),
        fail_at,
        error,
    }
}
fn leaf() -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    }))
}
fn wide() -> OptExpr {
    OptExpr::new(
        Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![],
            child_output_columns: vec![vec![]; 320],
        }),
        (0..320).map(|_| leaf()).collect(),
    )
}
fn assert_class(error: SqlCompileError, expected: CompileControlError) {
    assert!(matches!(
        (error, expected),
        (SqlCompileError::Cancelled, CompileControlError::Cancelled)
            | (
                SqlCompileError::DeadlineExceeded,
                CompileControlError::DeadlineExceeded
            )
            | (
                SqlCompileError::ResourceExhausted,
                CompileControlError::ResourceExhausted
            )
    ));
}
#[test]
fn memo_copy_control_entry_batch_and_finish_preserve_typed_errors() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for (expr, fail_at) in [(leaf(), 0), (wide(), 256), (leaf(), 1)] {
            let owner = control(Some(fail_at), error.clone());
            let mut memo = Memo::new();
            assert_class(
                opt_expr_to_memo(&expr, &mut memo, &owner).unwrap_err(),
                error.clone(),
            );
            if fail_at == 0 {
                assert!(memo.groups.is_empty());
            }
            assert!(owner.units.lock().unwrap().contains(&fail_at));
        }
    }
}
#[test]
fn memo_copy_control_preserves_postorder_ids_cte_index_and_drops_owner() {
    let owner = Arc::new(control(None, CompileControlError::Cancelled));
    let weak = Arc::downgrade(&owner);
    let mut memo = Memo::new();
    let root = opt_expr_to_memo(&wide(), &mut memo, owner.as_ref()).unwrap();
    assert_eq!(root, 320);
    assert_eq!(
        memo.groups[root].logical_exprs[0].children,
        (0..320).collect::<Vec<_>>()
    );
    for (id, group) in memo.groups.iter().enumerate() {
        assert_eq!(group.logical_exprs[0].id, id);
    }
    let cte = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 17,
            output_columns: vec![],
        }),
        vec![leaf()],
    );
    let group = opt_expr_to_memo(&cte, &mut memo, owner.as_ref()).unwrap();
    assert_eq!(memo.cte_produce_groups[&17], group);
    assert_eq!(memo.groups[group].logical_exprs[0].id, 322);
    let units = owner.units.lock().unwrap().clone();
    assert_eq!(
        &units
            .iter()
            .copied()
            .filter(|u| *u > 0)
            .take(3)
            .collect::<Vec<_>>(),
        &[256, 256, 129]
    );
    drop(owner);
    assert!(weak.upgrade().is_none());
    assert_eq!(memo.groups.len(), 323);
}
