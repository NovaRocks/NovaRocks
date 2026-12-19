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

use crate::compiler::SqlCompileError;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;

/// Copy a construction tree in source post-order using the request's control.
/// Partial groups remain private to the caller if observation fails; no root is
/// returned until the final pending work has been observed.
pub(crate) fn opt_expr_to_memo(
    expr: &OptExpr,
    memo: &mut Memo,
    control: &dyn PureCompileControl,
) -> Result<GroupId, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let mut next_id = super::next_expr_id_observed(memo, &mut work)?;
    struct Frame<'a> {
        expr: &'a OptExpr,
        next_child: usize,
        children: Vec<GroupId>,
    }
    let mut stack = vec![Frame {
        expr,
        next_child: 0,
        children: Vec::new(),
    }];
    let root = loop {
        let frame = stack.last_mut().expect("copy stack contains its root");
        if let Some(child) = frame.expr.children.get(frame.next_child) {
            work.step()?;
            frame.next_child += 1;
            stack.push(Frame {
                expr: child,
                next_child: 0,
                children: Vec::new(),
            });
            continue;
        }
        let frame = stack.pop().expect("finished copy frame");
        work.step()?;
        // Operator payloads still use their existing opaque clone. These
        // observations bound interruption around it, not its internal work.
        control.checkpoint(CompilePhase::Validate, 0)?;
        let op = frame.expr.op.clone();
        control.checkpoint(CompilePhase::Validate, 0)?;
        let mexpr = MExpr {
            id: next_id,
            op,
            children: frame.children,
        };
        next_id = next_id
            .checked_add(1)
            .ok_or(SqlCompileError::ResourceExhausted)?;
        let group = memo.new_group(mexpr);
        if let Operator::LogicalCTEProduce(op) = &frame.expr.op {
            memo.cte_produce_groups.insert(op.cte_id, group);
        }
        match stack.last_mut() {
            Some(parent) => parent.children.push(group),
            None => break group,
        }
    };
    work.finish()?;
    Ok(root)
}

#[cfg(test)]
mod tests;
