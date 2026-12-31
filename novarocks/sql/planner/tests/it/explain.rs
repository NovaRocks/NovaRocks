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

pub(super) mod completed;
mod numbering;

use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_sql::compiler::{
    ExplainLevel, ExplainRenderBudget, SqlCompileControl, SqlCompileError, render_completed_plan,
};
use novarocks_sql_testkit::sql_source_with_declared_fields_in;
use std::sync::atomic::{AtomicBool, Ordering};

struct StopOnWork(CompileControlError, AtomicBool);
impl PureCompileControl for StopOnWork {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(
            !self.1.load(Ordering::Relaxed),
            "called after control failure"
        );
        if units > 0 {
            self.1.store(true, Ordering::Relaxed);
            return Err(self.0.clone());
        }
        Ok(())
    }
}

#[test]
fn contract_rendering_observes_budget_and_original_control_before_publishing_lines() {
    let completed = sql_source_with_declared_fields_in(
        crate::fixtures::without_builtins(),
        "SELECT 1 UNION ALL SELECT 2",
        &[],
    );
    let render = |budget, control: &dyn PureCompileControl| {
        render_completed_plan(
            completed.plan(),
            &[],
            ExplainLevel::Contract,
            None,
            budget,
            control,
        )
    };
    let control = SqlCompileControl::unbounded();
    let ordinary = ExplainRenderBudget::default();
    let expected = render(ordinary, &control).unwrap();
    assert!(
        expected
            .iter()
            .any(|line| line.starts_with("PLAN FRAGMENT "))
    );
    for budget in [
        ExplainRenderBudget::try_new(1, 1).unwrap(),
        ExplainRenderBudget::try_new(1, ordinary.max_bytes()).unwrap(),
    ] {
        assert!(
            matches!(render(budget, &control), Err(SqlCompileError::InvalidRequest(message)) if message.contains("exceeds budget"))
        );
    }
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let stop = StopOnWork(failure.clone(), AtomicBool::new(false));
        assert!(matches!(
            (failure, render(ordinary, &stop)),
            (
                CompileControlError::Cancelled,
                Err(SqlCompileError::Cancelled)
            ) | (
                CompileControlError::DeadlineExceeded,
                Err(SqlCompileError::DeadlineExceeded)
            ) | (
                CompileControlError::ResourceExhausted,
                Err(SqlCompileError::ResourceExhausted)
            )
        ));
        assert_eq!(render(ordinary, &control).unwrap(), expected);
    }
}
