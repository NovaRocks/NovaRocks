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
//! A stop request ends the pass with its own error, wherever it arrives.

use super::*;
use novarocks_scalar_types::CompileControlError;
use std::sync::atomic::{AtomicUsize, Ordering};

struct StopAt {
    calls: AtomicUsize,
    at: usize,
    error: CompileControlError,
}

impl PureCompileControl for StopAt {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == self.at {
            return Err(self.error.clone());
        }
        Ok(())
    }
}

fn run(
    (arena, plan): &(ScalarArena, OptExpr),
    at: usize,
    error: CompileControlError,
) -> (Result<(), SqlCompileError>, usize, Memo) {
    let (mut memo, root) = memo_of(arena.clone(), plan);
    known_rows(&mut memo, 1000.);
    let control = StopAt {
        calls: AtomicUsize::new(0),
        at,
        error,
    };
    let result = reorder_joins(
        &mut memo,
        root,
        8,
        true,
        &no_statistics(),
        &control,
        &RuleRecorder::default(),
    )
    .map(|_| ());
    (result, control.calls.into_inner(), memo)
}

/// The second plan has two partitions, new inputs and a restored root.
#[test]
fn stop_requests_keep_their_kind_at_every_checkpoint() {
    let mut arena = ScalarArena::new();
    let plan = keyed(&mut arena, 4, &star(4));
    let (_, view_arena, view) = projection::views()
        .into_iter()
        .find(|(name, ..)| *name == "a filter between two views")
        .unwrap();
    let mut tests = ScalarArena::new();
    let mixed = semi_anti::two_tests(&mut tests, JoinKind::LeftSemi, JoinKind::LeftAnti);
    // Include both ordinary splits and alternative last matches in the
    // interrupted pass, including splits with matches below an inner join.
    let key = equal(&mut tests, 101, 401);
    let mixed = join(&mut tests, mixed, scan(&[401]), &[key]);
    for query in [(arena, plan), (view_arena, view), (tests, mixed)] {
        let (result, calls, _) = run(&query, usize::MAX, CompileControlError::Cancelled);
        result.unwrap();
        assert!(calls > 20);
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let expected = format!("{:?}", SqlCompileError::from(error.clone()));
            for at in 0..calls {
                let (result, _, memo) = run(&query, at, error.clone());
                assert_eq!(format!("{:?}", result.unwrap_err()), expected, "{at}");
                for props in memo.groups.iter().filter_map(|g| g.logical_props.as_ref()) {
                    assert!(props.row_count.is_finite());
                    assert!(!props.output_columns.is_empty());
                }
            }
        }
    }
}
