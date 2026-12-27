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

mod array_invocation;
mod dictionary_publication;
mod input_adapter;
mod mixed_unit_filter;
mod project;
mod required_rows;

#[cfg(novarocks_dev_controls)]
#[test]
fn regexp_common_checkpoint_projects_the_original_runtime_failure() {
    use super::*;
    use crate::runtime::memory_test_control::{Position, TaskMemoryControl};
    use novarocks_functions::EvaluationCheckpoints;

    struct RegexpHold {
        phase: RegexpPhase,
        state: Arc<RuntimeErrorState>,
        original: ExecutionFailure,
    }
    impl TaskMemoryControl for RegexpHold {
        fn before_regexp_flush(
            &self,
            phase: RegexpPhase,
            offset: usize,
            arrived: &dyn Fn(),
            stopped: &dyn Fn() -> bool,
        ) {
            assert_eq!(phase, self.phase);
            assert_eq!(offset, 256);
            assert!(!stopped());
            arrived();
            self.state.set_error(self.original.clone());
            assert!(stopped());
        }

        fn reach(
            &self,
            _: Position,
            _: usize,
            _: &novarocks_memory::MemoryTrackingContext,
        ) -> ExecutionResult<Option<crate::exec::pipeline::step::WaitFact>> {
            panic!("unexpected operator hold")
        }
    }

    for phase in [
        RegexpPhase::Search,
        RegexpPhase::Compile,
        RegexpPhase::Backtrack,
    ] {
        let state = Arc::new(RuntimeErrorState::default());
        let mut control = RuntimeKernelControl::new(state.clone());
        let original = ExecutionFailure::from(KernelFailure::ResourceExhausted);
        control.memory_test_control = Some(Arc::new(RegexpHold {
            phase,
            state,
            original: original.clone(),
        }));
        let mut work = EvaluationCheckpoints::new(&control);
        work.advance(13).unwrap();
        let cause = work.regexp_progress(phase, 256).unwrap_err();
        assert_eq!(cause, KernelFailure::Cancelled);
        assert!(
            control
                .project_required_failure(cause.into())
                .same_occurrence(&original)
        );
        assert_eq!(work.finish(), Err(KernelFailure::Cancelled));
    }
}
