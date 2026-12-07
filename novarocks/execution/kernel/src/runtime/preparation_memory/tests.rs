// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use std::cell::Cell;

struct Control {
    checkpoints: Cell<usize>,
    stopped: ExecutionFailure,
    stop_at: usize,
}
impl SynchronousPreparationControl for Control {
    fn checkpoint(&self) -> ExecutionResult<()> {
        let call = self.checkpoints.get() + 1;
        self.checkpoints.set(call);
        if call >= self.stop_at {
            Err(self.stopped.clone())
        } else {
            Ok(())
        }
    }
}

fn control(stop_at: usize) -> Control {
    Control {
        checkpoints: Cell::new(0),
        stopped: ExecutionFailure::from_domain(PreparationMemoryStop::Abort(
            AbortCause::LeaseExpired,
        )),
        stop_at,
    }
}

#[test]
fn preparation_control_keeps_the_original_stop_before_and_after_the_body() {
    for stop_at in [1, 2, 3] {
        let control = control(stop_at);
        let calls = Cell::new(0);
        let result = materialize_preparation(&control, || {
            calls.set(calls.get() + 1);
            Ok::<_, ()>(42)
        });
        assert_eq!(calls.get(), usize::from(stop_at != 1));
        if stop_at <= 2 {
            let Err(SynchronousPreparationFailure::Host(PreparationMemoryRefusal::Interrupted(
                original,
            ))) = result
            else {
                panic!("expected the original stop");
            };
            assert!(std::ptr::eq(original.cause(), control.stopped.cause()));
        } else {
            assert!(matches!(result, Ok(42)));
        }
    }
}

#[test]
fn preparation_body_failure_keeps_its_original_result() {
    let control = control(2);
    let original = Arc::new("original construction failure");
    let result = materialize_preparation(&control, || Err::<(), _>(Arc::clone(&original)));
    let Err(SynchronousPreparationFailure::Body(actual)) = result else {
        panic!("expected original construction failure");
    };
    assert!(Arc::ptr_eq(&original, &actual));
    assert_eq!(control.checkpoints.get(), 1);
}
