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

//! Capture the original Decode prefix for both item counts and private package validation.

use crate::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::sync::Mutex;

pub const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
pub struct OwnerControl {
    stop: Option<(usize, CompileControlError)>,
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for OwnerControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(
            phase,
            CompilePhase::Decode,
            "borrowed path created a Validate scope"
        );
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}
pub fn finish<T>(
    work: CompileCheckpoints<'_>,
    result: Result<T, FrozenPruningError>,
) -> Result<T, FrozenPruningError> {
    if matches!(result, Err(FrozenPruningError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

pub fn assert_causes(run: impl Fn(&OwnerControl) -> Result<(), FrozenPruningError>) {
    let c = OwnerControl::default();
    let result = run(&c);
    assert!(!matches!(result, Err(FrozenPruningError::Control(_))));
    let baseline = c.trace.lock().unwrap().clone();
    assert!(!baseline.is_empty());
    for at in 0..baseline.len() {
        for cause in CAUSES {
            let c = OwnerControl {
                stop: Some((at, cause.clone())),
                ..OwnerControl::default()
            };
            assert_eq!(run(&c), Err(FrozenPruningError::Control(cause)));
            assert_eq!(*c.trace.lock().unwrap(), baseline[..=at]);
        }
    }
}
