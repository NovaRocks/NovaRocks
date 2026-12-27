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

//! Shared projection inputs and compile checkpoints for codec and host tests.

use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

pub mod binding;
pub mod constant;
pub mod types;

pub struct Control {
    calls: Mutex<Vec<u32>>,
    refuse: Option<(usize, CompileControlError)>,
}
impl Control {
    pub fn new(refuse: Option<(usize, CompileControlError)>) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            refuse,
        }
    }
    pub fn checkpoint_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut calls = self.calls.lock().unwrap();
        calls.push(units);
        if let Some((at, cause)) = self.refuse.clone()
            && calls.len() == at
        {
            return Err(cause);
        }
        Ok(())
    }
}
