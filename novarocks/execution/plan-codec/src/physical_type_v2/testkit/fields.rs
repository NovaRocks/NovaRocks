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
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::PureCompileControl;
use std::sync::Arc;
use std::sync::Mutex;

#[derive(Default)]
pub struct Scope {
    pub events: Mutex<Vec<u32>>,
    pub fail: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Scope {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        let mut trace = self.events.lock().unwrap();
        let index = trace.len();
        trace.push(units);
        if phase == CompilePhase::Encode
            && let Some((at, error)) = self.fail.clone()
            && at == index
        {
            return Err(error);
        }
        Ok(())
    }
}

pub fn envelope() -> TypeProjectionLimits {
    TypeProjectionLimits {
        max_definitions: 100_000,
        max_expanded_nodes: 1_000_000,
        max_string_bytes: 1_000_000,
    }
}

pub fn field(name: &str, ty: DataType) -> Arc<Field> {
    Arc::new(Field::new(name, ty, false))
}
