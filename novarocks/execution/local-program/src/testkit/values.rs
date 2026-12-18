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

use crate::{SlotId, StaticLayout};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Arc;

#[derive(Default)]
pub struct Control {
    pub calls: std::sync::Mutex<Vec<u32>>,
    pub refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::LowerProgram);
        let mut calls = self.calls.lock().unwrap();
        calls.push(units);
        if let Some((call, error)) = self.refusal.clone()
            && calls.len() == call
        {
            return Err(error);
        }
        Ok(())
    }
}
pub fn input() -> (RecordBatch, StaticLayout) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let layout = StaticLayout::try_new(schema, Arc::from([SlotId::new(7)])).unwrap();
    (batch, layout)
}
// Entry, schema equality before/after, retained traversal before/after,
// the actual independent batch-holder request before allocation,
// construction completion, and the caller's final boundary.
pub const BATCH_COMPILE_CHECKPOINTS: &[u32] = &[0, 0, 0, 0, 0, 0, 0, 0];
