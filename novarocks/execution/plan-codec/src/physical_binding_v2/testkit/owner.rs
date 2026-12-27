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

use crate::physical_binding_v2::{BindingCodecError, BindingProjectionLimits};
use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::BoundFunction;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionArgumentType, FunctionId,
    FunctionKind, FunctionOverloadId, FunctionValueType, PureCompileControl,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub const SOURCE: usize = 512 * 1024;

#[derive(Default)]
pub struct Control(Mutex<State>);
#[derive(Default)]
struct State {
    armed: bool,
    stop: Option<(usize, CompileControlError)>,
    trace: Vec<(CompilePhase, u32)>,
}
impl Control {
    pub fn arm(&self, stop: Option<(usize, CompileControlError)>) {
        *self.0.lock().unwrap() = State {
            armed: true,
            stop,
            trace: Vec::new(),
        };
    }
    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.0.lock().unwrap().trace.clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, p: CompilePhase, n: u32) -> Result<(), CompileControlError> {
        let mut s = self.0.lock().unwrap();
        if !s.armed {
            return Ok(());
        }
        assert_eq!(p, CompilePhase::Validate);
        assert!(n <= 256);
        let at = s.trace.len();
        if let Some((i, _)) = s.stop {
            assert!(at <= i, "callback after originating refusal");
        }
        s.trace.push((p, n));
        match s.stop.clone() {
            Some((i, c)) if i == at => Err(c),
            _ => Ok(()),
        }
    }
}

pub fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 4096,
        max_type_references: 8192,
        max_request_bytes: 32 * 1024 * 1024,
        max_allocation_requests: 16384,
        max_coexisting_source_and_request_bytes: 64 * 1024 * 1024,
        max_work: 4_000_000_000,
    }
}

pub fn values() -> [(u32, FunctionValueType); 3] {
    [
        (0, FunctionValueType::new(DataType::Int64, false)),
        (
            7,
            FunctionValueType::new(
                DataType::Struct(
                    vec![Arc::new(
                        Field::new("child", DataType::Int32, true)
                            .with_metadata(HashMap::from([("original".into(), "field".into())])),
                    )]
                    .into(),
                ),
                true,
            ),
        ),
        (
            u32::MAX,
            FunctionValueType::new(
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ),
    ]
}

pub fn scalar(
    kind: FunctionKind,
    arguments: Vec<FunctionArgumentType>,
    result: FunctionValueType,
) -> BoundFunction {
    BoundFunction::from_exact_signature(
        FunctionId::try_new("owner/exact").unwrap(),
        FunctionOverloadId::try_new("owner/selected").unwrap(),
        kind,
        novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
            arguments.into_boxed_slice(),
        ),
        result,
    )
}

pub fn finish<T>(
    out: Result<T, BindingCodecError>,
    work: CompileCheckpoints<'_>,
) -> Result<T, BindingCodecError> {
    if matches!(&out, Err(BindingCodecError::Control(_))) {
        return out;
    }
    work.finish()?;
    out
}
