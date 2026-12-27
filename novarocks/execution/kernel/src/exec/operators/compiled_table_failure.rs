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

//! Typed failures of compiled table input and Arrow assembly.
use crate::runtime::task::{ExecutionFailure, ExecutionReason};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
use std::{error::Error, fmt};

#[derive(Debug)]
pub(super) struct CompiledTableFailure {
    pub node: usize,
    pub reason: CompiledTableFailureKind,
}
#[derive(Debug)]
pub(super) enum CompiledTableFailureKind {
    Arrow {
        outer: usize,
        cause: arrow::error::ArrowError,
    },
    InputPort,
    InputValueBindings,
    AlreadyFailed,
}
impl fmt::Display for CompiledTableFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "compiled TableFunction at local node {} ", self.node)?;
        match &self.reason {
            CompiledTableFailureKind::Arrow { outer, cause } => {
                write!(f, "outer column {outer} Arrow assembly failed: {cause}")
            }
            CompiledTableFailureKind::InputPort => {
                f.write_str("input differs from its frozen input port")
            }
            CompiledTableFailureKind::InputValueBindings => {
                f.write_str("input differs from its complete frozen value bindings")
            }
            CompiledTableFailureKind::AlreadyFailed => f.write_str("instance has already failed"),
        }
    }
}
impl Error for CompiledTableFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.reason {
            CompiledTableFailureKind::Arrow { cause, .. } => Some(cause),
            _ => None,
        }
    }
}
impl FailureProjection for CompiledTableFailure {
    fn failure_fact(&self) -> FailureFact {
        use CompiledTableFailureKind::*;
        let reason = match &self.reason {
            Arrow { .. } => ExecutionReason::TableArrow,
            InputPort | InputValueBindings => ExecutionReason::TableInputPort,
            AlreadyFailed => ExecutionReason::TableAlreadyFailed,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl From<CompiledTableFailure> for ExecutionFailure {
    fn from(cause: CompiledTableFailure) -> Self {
        Self::from_domain(cause)
    }
}
