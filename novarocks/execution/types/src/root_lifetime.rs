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

//! Why a Root stopped serving reads.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootRetentionClose {
    NodeExecutionReleased,
    NodeExecutionAborted,
    Abandoned,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootLifetimeError {
    Closed,
    ConflictingEnd,
}
impl std::fmt::Display for RootLifetimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed => "root retention is closed",
            Self::ConflictingEnd => "root terminal publication is immutable",
        })
    }
}
impl std::error::Error for RootLifetimeError {}

impl novarocks_failure_types::FailureProjection for RootLifetimeError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        let (class, code) = match self {
            Self::Closed => (FailureClass::Control, 220),
            Self::ConflictingEnd => (FailureClass::Invariant, 221),
            // 222-225 are retired and must not be reused.
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
