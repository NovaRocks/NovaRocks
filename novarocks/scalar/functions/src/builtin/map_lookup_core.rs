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
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
    kernel_reason::MAP_KEY_INDETERMINATE,
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LookupRowFailure {
    MissingKey,
    Indeterminate,
}
impl LookupRowFailure {
    pub fn message(&self) -> &str {
        match self {
            Self::MissingKey => "Key not present in map",
            Self::Indeterminate => "Map key comparison is indeterminate",
        }
    }
}
impl std::fmt::Display for LookupRowFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}
impl std::error::Error for LookupRowFailure {}
impl FailureProjection for LookupRowFailure {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::MissingKey => lookup_fact(FailureClass::Data, 377),
            Self::Indeterminate => FailureFact::new(FailureClass::Data, MAP_KEY_INDETERMINATE),
        }
    }
}
fn lookup_fact(class: FailureClass, code: u16) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(code).unwrap()),
    )
}
