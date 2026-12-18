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

//! Frozen coordination policy supplied by the original FE configuration.
//!
//! Transport limits are a value projection of already validated adapter limits;
//! they neither reserve capacity nor grant Worker preparation positions.

mod dispatch;
mod retry;
pub use dispatch::*;
pub use retry::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrozenTransportLimits {
    pub ordinary_request_max_bytes: usize,
    pub ordinary_response_max_bytes: usize,
    pub control_request_max_bytes: usize,
    pub control_response_max_bytes: usize,
    pub ordinary_response_limit_field_bytes: usize,
    pub control_response_limit_field_bytes: usize,
}
