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

//! What one server process reports about itself on request.

use std::{sync::Arc, time::Duration};

/// One reading of a process and its machine. An unknown value stays unknown.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NodeReading {
    pub processors: u32,
    pub uptime: Duration,
    /// Average share of the processors since the previous reading, 0 to 1.
    pub process_cpu_load: Option<f64>,
    /// The same share for everything on the machine.
    pub system_cpu_load: Option<f64>,
    /// The configured bound of the whole process.
    pub memory_limit_bytes: u64,
    /// Resident bytes held by the allocator.
    pub allocator_bytes: Option<u64>,
    /// Resident bytes outside the allocator.
    pub other_resident_bytes: Option<u64>,
}

pub type NodeReader = Arc<dyn Fn() -> NodeReading + Send + Sync>;
