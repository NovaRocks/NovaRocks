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

//! Runtime split-assignment values owned by the coordinator.
//!
//! The connector owns everything inside a split variant. Nothing here
//! interprets connector-specific data, so the coordinator never links a connector
//! crate.

mod handle;
mod scheduling;
mod update;

pub(crate) use handle::MeasuredSplit;
pub(crate) use scheduling::{PlanNodeAssignmentState, SplitAssignmentError};
pub(crate) use update::SplitUpdateSource;
