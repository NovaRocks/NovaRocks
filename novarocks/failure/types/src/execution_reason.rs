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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Execution-owned reasons shared with their neutral assertion consumers.

use crate::{FailureReason, domain};
use std::num::NonZeroU16;

pub const ASSERT_ROWS_DUPLICATE_KEY: FailureReason =
    FailureReason::new(domain::EXECUTION, NonZeroU16::new(317).unwrap());

pub const RECURSION_DEPTH_EXCEEDED: FailureReason =
    FailureReason::new(domain::EXECUTION, NonZeroU16::new(677).unwrap());

pub const SUBQUERY_MULTIPLE_ROWS: FailureReason =
    FailureReason::new(domain::EXECUTION, NonZeroU16::new(676).unwrap());

pub const DRIVER_DEADLINE_EXCEEDED: FailureReason =
    FailureReason::new(domain::EXECUTION, NonZeroU16::new(139).unwrap());
