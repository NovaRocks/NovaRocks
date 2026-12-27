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

pub(crate) mod build;
pub(crate) mod write;

// A canonical task result can carry every representable feedback domain.
// The BE materializes its own, independently bounded representation.
pub(crate) const RUNTIME_FILTER_TASK_RESULT_BYTES: u64 = 64 * 1024;
// The ordinary join budget covers exact artifacts for the connector's
// full 4,096-value Int32 set (16,820 resident bytes) and small text sets.
// It is enforced against resident data and wire bytes independently.
pub(crate) const JOIN_MEMBERSHIP_ARTIFACT_BYTES: u64 = 64 * 1024;
pub(crate) const RUNTIME_FILTER_ARTIFACT_BYTES: u64 = 4096;
