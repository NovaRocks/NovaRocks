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

//! Shared real workload and progress substrate for metadata source tests.
use novarocks_workload_control::{
    RootWork, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
};

// This creates the real original substrate and actual result configuration;
// neither the dependency count nor profile geometry is a quota.
pub(crate) fn original_governor() -> (WorkloadControl, RootWork) {
    let count = 8;
    let control = WorkloadControl::try_new_counted(WorkloadConfig {
        query_concurrency_limit: count,
        ..WorkloadConfig::default()
    })
    .unwrap()
    .owner;

    control.mark_ready().unwrap();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    (control, root)
}

/// Quote the real production source body through its owning module.
pub(crate) fn body_metadata_bytes() -> u64 {
    super::MetadataIoAdmission::body_metadata_bytes().unwrap()
}
