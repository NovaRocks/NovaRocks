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

//! Exercise the codec's callbacks against real Work reservations and refusals.

use novarocks_workload_control::{
    Reservation, ResourceClass, ResourceConfig, WorkError, WorkloadConfig, WorkloadControl,
};

mod binding;
mod constant;
mod types;

fn owner(total_bytes: u64) -> WorkloadControl {
    let owner = WorkloadControl::try_new(
        WorkloadConfig::default(),
        ResourceConfig {
            total_bytes,
            control_bytes: 1024,
            per_scope_bytes: total_bytes - 1024,
        },
    )
    .unwrap();
    owner.mark_ready().unwrap();
    owner
}

fn stock(
    held: &mut Option<Reservation>,
    authority: &novarocks_workload_control::LocalResourceAuthority,
    scope: &novarocks_workload_control::WorkScope,
    bytes: usize,
) -> Result<(), WorkError> {
    let bytes = u64::try_from(bytes).unwrap();
    match held {
        Some(current) if bytes > current.remaining_bytes() => {
            current.grow(bytes - current.remaining_bytes())
        }
        Some(_) => Ok(()),
        None if bytes > 0 => {
            *held = Some(authority.reserve(scope, bytes, ResourceClass::Data)?);
            Ok(())
        }
        None => Ok(()),
    }
}
