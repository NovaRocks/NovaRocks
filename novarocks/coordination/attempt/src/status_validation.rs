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

use std::fmt;

use novarocks_execution_contract::{
    FinalTaskInfoKey, IdentityMismatch, TaskConvergenceVersion, TaskStatus,
};

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum GoneObservation {
    RetentionEnded,
    TerminalNeverObserved,
}

pub fn classify_gone(held: Option<&TaskStatus>) -> GoneObservation {
    if held.is_some_and(TaskStatus::is_terminal) {
        GoneObservation::RetentionEnded
    } else {
        GoneObservation::TerminalNeverObserved
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FinalInfoDisagreement {
    Identity(IdentityMismatch),
    StopVersion {
        observed: TaskConvergenceVersion,
        carried: TaskConvergenceVersion,
    },
}

impl fmt::Display for FinalInfoDisagreement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(mismatch) => write!(formatter, "final task info {mismatch}"),
            Self::StopVersion { observed, carried } => write!(
                formatter,
                "final task info carries stop version {}, but version {} was observed",
                carried.get(),
                observed.get()
            ),
        }
    }
}

impl std::error::Error for FinalInfoDisagreement {}

/// Only the exact actual-stop address participates in this check.
/// Task lifecycle status continues to be decided by its original stream.
pub fn verify_final_info_key(
    expected: FinalTaskInfoKey,
    carried: FinalTaskInfoKey,
) -> Result<(), FinalInfoDisagreement> {
    expected
        .identity()
        .verify_matches(carried.identity())
        .map_err(FinalInfoDisagreement::Identity)?;
    if carried.stop_version() != expected.stop_version() {
        return Err(FinalInfoDisagreement::StopVersion {
            observed: expected.stop_version(),
            carried: carried.stop_version(),
        });
    }
    Ok(())
}
