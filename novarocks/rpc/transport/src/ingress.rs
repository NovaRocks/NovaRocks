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

//! A refusal describes this call only. The original sender owns replay.

use tonic::{Code, Status, metadata::MetadataValue};

const HEADER: &str = "x-novarocks-ingress-rejection";

/// The listener established that no business operation was dispatched.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IngressRejection {
    BodyLimit,
    RequestPreflight,
    WaitingCapacity,
    DataJobsFull,
    HandoffBlocked,
}

impl IngressRejection {
    pub fn status(self, detail: impl Into<String>) -> Status {
        let value = match self {
            Self::BodyLimit => "body_limit",
            Self::RequestPreflight => "request_preflight",
            Self::WaitingCapacity => "waiting_capacity",
            Self::DataJobsFull => "data_jobs_full",
            Self::HandoffBlocked => "handoff_blocked",
        };
        let mut status = Status::resource_exhausted(detail);
        status
            .metadata_mut()
            .insert(HEADER, MetadataValue::from_static(value));
        status
    }

    /// A local reply error, ambiguous metadata or a different status code
    /// cannot certify a refusal. Never infer the stage from the message.
    pub fn from_status(status: &Status) -> Option<Self> {
        if status.code() != Code::ResourceExhausted
            || crate::rpc_codec::is_operation_reply_preflight_failure(status)
        {
            return None;
        }
        let values = status.metadata().get_all(HEADER);
        let mut values = values.iter();
        let value = values.next()?.to_str().ok()?;
        if values.next().is_some() {
            return None;
        }
        match value {
            "body_limit" => Some(Self::BodyLimit),
            "request_preflight" => Some(Self::RequestPreflight),
            "waiting_capacity" => Some(Self::WaitingCapacity),
            "data_jobs_full" => Some(Self::DataJobsFull),
            "handoff_blocked" => Some(Self::HandoffBlocked),
            _ => None,
        }
    }

    pub const fn is_busy(self) -> bool {
        matches!(
            self,
            Self::WaitingCapacity | Self::DataJobsFull | Self::HandoffBlocked
        )
    }
}
