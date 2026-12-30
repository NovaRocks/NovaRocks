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

//! Complete, process-bound Worker memory reports on the Control lane.

use std::{collections::BTreeMap, num::NonZeroUsize};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::QueryId;
use novarocks_proto::{common, novarocks as wire};
use prost::Message;

use crate::membership::{WorkerProcessId as WireProcessId, required_process_id};
use crate::{FieldPath, ProtocolError, ProtocolErrorKind, duplicate, missing, out_of_range};

const REQUEST: &str = "get_memory_info_request";
const RESPONSE: &str = "get_memory_info_response";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryInfoRequest {
    process_id: WorkerProcessId,
    maximum_response_bytes: NonZeroUsize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryInfo {
    pub process_id: WorkerProcessId,
    pub capacity_bytes: u64,
    pub accounted_bytes: i64,
    pub residual_bytes: i64,
    pub balances: BTreeMap<QueryId, i64>,
}

impl MemoryInfoRequest {
    pub const fn new(process_id: WorkerProcessId, maximum_response_bytes: NonZeroUsize) -> Self {
        Self {
            process_id,
            maximum_response_bytes,
        }
    }

    pub fn to_proto(self) -> wire::GetMemoryInfoRequest {
        wire::GetMemoryInfoRequest {
            expected_process_id: Some(
                WireProcessId::from_domain(self.process_id)
                    .as_proto()
                    .clone(),
            ),
            maximum_response_bytes: self.maximum_response_bytes.get() as u64,
        }
    }

    /// The worker checks its identity and the negotiated ceiling before reading the pool.
    pub fn parse_for_worker(
        raw: wire::GetMemoryInfoRequest,
        process_id: WorkerProcessId,
        local_response_limit: usize,
    ) -> Result<Self, ProtocolError> {
        let path = FieldPath::root(REQUEST);
        check_process(
            &raw.expected_process_id,
            process_id,
            path.field("expected_process_id"),
        )?;
        let limit = raw.maximum_response_bytes.min(local_response_limit as u64);
        let limit = NonZeroUsize::new(limit as usize).ok_or_else(|| {
            out_of_range(
                path.field("maximum_response_bytes"),
                "response limit must be positive",
            )
        })?;
        Ok(Self::new(process_id, limit))
    }

    pub fn respond(
        self,
        capacity_bytes: u64,
        accounted_bytes: i64,
        residual_bytes: i64,
        balances: impl IntoIterator<Item = (QueryId, i64)>,
    ) -> Result<wire::GetMemoryInfoResponse, ProtocolError> {
        let response = wire::GetMemoryInfoResponse {
            process_id: Some(
                WireProcessId::from_domain(self.process_id)
                    .as_proto()
                    .clone(),
            ),
            capacity_bytes: Some(capacity_bytes),
            accounted_bytes: Some(accounted_bytes),
            residual_bytes: Some(residual_bytes),
            balances: balances
                .into_iter()
                .map(|(id, bytes)| wire::QueryMemoryBalance {
                    query_id: Some(common::UniqueId {
                        hi: id.high(),
                        lo: id.low(),
                    }),
                    accounted_bytes: Some(bytes),
                })
                .collect(),
        };
        self.check_size(&response)?;
        Ok(response)
    }

    fn check_size(self, response: &wire::GetMemoryInfoResponse) -> Result<(), ProtocolError> {
        let actual = response.encoded_len();
        let allowed = self.maximum_response_bytes;
        if actual > allowed.get() {
            return Err(ProtocolError::new(
                FieldPath::root(RESPONSE),
                ProtocolErrorKind::Capacity,
                format!(
                    "complete worker memory report requires {actual} bytes, allowed {allowed} bytes"
                ),
            ));
        }
        Ok(())
    }

    pub fn decode(self, raw: wire::GetMemoryInfoResponse) -> Result<MemoryInfo, ProtocolError> {
        let path = FieldPath::root(RESPONSE);
        check_process(&raw.process_id, self.process_id, path.field("process_id"))?;
        self.check_size(&raw)?;
        let absent = |name| missing(path.field(name), "worker memory reading is required");
        let mut balances = BTreeMap::new();
        for (index, balance) in raw.balances.into_iter().enumerate() {
            let at = || path.field("balances").index(index);
            let id = balance
                .query_id
                .ok_or_else(|| missing(at().field("query_id"), "query id is required"))?;
            let bytes = balance.accounted_bytes.ok_or_else(|| {
                missing(at().field("accounted_bytes"), "query balance is required")
            })?;
            if balances.insert(QueryId::new(id.hi, id.lo), bytes).is_some() {
                return Err(duplicate(at().field("query_id"), "duplicate query balance"));
            }
        }
        Ok(MemoryInfo {
            process_id: self.process_id,
            capacity_bytes: raw.capacity_bytes.ok_or_else(|| absent("capacity_bytes"))?,
            accounted_bytes: raw
                .accounted_bytes
                .ok_or_else(|| absent("accounted_bytes"))?,
            residual_bytes: raw.residual_bytes.ok_or_else(|| absent("residual_bytes"))?,
            balances,
        })
    }
}

pub(crate) fn check_process(
    raw: &Option<wire::WorkerProcessId>,
    expected: WorkerProcessId,
    path: FieldPath,
) -> Result<(), ProtocolError> {
    if required_process_id(raw, path.clone())? != expected {
        return Err(ProtocolError::new(
            path,
            ProtocolErrorKind::Conflict,
            "the message names a different Worker process",
        ));
    }
    Ok(())
}
