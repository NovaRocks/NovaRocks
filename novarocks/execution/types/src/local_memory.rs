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

//! Stable BE-to-FE memory-limit details. Display numbers belong to Query
//! Application. The bounded Task failure carrier keeps original stage IDs.

use std::fmt::Write;

use crate::{
    StageId,
    failure::{
        FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope, memory_reason,
    },
    status::SafeDetail,
};

const PREFIX: &str = "local-memory-consumers-v1;";
const MAX_CONSUMERS: usize = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalMemoryConsumer<'a> {
    Stage(StageId),
    Named(&'a str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalMemoryConsumerBytes<'a> {
    pub consumer: LocalMemoryConsumer<'a>,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemoryLimitFacts {
    pub limit_bytes: u64,
    pub resident_after_purge_bytes: u64,
}

impl ProcessMemoryLimitFacts {
    pub fn from_failure(failure: FailureFact, detail: &str) -> Option<Self> {
        if failure.reason() != memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
            || failure.class() != FailureClass::Resource
            || detail.starts_with(PREFIX)
        {
            return None;
        }
        let ResourceFacts {
            constraint_scope: Some(ResourceScope::Process),
            dimension: ResourceDimension::Bytes,
            limit: Some(limit_bytes),
            live: Some(resident_after_purge_bytes),
            request_scope: None,
            requested: None,
            required_growth: None,
            committed: None,
        } = failure.resource()?
        else {
            return None;
        };
        (resident_after_purge_bytes >= limit_bytes).then_some(Self {
            limit_bytes,
            resident_after_purge_bytes,
        })
    }
}

/// Query-scoped growth or allocation failure. A process failure has no delta.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalMemoryLimitFacts {
    pub limit_bytes: u64,
    pub allocated_bytes: i64,
    pub delta_bytes: u64,
}

impl LocalMemoryLimitFacts {
    pub fn from_failure(failure: FailureFact, detail: &str) -> Option<Self> {
        if failure.reason() != memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
            || failure.class() != FailureClass::Resource
        {
            return None;
        }
        let resource = failure.resource()?;
        if resource.constraint_scope != Some(ResourceScope::Query)
            || resource.dimension != ResourceDimension::Bytes
            || resource.live.is_some()
        {
            return None;
        }
        let reported_signed = LocalMemoryConsumers::parts(detail)?.0;
        let target = resource.requested?;
        let delta = match (resource.request_scope, resource.required_growth) {
            (Some(ResourceScope::Request), Some(growth)) if growth <= target => growth,
            (None | Some(ResourceScope::Request), None) => target,
            _ => return None,
        };
        let facts = Self {
            limit_bytes: resource.limit?,
            allocated_bytes: match (resource.committed, reported_signed) {
                (Some(value), None) => i64::try_from(value).ok()?,
                (None, Some(value)) => value,
                _ => return None,
            },
            delta_bytes: delta,
        };
        (facts.delta_bytes != 0
            && (i128::from(facts.allocated_bytes) + i128::from(facts.delta_bytes)
                > i128::from(facts.limit_bytes)
                || resource.request_scope == Some(ResourceScope::Request)
                    && target > facts.limit_bytes))
            .then_some(facts)
    }
}

pub struct LocalMemoryConsumers;

impl LocalMemoryConsumers {
    pub fn encode(consumers: &[LocalMemoryConsumerBytes<'_>]) -> Option<SafeDetail> {
        Self::encode_with_allocated(consumers, 0)
    }

    pub fn encode_with_allocated(
        consumers: &[LocalMemoryConsumerBytes<'_>],
        allocated: i64,
    ) -> Option<SafeDetail> {
        if consumers.len() > MAX_CONSUMERS {
            return None;
        }
        let mut out = String::from(PREFIX);
        if allocated < 0 {
            write!(&mut out, "{allocated};").ok()?;
        }
        for entry in consumers {
            match entry.consumer {
                LocalMemoryConsumer::Stage(stage) => {
                    write!(&mut out, "s{stage}:{};", entry.bytes).ok()?;
                }
                LocalMemoryConsumer::Named(name) => {
                    write!(&mut out, "n{}:{name}{};", name.len(), entry.bytes).ok()?;
                }
            }
        }
        SafeDetail::new(out).ok()
    }

    fn parts(detail: &str) -> Option<(Option<i64>, &str)> {
        let remaining = detail.strip_prefix(PREFIX)?;
        if remaining.starts_with('-') {
            let (allocated, remaining) = remaining.split_once(';')?;
            let allocated: i64 = allocated.parse().ok()?;
            return (allocated < 0).then_some((Some(allocated), remaining));
        }
        Some((None, remaining))
    }

    pub fn decode(detail: &str) -> Option<Vec<LocalMemoryConsumerBytes<'_>>> {
        let (_, mut remaining) = Self::parts(detail)?;
        let mut consumers = Vec::new();
        while !remaining.is_empty() {
            if consumers.len() == MAX_CONSUMERS {
                return None;
            }
            let (tag, entry) = remaining.split_at_checked(1)?;
            let (key, value) = entry.split_once(':')?;
            let (consumer, value) = match tag {
                "s" => (
                    LocalMemoryConsumer::Stage(StageId::new(key.parse().ok()?).ok()?),
                    value,
                ),
                "n" => {
                    let (name, value) = value.split_at_checked(key.parse().ok()?)?;
                    (LocalMemoryConsumer::Named(name), value)
                }
                _ => return None,
            };
            let (bytes, next) = value.split_once(';')?;
            consumers.push(LocalMemoryConsumerBytes {
                consumer,
                bytes: bytes.parse().ok()?,
            });
            remaining = next;
        }
        Some(consumers)
    }
}

#[cfg(test)]
mod tests;
