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

//! Shared tails let a choice retain the exact remaining work without copying
//! a stack. The arena recycles a frame as soon as its last reference exits.

use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_control::internal;
use novarocks_functions::kernel_input::EvaluationCheckpoints;

use super::{Action, push_observed};

pub(super) type Link = Option<usize>;

#[derive(Clone, Copy)]
enum Entry {
    Live {
        action: Action,
        next: Link,
        references: usize,
    },
    Free {
        next: Link,
    },
}

pub(super) struct Continuations {
    nodes: HostVec<Entry, HostAggregateAllocator>,
    free: Link,
}

impl Continuations {
    pub(super) fn new(allocator: &HostAggregateAllocator) -> Self {
        Self {
            nodes: HostVec::new_in(allocator.clone()),
            free: None,
        }
    }

    pub(super) fn clear(&mut self) {
        self.nodes.clear();
        self.free = None;
    }

    pub(super) fn push(
        &mut self,
        head: &mut Link,
        action: Action,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let node = Entry::Live {
            action,
            next: *head,
            references: 1,
        };
        let index = if let Some(index) = self.free {
            let Entry::Free { next } = self.nodes[index] else {
                return Err(internal("regex continuation free list has a live frame"));
            };
            work.step()?;
            self.free = next;
            self.nodes[index] = node;
            index
        } else {
            let index = self.nodes.len();
            push_observed(&mut self.nodes, node, work)?;
            index
        };
        *head = Some(index);
        Ok(())
    }

    pub(super) fn retain(&mut self, head: Link) -> Result<Link, KernelFailure> {
        if let Some(index) = head {
            let Entry::Live { references, .. } = &mut self.nodes[index] else {
                return Err(internal("regex choice refers to a released continuation"));
            };
            *references = references
                .checked_add(1)
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
        Ok(head)
    }

    pub(super) fn pop(&mut self, head: &mut Link) -> Result<Option<Action>, KernelFailure> {
        let Some(index) = *head else {
            return Ok(None);
        };
        let Entry::Live {
            action,
            next,
            references,
        } = self.nodes[index]
        else {
            return Err(internal("regex search refers to a released continuation"));
        };
        if references == 1 {
            self.recycle(index);
        } else {
            self.retain(next)?;
            self.reduce_reference(index)?;
        }
        *head = next;
        Ok(Some(action))
    }

    pub(super) fn release(
        &mut self,
        head: Link,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let mut cursor = head;
        while let Some(index) = cursor {
            work.step()?;
            match self.nodes[index] {
                Entry::Live {
                    next,
                    references: 1,
                    ..
                } => {
                    self.recycle(index);
                    cursor = next;
                }
                Entry::Live { .. } => {
                    self.reduce_reference(index)?;
                    break;
                }
                Entry::Free { .. } => {
                    return Err(internal("regex released a continuation twice"));
                }
            }
        }
        Ok(())
    }

    fn recycle(&mut self, index: usize) {
        self.nodes[index] = Entry::Free { next: self.free };
        self.free = Some(index);
    }

    fn reduce_reference(&mut self, index: usize) -> Result<(), KernelFailure> {
        let Entry::Live { references, .. } = &mut self.nodes[index] else {
            return Err(internal("regex released a continuation twice"));
        };
        *references -= 1;
        Ok(())
    }
}
