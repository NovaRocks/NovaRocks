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

//! Live children in original registration order. Walking borrows only
//! one strong reference across each notification.
use super::{Arc, Cancellation, ChildLink, Weak, WorkId};

#[derive(Default)]
pub(super) struct Children(pub(super) Vec<ChildLink>);
impl Children {
    pub(super) fn next_after(&self, after: Option<WorkId>) -> Option<Arc<Cancellation>> {
        let index = after.map_or(0, |sequence| {
            self.0.partition_point(|link| link.sequence <= sequence)
        });
        self.0[index..].iter().find_map(|link| link.child.upgrade())
    }
    pub(super) fn detach_exact(&mut self, sequence: WorkId, child: &Weak<Cancellation>) {
        if let Ok(index) = self.0.binary_search_by_key(&sequence, |link| link.sequence)
            && Weak::ptr_eq(&self.0[index].child, child)
        {
            self.0.remove(index);
        }
    }
}
