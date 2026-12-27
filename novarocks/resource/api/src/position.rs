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

//! Passive accounting only. Taking a position never waits for capacity.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

#[derive(Clone, Debug, Default)]
pub struct PositionCount {
    held: Arc<AtomicUsize>,
    aggregate: Option<Arc<AtomicUsize>>,
}

impl PositionCount {
    pub fn per_statement(&self) -> Self {
        Self {
            aggregate: Some(self.held.clone()),
            ..Self::default()
        }
    }

    pub fn get(&self) -> usize {
        self.held.load(Relaxed)
    }

    pub fn acquire(&self) -> CountedPosition {
        // Each position is a distinct live object, bounded by address space.
        self.held.fetch_add(1, Relaxed);
        if let Some(total) = &self.aggregate {
            total.fetch_add(1, Relaxed);
        }
        CountedPosition(self.clone())
    }
}

#[must_use = "retain the counted position until its last use"]
#[derive(Debug)]
pub struct CountedPosition(PositionCount);

impl CountedPosition {
    pub fn belongs_to(&self, count: &PositionCount) -> bool {
        Arc::ptr_eq(&self.0.held, &count.held)
    }
}

impl Drop for CountedPosition {
    fn drop(&mut self) {
        self.0.held.fetch_sub(1, Relaxed);
        if let Some(total) = &self.0.aggregate {
            total.fetch_sub(1, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn positions_move_between_threads_without_recounting() {
        let total = PositionCount::default();
        let first = total.per_statement();
        let second = total.per_statement();
        let positions = [first.acquire(), second.acquire()];
        assert_eq!(total.get(), 2);
        std::thread::scope(|s| {
            s.spawn(move || drop(positions));
        });
        assert_eq!((first.get(), second.get(), total.get()), (0, 0, 0));
    }
}
