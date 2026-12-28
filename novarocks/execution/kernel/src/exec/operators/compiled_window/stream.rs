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

//! Ordered positions, peer closure and a single parked partition boundary.
//! Only observed row counts are stored. Large lookaheads do not reserve space.

use super::{Boundary, Chunk, WindowRowRange, history::RowStore};
use novarocks_functions::WindowClass;
use std::collections::VecDeque;

#[derive(Default, Clone, Copy)]
pub(super) struct Wait {
    following: u64,
    peers: bool,
    partition: bool,
}

impl Wait {
    pub fn include(&mut self, class: WindowClass) {
        match class {
            WindowClass::Row { following } => self.following = self.following.max(following),
            WindowClass::Peer => self.peers = true,
            WindowClass::Partition => self.partition = true,
        }
    }
}

#[derive(Default)]
pub(super) struct Partition {
    pub store: RowStore,
    peers: VecDeque<WindowRowRange>,
    first_group: usize,
    pub closed: bool,
}

impl Partition {
    pub fn append(&mut self, batch: usize, offset: usize, chunk: &Chunk, boundary: Boundary) {
        let position = self.store.len();
        self.store.append(batch, offset, chunk);
        match boundary {
            Boundary::Partition | Boundary::Peer => self.peers.push_back(WindowRowRange {
                start: position,
                end: position + 1,
            }),
            Boundary::Same => self.peers.back_mut().expect("open peer group").end += 1,
        }
    }

    pub fn group(&self, id: usize) -> Option<WindowRowRange> {
        self.peers.get(id.checked_sub(self.first_group)?).copied()
    }

    pub fn peer(&self, position: usize) -> (usize, WindowRowRange) {
        let index = self.peers.partition_point(|peer| peer.end <= position);
        (self.first_group + index, self.peers[index])
    }

    pub fn ready(&self, position: usize, wait: Wait) -> bool {
        let rows = self.store.len();
        if position >= rows {
            return false;
        }
        if self.closed {
            return true;
        }
        !wait.partition
            && wait.following < (rows - position) as u64
            && (!wait.peers || self.peer(position).1.end < rows)
    }

    pub fn retire_peers(&mut self, through: usize, wait: Wait) {
        if !wait.partition {
            // Keep the last group even after output reaches its current end.
            // The next input batch may extend it.
            while self.peers.len() > 1 && self.peers[0].end <= through {
                self.peers.pop_front();
                self.first_group += 1;
            }
        }
    }
}

/// The row which closes a partition is already charged and compared. Its
/// payload remains on the current incoming chunk until the old tail drains.
pub(super) struct Arrival {
    pub batch: usize,
    pub chunk: Chunk,
    pub next: usize,
    pub parked: bool,
}

impl Arrival {
    pub fn new(batch: usize, chunk: Chunk) -> Self {
        Self {
            batch,
            chunk,
            next: 0,
            parked: false,
        }
    }

    pub fn visit(&mut self, partition: &mut Partition, boundary: Boundary) {
        if boundary == Boundary::Partition && partition.store.len() != 0 {
            partition.closed = true;
            self.parked = true;
            return;
        }
        partition.append(self.batch, self.next, &self.chunk, boundary);
        self.next += 1;
    }

    pub fn resume(&mut self, partition: &mut Partition) {
        debug_assert!(self.parked);
        debug_assert_eq!(partition.store.len(), 0);
        self.parked = false;
        self.visit(partition, Boundary::Partition);
    }

    pub fn exhausted(&self) -> bool {
        self.next == self.chunk.len()
    }
}
