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

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarStateAllocator, ScalarWork, aggregate_vec_with_capacity};
use crate::{EvaluationCheckpoints, KernelFailure};
use allocator_api2::vec::Vec as HostVec;

pub(super) const NONE: usize = usize::MAX;
pub(super) const ZERO_WEIGHT: f64 = 1.0e-5;
pub(super) const MAX_LEVEL: u8 = 64;
const SIGN: u64 = 1 << 63;

#[derive(Clone, Copy)]
pub(super) struct Node {
    pub(super) bits: u64,
    pub(super) weight: f64,
    pub(super) level: u8,
    pub(super) child: [usize; 2],
}

impl Node {
    fn leaf(value: i64, weight: f64) -> Self {
        Self {
            bits: (value as u64) ^ SIGN,
            weight,
            level: 0,
            child: [NONE; 2],
        }
    }

    pub(super) fn upper_bound(self) -> i64 {
        ((self.bits | self.range_mask()) ^ SIGN) as i64
    }

    pub(super) fn lower_bound(self) -> i64 {
        ((self.bits & !self.range_mask()) ^ SIGN) as i64
    }

    fn range_mask(self) -> u64 {
        if self.level == 0 {
            0
        } else {
            u64::MAX >> (MAX_LEVEL - self.level)
        }
    }

    pub(super) fn contains(self, other: Self, side: usize) -> bool {
        other.level < self.level
            && same_prefix(self.bits, other.bits, self.level)
            && branch(other.bits, self.level) == side
    }
}

pub(super) struct Tree {
    pub(super) nodes: HostVec<Node, HostAggregateAllocator>,
    pub(super) root: usize,
    pub(super) weighted_count: f64,
    free: usize,
    free_count: usize,
}

impl Tree {
    pub(super) fn empty(allocator: HostAggregateAllocator) -> Self {
        Self::decoded(HostVec::new_in(allocator), NONE, 0.0)
    }

    pub(super) fn decoded(
        nodes: HostVec<Node, HostAggregateAllocator>,
        root: usize,
        weight: f64,
    ) -> Self {
        Self {
            nodes,
            root,
            weighted_count: weight,
            free: NONE,
            free_count: 0,
        }
    }

    pub(super) fn allocator(&self) -> &HostAggregateAllocator {
        self.nodes.allocator()
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.nodes.capacity() * std::mem::size_of::<Node>() + self.allocator().metadata_bytes()
    }

    pub(super) fn node_count(&self) -> usize {
        self.nodes.len() - self.free_count
    }

    pub(super) fn try_copy(
        &self,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let mut nodes = aggregate_vec_with_capacity(
            self.allocator(),
            self.nodes.len(),
            "copy qdigest nodes for serialization",
            &mut ScalarWork::new(Some(work)),
        )?;
        for &node in &self.nodes {
            work.step()?;
            nodes.push(node);
        }
        Ok(Self {
            nodes,
            root: self.root,
            weighted_count: self.weighted_count,
            free: self.free,
            free_count: self.free_count,
        })
    }

    fn compression_factor(&self, accuracy: f64) -> i32 {
        if self.root == NONE {
            1
        } else {
            ((f64::from(self.nodes[self.root].level) + 1.0) / accuracy) as i32
        }
        .max(1)
    }

    pub(super) fn insert(
        &mut self,
        value: i64,
        weight: f64,
        accuracy: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let leaf = Node::leaf(value, weight);
        let previous_weight = self.weighted_count as i64;
        let mut from = None;
        let mut cursor = self.root;
        loop {
            work.step()?;
            if cursor == NONE {
                let inserted = self.create(leaf, accuracy, work)?;
                self.set_child(from, inserted);
                break;
            }
            let existing = self.nodes[cursor];
            if !same_prefix(leaf.bits, existing.bits, existing.level) {
                let inserted = self.create(leaf, accuracy, work)?;
                let parent = self.join(cursor, inserted, accuracy, work)?;
                self.set_child(from, parent);
                break;
            }
            if existing.level == 0 {
                self.nodes[cursor].weight += weight;
                self.weighted_count += weight;
                break;
            }
            let side = branch(leaf.bits, existing.level);
            from = Some((cursor, side));
            cursor = existing.child[side];
        }
        let factor = i64::from(self.compression_factor(accuracy));
        if previous_weight / factor != (self.weighted_count as i64) / factor {
            self.compress(accuracy, work)?;
        }
        Ok(())
    }

    fn create(
        &mut self,
        node: Node,
        accuracy: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        work.step()?;
        let index = if self.free != NONE {
            let index = self.free;
            self.free = self.nodes[index].child[0];
            self.free_count -= 1;
            self.nodes[index] = node;
            index
        } else {
            let size = self.nodes.len();
            if size == self.nodes.capacity() {
                let growth_limit = (self.compression_factor(accuracy) / 5 + 1) as usize;
                let growth = size.min(growth_limit).max(1);
                let allocator = self.allocator().clone();
                work.flush()?;
                allocator.try_reserve_operation("grow qdigest nodes", || {
                    self.nodes.try_reserve_exact(growth)
                })?;
                work.flush()?;
            }
            self.nodes.push(node);
            size
        };
        self.weighted_count += node.weight;
        Ok(index)
    }

    fn set_child(&mut self, from: Option<(usize, usize)>, child: usize) {
        if let Some((parent, side)) = from {
            self.nodes[parent].child[side] = child;
        } else {
            self.root = child;
        }
    }

    fn join(
        &mut self,
        first: usize,
        second: usize,
        accuracy: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        let bits = self.nodes[first].bits;
        let level = MAX_LEVEL - (bits ^ self.nodes[second].bits).leading_zeros() as u8;
        let mut child = [first, second];
        if branch(bits, level) == 1 {
            child.swap(0, 1);
        }
        self.create(
            Node {
                bits,
                weight: 0.0,
                level,
                child,
            },
            accuracy,
            work,
        )
    }

    pub(super) fn rescale(
        &mut self,
        factor: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.weighted_count /= factor;
        for node in &mut self.nodes {
            work.step()?;
            node.weight /= factor;
        }
        Ok(())
    }

    pub(super) fn merge_from(
        &mut self,
        source: &Self,
        source_factor: f64,
        accuracy: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let mut merge = Merge {
            source,
            source_factor,
            accuracy,
            work,
        };
        self.root = self.merge_at(self.root, source.root, &mut merge)?;
        self.compress(accuracy, merge.work)
    }

    // Every recursive step lowers at least one subtree level and reaches a
    // leaf after at most 65 levels. Wire ingress checks the same invariant.
    fn merge_at(
        &mut self,
        target: usize,
        incoming: usize,
        merge: &mut Merge<'_, '_>,
    ) -> Result<usize, KernelFailure> {
        merge.work.step()?;
        if incoming == NONE {
            return Ok(target);
        }
        if target == NONE {
            return self.copy_at(incoming, merge);
        }
        let original = self.nodes[target];
        let mut source = merge.source.nodes[incoming];
        if !same_prefix(original.bits, source.bits, original.level.max(source.level)) {
            let child = self.copy_at(incoming, merge)?;
            return self.join(target, child, merge.accuracy, merge.work);
        }
        if original.level > source.level {
            let side = branch(source.bits, original.level);
            self.nodes[target].child[side] =
                self.merge_at(original.child[side], incoming, merge)?;
            return Ok(target);
        }
        source.weight /= merge.source_factor;
        if original.level < source.level {
            let side = branch(original.bits, source.level);
            for (current, child) in source.child.iter_mut().enumerate() {
                *child = if current == side {
                    self.merge_at(target, *child, merge)?
                } else {
                    self.copy_at(*child, merge)?
                };
            }
            return self.create(source, merge.accuracy, merge.work);
        }
        self.weighted_count += source.weight;
        self.nodes[target].weight += source.weight;
        for (side, child) in original.child.into_iter().enumerate() {
            self.nodes[target].child[side] = self.merge_at(child, source.child[side], merge)?;
        }
        Ok(target)
    }

    fn copy_at(
        &mut self,
        incoming: usize,
        merge: &mut Merge<'_, '_>,
    ) -> Result<usize, KernelFailure> {
        merge.work.step()?;
        if incoming == NONE {
            return Ok(NONE);
        }
        let mut source = merge.source.nodes[incoming];
        let child = source.child;
        source.child = [NONE; 2];
        source.weight /= merge.source_factor;
        let index = self.create(source, merge.accuracy, merge.work)?;
        for (side, child) in child.into_iter().enumerate() {
            self.nodes[index].child[side] = self.copy_at(child, merge)?;
        }
        Ok(index)
    }

    pub(super) fn compress(
        &mut self,
        accuracy: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let bound = (self.weighted_count / f64::from(self.compression_factor(accuracy))).floor();
        if self.root != NONE {
            self.compress_at(self.root, bound, work)?;
            if self.nodes[self.root].weight < ZERO_WEIGHT {
                self.root = self.remove_if_possible(self.root);
            }
        }
        Ok(())
    }

    fn compress_at(
        &mut self,
        current: usize,
        bound: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        let child = self.nodes[current].child;
        if child == [NONE; 2] {
            return Ok(());
        }
        let mut child_weights = [0.0; 2];
        for (side, child) in child.into_iter().enumerate() {
            if child != NONE {
                self.compress_at(child, bound, work)?;
                child_weights[side] = self.nodes[child].weight;
            }
        }
        let shallow_weight = self.nodes[current].weight + child_weights[0] + child_weights[1];
        for (side, child) in child.into_iter().enumerate() {
            let weight = child_weights[side];
            if child != NONE && (shallow_weight < bound || weight < ZERO_WEIGHT) {
                self.nodes[current].child[side] = self.remove_if_possible(child);
                self.nodes[current].weight += weight;
            }
        }
        Ok(())
    }

    fn remove_if_possible(&mut self, index: usize) -> usize {
        let [left, right] = self.nodes[index].child;
        if left != NONE && right != NONE {
            self.nodes[index].weight = 0.0;
            return index;
        }
        if index == self.nodes.len() - 1 {
            self.nodes.pop();
        } else {
            self.nodes[index].child[0] = self.free;
            self.free = index;
            self.free_count += 1;
        }
        if left == NONE { right } else { left }
    }

    pub(super) fn find_post_order(
        &self,
        reverse: bool,
        work: &mut EvaluationCheckpoints<'_>,
        mut predicate: impl FnMut(Node) -> bool,
    ) -> Result<Option<Node>, KernelFailure> {
        self.find_at(self.root, usize::from(reverse), work, &mut predicate)
    }

    fn find_at(
        &self,
        cursor: usize,
        first: usize,
        work: &mut EvaluationCheckpoints<'_>,
        predicate: &mut impl FnMut(Node) -> bool,
    ) -> Result<Option<Node>, KernelFailure> {
        if cursor == NONE {
            return Ok(None);
        }
        work.step()?;
        let node = self.nodes[cursor];
        for side in [first, 1 - first] {
            if let Some(found) = self.find_at(node.child[side], first, work, predicate)? {
                return Ok(Some(found));
            }
        }
        Ok(predicate(node).then_some(node))
    }
}

struct Merge<'a, 'control> {
    source: &'a Tree,
    source_factor: f64,
    accuracy: f64,
    work: &'a mut EvaluationCheckpoints<'control>,
}

fn same_prefix(left: u64, right: u64, level: u8) -> bool {
    level == MAX_LEVEL || left >> level == right >> level
}

fn branch(bits: u64, level: u8) -> usize {
    ((bits >> (level - 1)) & 1) as usize
}
