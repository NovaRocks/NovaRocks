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

//! The original little-endian Airlift QDigest v0, with a left-to-right
//! post-order node stream. The flags supply the shape without raw pointers.

use super::invalid_qdigest;
use super::tree::{MAX_LEVEL, NONE, Node, Tree};
use super::{PublicQDigest, PublicQDigestBytes};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarWork, aggregate_vec_with_capacity};
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
};
use std::sync::Arc;

const FORMAT: u8 = 0;
const HEADER_BYTES: usize = 45;
const NODE_BYTES: usize = 17;
const LEFT: u8 = 1;
const RIGHT: u8 = 2;

impl PublicQDigest {
    pub fn from_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let mut remaining = bytes;
        let [version] = take(&mut remaining)?;
        if version != FORMAT {
            return Err(invalid_qdigest("Invalid format"));
        }
        let max_error = f64::from_le_bytes(take(&mut remaining)?);
        let alpha = f64::from_le_bytes(take(&mut remaining)?);
        let landmark = i64::from_le_bytes(take(&mut remaining)?);
        let min = i64::from_le_bytes(take(&mut remaining)?);
        let max = i64::from_le_bytes(take(&mut remaining)?);
        let count = usize::try_from(i32::from_le_bytes(take(&mut remaining)?))
            .map_err(|_| invalid_qdigest("Negative node count in deserialized qdigest"))?;
        if !(0.0..=1.0).contains(&max_error) {
            return Err(invalid_qdigest("maxError must be in range [0, 1]"));
        }
        if alpha != 0.0 && !(alpha > 0.0 && alpha < 1.0) {
            return Err(invalid_qdigest("alpha must be in range (0, 1)"));
        }
        let height = u32::from(MAX_LEVEL) - (min ^ max).leading_zeros() + 1;
        if height < u32::from(MAX_LEVEL) && (count as u64) >= (1u64 << height) {
            return Err(invalid_qdigest(
                "Too many nodes in deserialized tree. Possible corruption",
            ));
        }
        let extent = count.checked_mul(NODE_BYTES).ok_or_else(malformed)?;
        let payload = remaining.get(..extent).ok_or_else(malformed)?;
        if count > 0 && min > max {
            return Err(invalid_qdigest(
                "Invalid minimum and maximum in deserialized qdigest",
            ));
        }
        let allocator = HostAggregateAllocator::try_new(host)?;
        let mut nodes = aggregate_vec_with_capacity(
            &allocator,
            count,
            "decode qdigest nodes",
            &mut ScalarWork::new(Some(&mut work)),
        )?;
        // For a valid path the level decreases strictly from 64 to 0.
        // Keep the bounded post-order stack under the same allocator.
        let depth = count.min(usize::from(MAX_LEVEL) + 1);
        let mut stack = aggregate_vec_with_capacity(
            &allocator,
            depth,
            "decode qdigest tree stack",
            &mut ScalarWork::new(Some(&mut work)),
        )?;
        let mut weighted_count = 0.0;
        for node_bytes in payload.as_chunks::<NODE_BYTES>().0 {
            let mut entry = node_bytes.as_slice();
            work.step()?;
            let [structure] = take(&mut entry)?;
            let flags = structure & (LEFT | RIGHT);
            let weight = f64::from_le_bytes(take(&mut entry)?);
            if !weight.is_finite() || weight < 0.0 {
                return Err(malformed());
            }
            weighted_count += weight;
            if !weighted_count.is_finite() {
                return Err(malformed());
            }
            let bits = u64::from_le_bytes(take(&mut entry)?);
            let mut node = Node {
                bits,
                weight,
                level: (structure >> 2) + u8::from(flags != 0),
                child: [NONE; 2],
            };
            for (side, flag) in [(1, RIGHT), (0, LEFT)] {
                if flags & flag != 0 {
                    let index = stack.pop().ok_or_else(malformed)?;
                    if !node.contains(nodes[index], side) {
                        return Err(malformed());
                    }
                    node.child[side] = index;
                }
            }
            if stack.len() == depth {
                return Err(malformed());
            }
            stack.push(nodes.len());
            nodes.push(node);
        }
        if stack.len() != usize::from(count != 0) {
            return Err(invalid_qdigest(
                "Tree is corrupted. Expected a single root node",
            ));
        }
        let root = stack.pop().unwrap_or(NONE);
        work.finish()?;
        Ok(Self {
            max_error,
            alpha: if alpha == 0.0 { 0.0 } else { alpha },
            landmark: if alpha == 0.0 { 0 } else { landmark },
            min,
            max,
            tree: Tree::decoded(nodes, root, weighted_count),
        })
    }

    pub fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicQDigestBytes, KernelFailure> {
        self.serialize_in(self.tree.allocator(), control)
    }

    /// Saved frames can outlive their prefix state. Allocate the published
    /// bytes under the partition owner, independent of the working tree.
    pub fn serialize_in(
        &self,
        allocator: &HostAggregateAllocator,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicQDigestBytes, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        // Serialization compresses in Airlift. Freeze that same output on an
        // independently held snapshot so a published frame cannot mutate a
        // continued window prefix.
        let mut tree = self.tree.try_copy(&mut work)?;
        tree.compress(self.max_error, &mut work)?;
        let node_count =
            i32::try_from(tree.node_count()).map_err(|_| KernelFailure::ResourceExhausted)?;
        let bytes = tree
            .node_count()
            .checked_mul(NODE_BYTES)
            .and_then(|size| size.checked_add(HEADER_BYTES))
            .filter(|&size| size <= i32::MAX as usize)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mut output = aggregate_vec_with_capacity(
            allocator,
            bytes,
            "serialize qdigest",
            &mut ScalarWork::new(Some(&mut work)),
        )?;
        output.push(FORMAT);
        output.extend_from_slice(&self.max_error.to_le_bytes());
        output.extend_from_slice(&self.alpha.to_le_bytes());
        output.extend_from_slice(&self.landmark.to_le_bytes());
        output.extend_from_slice(&self.min.to_le_bytes());
        output.extend_from_slice(&self.max.to_le_bytes());
        output.extend_from_slice(&node_count.to_le_bytes());
        tree.find_post_order(false, &mut work, |node| {
            let mut structure = node.level.saturating_sub(1) << 2;
            if node.child[0] != NONE {
                structure |= LEFT;
            }
            if node.child[1] != NONE {
                structure |= RIGHT;
            }
            output.push(structure);
            output.extend_from_slice(&node.weight.to_le_bytes());
            output.extend_from_slice(&node.bits.to_le_bytes());
            false
        })?;
        work.finish()?;
        Ok(output)
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], KernelFailure> {
    let (value, rest) = input.split_first_chunk().ok_or_else(malformed)?;
    *input = rest;
    Ok(*value)
}

fn malformed() -> KernelFailure {
    invalid_qdigest("Invalid qdigest binary payload")
}
