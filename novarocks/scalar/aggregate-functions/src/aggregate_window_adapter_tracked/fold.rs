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
//! Owned, checked window partitions for variable-width aggregate results.

use super::*;

/// A frame receives only logical inputs after ordering and tuple DISTINCT.
/// Each emitted Arrow array must be independent of the temporary frame states.
pub(crate) trait FrameFold: PreparedAggregateKernel {
    type Frame: Send + 'static;
    type Prefix: Send;
    fn prefix_bytes(&self, _: &Self::Prefix) -> usize {
        0
    }
    /// Leave a running state in prefix to request only appended rows next time.
    /// The returned frame must own an independent snapshot.
    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        allocator: &HostAggregateAllocator,
        host: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure>;
    /// Keep the layout pass's results when evaluation can observe external state.
    fn save_frames(&self) -> bool {
        false
    }
    /// Some folds compact their live state on output. Even an identical
    /// frame can then have a new result on the next call.
    fn repeat_output(&self) -> bool {
        false
    }
    fn saved_bytes(&self, _: &Self::Frame) -> usize {
        0
    }
    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure>;
}
pub(crate) fn prepare_fold<K: FrameFold>(
    kernel: Arc<K>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    kernel.prepare_tracked(contract, control)
}
impl FrameRows<'_> {
    fn fold<K: FrameFold>(
        &mut self,
        frame: WindowFrameRows,
        kernel: &K,
        host: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<K::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<K::Frame, KernelFailure> {
        // fill preserves exactly the retained positions (including DISTINCT)
        // only when it can append in the original encounter order.
        let retained = self.fill(frame, work)?;
        if retained == 0 {
            *prefix = None;
        }
        let start = if prefix.is_some() { retained } else { 0 };
        kernel.frame(
            self.logical,
            &self.state.rows[start..],
            self.allocator,
            host,
            prefix,
            work,
        )
    }
}

impl<K: FrameFold> Strategy for Arc<K> {
    type Saved = K::Frame;
    type Prefix = K::Prefix;
    fn prefix_bytes(&self, state: &K::Prefix) -> usize {
        self.as_ref().prefix_bytes(state)
    }
    fn contract(&self) -> &Arc<AggregateCallContract> {
        self.as_ref().contract()
    }
    fn check(
        p: &mut TrackedWindowPartition<Self>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut state = FrameScratch::new(&p.allocator)?;
        let mut rows = FrameRows::new(
            &p.prepared,
            &p.logical,
            &p.order,
            &p.allocator,
            &mut state,
            None,
            work,
        )?;
        let kernel = &p.prepared.owner;
        // Callbacks and time-dependent results can depend on invocation state. The layout pass
        // evaluates each frame once and emission reads that same state.
        let save = kernel.save_frames()
            || kernel.contract().logical_argument_types().len()
                != kernel.contract().call().logical_argument_count();
        let mut extents = scratch(p.prepared.offsets, &p.allocator)?;
        extents.resize(p.prepared.offsets, 0usize);
        let mut prefix = None;
        for &frame in &p.frames {
            work.step()?;
            if kernel.repeat_output() || !rows.state.can_reuse(frame) {
                let aggregate = rows.fold(frame, kernel.as_ref(), &p.host, &mut prefix, work)?;
                let array = kernel.output(std::iter::once(&aggregate), &p.host, work)?;
                if save {
                    p.saved
                        .try_reserve(1)
                        .map_err(|_| p.allocator.take_failure())?;
                    p.saved_bytes = p
                        .saved_bytes
                        .checked_add(kernel.saved_bytes(&aggregate))
                        .ok_or(KernelFailure::ResourceExhausted)?;
                    p.saved.push(aggregate);
                }
                extents.fill(0);
                work.flush()?;
                visit_indexed_value_offsets(
                    array.as_ref(),
                    0,
                    0,
                    &mut |index, bytes| {
                        let slot = extents
                            .get_mut(index)
                            .ok_or_else(|| internal("aggregate frame result offsets changed"))?;
                        *slot = slot
                            .checked_add(bytes)
                            .ok_or(KernelFailure::ResourceExhausted)?;
                        Ok(())
                    },
                    control,
                )?;
            }
            if save {
                p.checked.push(Some(p.saved.len() - 1));
            }
            for &bytes in &extents {
                work.step()?;
                p.geometry.push(bytes);
            }
        }
        Ok(())
    }
    fn emit(
        p: &mut TrackedWindowPartition<Self>,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        if !p.saved.is_empty() {
            return p.prepared.owner.output(
                (0..selection.len()).map(|i| {
                    &p.saved
                        [p.checked[selection.row(i).expect("selected row")].expect("saved frame")]
                }),
                &p.host,
                work,
            );
        }
        let mut rows = FrameRows::new(
            &p.prepared,
            &p.logical,
            &p.order,
            &p.allocator,
            &mut p.emission,
            None,
            work,
        )?;
        let kernel = &p.prepared.owner;
        let mut states = scratch(selection.len(), &p.allocator)?;
        let mut indices = scratch(selection.len(), &p.allocator)?;
        for i in selection.iter() {
            work.step()?;
            let frame = p.frames[i];
            if states.is_empty() || kernel.repeat_output() || !rows.state.can_reuse(frame) {
                states.push(rows.fold(frame, kernel.as_ref(), &p.host, &mut p.prefix, work)?);
            }
            indices.push(states.len() - 1);
        }
        kernel.output(indices.iter().map(|&i| &states[i]), &p.host, work)
    }
}
