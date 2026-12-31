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

use super::*;
use crate::exec::operators::{
    ExchangeOperatorFactory,
    compiled_multicast::{CompiledMulticastFactory, RetainedMulticast},
};
use crate::exec::pipeline::{
    builder::IndependentSinkPipeline,
    driver_step::DriverStep,
    input::PreparedInput,
    operator::InputEncodingPolicy,
    shape::{SinkKernel, SinkStep, Transform},
    step::NextStep,
};
use crate::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution_types::task_execution::domain::ExchangeEdgeId;
use std::{
    num::NonZeroUsize,
    sync::{Mutex, Weak},
};

#[derive(Default)]
struct Observations {
    sources: Mutex<Vec<(usize, i32)>>,
    roots: Mutex<Vec<i32>>,
    appends: Mutex<Vec<i32>>,
    retained: Mutex<Weak<RetainedMulticast>>,
    sends: Mutex<Vec<(usize, i32)>>,
    dropped: AtomicUsize,
    activated: AtomicUsize,
    rows: [Mutex<Vec<i32>>; 3],
    ended: Mutex<Vec<(usize, i32)>>,
    refusal: Option<ExecutionFailure>,
    /// Taken to this many bytes when the last driver prepares its sink.
    late_growth: Mutex<Option<(novarocks_memory::MemoryGrowth, u64)>>,
}

enum Site {
    Source(usize),
    Root,
    Append,
}

struct Record {
    site: Site,
    inner: Box<dyn OperatorFactory>,
    observed: Arc<Observations>,
}

impl OperatorFactory for Record {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn is_source(&self) -> bool {
        self.inner.is_source()
    }
    fn counts_task_input(&self) -> bool {
        self.inner.counts_task_input()
    }
    fn is_sink(&self) -> bool {
        self.inner.is_sink()
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        self.inner.bind_pipeline_dop(dop)
    }
    fn create(&self, dop: i32, lane: i32) -> Box<dyn Operator> {
        assert_eq!(dop, 2);
        match self.site {
            Site::Source(line) => self.observed.sources.lock().unwrap().push((line, lane)),
            Site::Root => self.observed.roots.lock().unwrap().push(lane),
            Site::Append => self.observed.appends.lock().unwrap().push(lane),
        }
        self.inner.create(dop, lane)
    }
}

struct Destination(usize, Arc<Observations>);
impl OperatorFactory for Destination {
    fn name(&self) -> &str {
        "BranchDestination"
    }
    fn is_sink(&self) -> bool {
        true
    }
    fn create(&self, dop: i32, lane: i32) -> Box<dyn Operator> {
        assert_eq!(dop, 2);
        let id = (self.0, lane);
        self.1.sends.lock().unwrap().push(id);
        Box::new(Transform::hydrating(SendProbe(id, self.1.clone())))
    }
}

struct SendProbe((usize, i32), Arc<Observations>);
impl Drop for SendProbe {
    fn drop(&mut self) {
        self.1.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
impl OperatorLifecycle for SendProbe {
    fn name(&self) -> &str {
        "BranchSend"
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(error) = &self.1.refusal
            && self.1.sources.lock().unwrap().len() == 7
        {
            return Err(error.clone());
        }
        if self.1.sources.lock().unwrap().len() == 8
            && let Some((growth, bytes)) = self.1.late_growth.lock().unwrap().as_mut()
        {
            growth.set_bytes(*bytes).unwrap();
        }
        Ok(())
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        self.1.activated.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
impl InputEncodingPolicy for SendProbe {}
impl SinkKernel for SendProbe {
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_chunk();
        assert_eq!(chunk.columns().len(), 1);
        let values = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let (branch, _) = self.0;
        self.1.rows[branch]
            .lock()
            .unwrap()
            .extend(values.values().iter().copied());
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.1.ended.lock().unwrap().push(self.0);
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

fn build(
    readers: usize,
    observed: &Arc<Observations>,
    memory: Option<QueryMemoryBinding>,
) -> (ExecutionResult<PreparedPipelineExecution>, impl FnOnce()) {
    let (source, state, verify) = ExchangeOperatorFactory::multicast_input();
    let dop = NonZeroUsize::new(2).unwrap();
    let record = |site, inner: Box<dyn OperatorFactory>| {
        Box::new(Record {
            site,
            inner,
            observed: observed.clone(),
        }) as Box<dyn OperatorFactory>
    };
    let mut graph = PipelineGraph {
        root_id: 0,
        pipelines: vec![PipelinePlan {
            id: 0,
            dop: 2,
            needs_sink: true,
            factories: vec![record(Site::Source(0), Box::new(source))],
        }],
        work_pages: WorkPages::ENGINE,
        shape: crate::runtime::task_measurements::PipelineShape::Serial,
    };
    let destination =
        |target| Box::new(Destination(target, observed.clone())) as Box<dyn OperatorFactory>;
    let mut branches = (readers..3).map(destination).collect::<Vec<_>>();
    if readers != 0 {
        let state =
            RetainedMulticast::prepare(dop, readers, WorkPages::ENGINE, memory.as_ref()).unwrap();
        *observed.retained.lock().unwrap() = Arc::downgrade(&state);
        branches.push(record(Site::Append, state.append_factory(Arc::from([0]))));
        let outputs = (0..readers)
            .map(|index| IndependentSinkPipeline {
                dop,
                source: record(
                    Site::Source(index + 1),
                    state.reader_factory(
                        index,
                        ExchangeEdgeId::from_physical_ordinal(index as u32 + 1).unwrap(),
                        1,
                    ),
                ),
                sink: destination(index),
            })
            .collect();
        graph.append_output_pipelines(outputs).unwrap();
    }
    let sink = record(
        Site::Root,
        Box::new(CompiledMulticastFactory::new(branches)),
    );
    let result = prepare_pipeline_execution_from_graph(
        graph,
        sink,
        None,
        None,
        2,
        Arc::new(state.as_ref().clone().with_query_memory(memory)),
        None,
        None,
        Arc::new(NoopTaskEventSink),
        true,
        None,
    );
    (result, verify)
}

fn instances(lines: usize) -> Vec<(usize, i32)> {
    (0..lines).flat_map(|line| [(line, 0), (line, 1)]).collect()
}

#[test]
fn exchange_multicast_prepares_one_task_and_delivers_every_row_to_each_destination() {
    for (readers, count) in [(0, 2), (1, 4), (3, 8)] {
        let observed = Arc::new(Observations::default());
        let (prepared, verify) = build(readers, &observed, None);
        let prepared = prepared.unwrap();
        assert_eq!(prepared.driver_count(), count);
        // The start step holds one share of its own.
        assert_eq!(prepared.completion.remaining_drivers(), count + 1);
        for (index, runner) in prepared.runners.iter().enumerate() {
            assert_eq!(runner.driver_id(), index as i32);
        }
        assert_eq!(*observed.sources.lock().unwrap(), instances(1 + readers));
        assert_eq!(*observed.roots.lock().unwrap(), [0, 1]);
        assert_eq!(
            observed.appends.lock().unwrap().len(),
            if readers == 0 { 0 } else { 2 }
        );
        let mut sends = observed.sends.lock().unwrap().clone();
        sends.sort_unstable();
        assert_eq!(sends, instances(3));
        assert_eq!(observed.activated.load(Ordering::SeqCst), 0);
        let running = prepared.start();
        assert_eq!(running.submitted_driver_count(), count);
        running.join().unwrap();
        verify();
        let mut ends = observed.ended.lock().unwrap().clone();
        ends.sort_unstable();
        assert_eq!(ends, sends);
        for target in &observed.rows {
            let mut rows = target.lock().unwrap().clone();
            rows.sort_unstable();
            assert_eq!(rows, [5, 5, 8, 13]);
        }
    }
}

fn assert_not_started(observed: &Observations, created: usize) {
    assert_eq!(*observed.sources.lock().unwrap(), instances(4)[..created]);
    assert_eq!(*observed.appends.lock().unwrap(), [0, 1]);
    assert_eq!(observed.retained.lock().unwrap().strong_count(), 0);
    assert_eq!(*observed.sends.lock().unwrap(), instances(3)[..created - 2]);
    assert_eq!(observed.dropped.load(Ordering::SeqCst), created - 2);
    assert_eq!(observed.activated.load(Ordering::SeqCst), 0);
    assert!(observed.ended.lock().unwrap().is_empty());
    assert!(
        observed
            .rows
            .iter()
            .all(|rows| rows.lock().unwrap().is_empty())
    );
}

#[test]
fn seventh_driver_refusal_releases_completed_drivers_and_partial_reader() {
    let original = ExecutionFailure::from(novarocks_functions::KernelFailure::ResourceExhausted);
    let observed = Arc::new(Observations {
        refusal: Some(original.clone()),
        ..Default::default()
    });
    let error = build(3, &observed, None)
        .0
        .err()
        .expect("seventh preparation refused");
    assert!(error.same_occurrence(&original));
    assert_not_started(&observed, 7);
}

#[test]
fn runner_storage_refused_after_all_drivers_were_built() {
    let memory = limited_test_binding();
    let peer = memory.clone().for_task(2).unwrap();
    let context = peer.memory_context();
    // The wake queue is reserved first and needs more than the runners do.
    // Only a query that grows in between refuses the last step.
    let requested =
        8 * size_of::<Box<crate::exec::pipeline::global_driver_executor::DriverRunner>>() as u64;
    let allocated = context.query().limit_bytes() - requested + 1;
    let observed = Arc::new(Observations {
        late_growth: Mutex::new(Some((context.growth(), allocated))),
        ..Default::default()
    });
    let error = build(3, &observed, Some(memory))
        .0
        .err()
        .expect("runner storage refused");
    let fact = error.failure_fact();
    let resource = fact.resource().unwrap();
    assert_eq!(resource.requested, Some(requested));
    assert_eq!(resource.required_growth, resource.requested);
    assert_eq!(resource.committed, Some(allocated));
    assert_not_started(&observed, 8);
    assert_eq!(context.query().outstanding_growth_bytes(), allocated);
    drop(observed.late_growth.lock().unwrap().take());
    assert_eq!(context.query().accounted_bytes(), 0);
}
