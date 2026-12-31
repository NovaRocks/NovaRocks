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

use super::super::{prepare_pipeline_execution_from_graph, reserve_task_array};
use super::*;
use crate::exec::pipeline::builder::{PipelineGraph, PipelinePlan};
use crate::exec::pipeline::driver_step::WorkPages;
use crate::exec::pipeline::schedule::event_scheduler::DriverKey;
use crate::runtime::query_memory::limited_test_binding;
use crate::runtime::task::io::NoopTaskEventSink;
use novarocks_failure_types::FailureProjection;

struct UnreachableSource;

impl OperatorFactory for UnreachableSource {
    fn name(&self) -> &str {
        "UNREACHABLE"
    }
    fn is_source(&self) -> bool {
        true
    }
    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        panic!("wake reservation must precede the first driver")
    }
}

fn prepare(
    pipelines: Vec<PipelinePlan>,
    state: Arc<RuntimeState>,
) -> ExecutionResult<PreparedPipelineExecution> {
    let root = &pipelines[0];
    let dop = root.dop;
    prepare_pipeline_execution_from_graph(
        PipelineGraph {
            root_id: root.id,
            pipelines,
            work_pages: WorkPages::ENGINE,
            shape: crate::runtime::task_measurements::PipelineShape::Serial,
        },
        Box::new(crate::exec::operators::NoopSinkOperatorFactory::new()),
        None,
        None,
        dop,
        state,
        None,
        None,
        Arc::new(NoopTaskEventSink),
        true,
        None,
    )
}

#[test]
fn wake_growth_refusal_precedes_all_driver_creation() {
    let binding = limited_test_binding();
    let context = binding.memory_context();
    let state = RuntimeState::for_local_execution(None, None, None, Some(test_execution_runtime()))
        .with_query_memory(Some(binding.clone()));
    let mut held = context.growth();
    let width = 8;
    let bytes = size_of::<DriverKey>() as u64 * width;
    let allocated = context.query().limit_bytes() - bytes + 1;
    held.set_bytes(allocated).unwrap();
    let error = prepare(
        vec![PipelinePlan {
            id: 0,
            factories: vec![Box::new(UnreachableSource)],
            dop: width as i32,
            needs_sink: true,
        }],
        Arc::new(state),
    )
    .err()
    .expect("wake growth refused");
    let fact = error.failure_fact();
    let resource = fact.resource().unwrap();
    assert_eq!(resource.requested, Some(bytes));
    assert_eq!(resource.required_growth, Some(bytes));
    assert_eq!(resource.committed, Some(allocated));
    assert_eq!(context.query().outstanding_growth_bytes(), allocated);
    drop(held);
    assert_eq!(context.query().accounted_bytes(), 0);
}

#[test]
fn failed_task_array_allocation_keeps_the_container_error_and_returns_growth() {
    use crate::runtime::task::ExecutionFailureCause;
    use novarocks_functions::allocation_failure::AllocationRefusal;
    use std::collections::TryReserveError;

    let binding = limited_test_binding();
    let query = binding.memory_context().query();
    let original = Vec::<u8>::new().try_reserve_exact(usize::MAX).unwrap_err();
    let failure = reserve_task_array::<DriverKey>(
        Some(&binding),
        64,
        0,
        0,
        "reserve test array",
        |additional| {
            assert_eq!(additional, 64);
            assert_eq!(
                query.outstanding_growth_bytes(),
                (64 * size_of::<DriverKey>()) as u64
            );
            Err(original.clone())
        },
    )
    .unwrap_err();
    let ExecutionFailureCause::Domain(source) = failure.cause() else {
        panic!("expected allocation failure")
    };
    let cause = source
        .downcast_ref::<AllocationRefusal<TryReserveError>>()
        .unwrap();
    assert_eq!(cause.original(), &original);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn required_task_array_charges_once_in_a_full_pool_and_refunds_on_release() {
    use novarocks_memory::attribution::{
        ATTRIBUTION_TOKEN_BYTES, AttributingAllocator, binding::flush_current,
    };
    use std::alloc::{GlobalAlloc, Layout, System};

    let binding = limited_test_binding();
    let context = binding.memory_context();
    let query = context.query();
    query.pool().publish_capacity_bytes(1);
    let allocator = AttributingAllocator::new(System);
    let mut block = std::ptr::null_mut();
    let layout = Layout::array::<DriverKey>(64).unwrap();
    reserve_task_array::<DriverKey>(
        Some(&binding),
        64,
        0,
        0,
        "reserve test array",
        |additional| {
            assert_eq!(additional, 64);
            assert_eq!(query.outstanding_growth_bytes(), layout.size() as u64);
            // SAFETY: the layout is nonzero. Release the same block below.
            block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            Ok(())
        },
    )
    .unwrap();
    flush_current();
    let accounted = query.accounted_bytes();
    let outstanding = query.outstanding_growth_bytes();
    // SAFETY: this is the original live allocation and its exact layout.
    unsafe { allocator.dealloc(block, layout) };
    flush_current();
    // The original block includes the allocator's record reference.
    assert_eq!(
        accounted,
        layout.size() as i64 + ATTRIBUTION_TOKEN_BYTES as i64
    );
    assert_eq!(outstanding, 0);
    assert_eq!(query.accounted_bytes(), 0);
    binding.check_publication().unwrap();
}

#[test]
fn wake_growth_keeps_another_tasks_original_allocation_report() {
    let binding = limited_test_binding();
    let peer = binding.clone().for_task(2).unwrap();
    let original = crate::runtime::query_memory::exceed_test_limit(&peer);
    let scheduler = crate::exec::pipeline::schedule::event_scheduler::EventScheduler::new();
    let failure = binding
        .run_attributed(|| scheduler.reserve_driver_slots(8, Some(&binding)))
        .unwrap()
        .unwrap_err();
    assert_eq!(original.failure_fact(), failure.failure_fact());
    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
    let facts = |failure: &ExecutionFailure| {
        LocalMemoryLimitFacts::from_failure(failure.failure_fact(), failure.safe_detail().as_str())
            .unwrap()
    };
    assert_eq!(facts(&original), facts(&failure));
    novarocks_memory::attribution::binding::flush_current();
    assert_eq!(binding.memory_context().query().accounted_bytes(), 0);
}

#[test]
fn final_task_inventory_checks_sums_products_and_output_arity() {
    use super::super::TaskInventory;
    use crate::runtime::task::sink::output_branch_count;
    let mut counts = TaskInventory::default();
    counts.include(2, 3).unwrap();
    counts.include(1, 2).unwrap();
    assert_eq!((counts.drivers, counts.operators), (3, 8));
    assert!(counts.include(usize::MAX, 1).is_err());
    assert!(counts.include(1, usize::MAX).is_err());
    assert!(TaskInventory::default().include(2, usize::MAX).is_err());
    assert_eq!(output_branch_count(usize::MAX - 1, 1).unwrap(), usize::MAX);
    assert!(output_branch_count(usize::MAX, 1).is_err());
    for dop in [-1, 0, novarocks_physical_plan::MAX_PIPELINE_DOP as i32 + 1] {
        let error = prepare(
            vec![PipelinePlan {
                id: 0,
                factories: vec![Box::new(UnreachableSource)],
                dop,
                needs_sink: true,
            }],
            test_runtime_state(),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains("positive DOP"));
    }
}

mod multicast;

struct StopDuringPreparation {
    state: Arc<RuntimeState>,
    error: ExecutionFailure,
    expire: bool,
}

impl OperatorFactory for StopDuringPreparation {
    fn name(&self) -> &str {
        "StopDuringPreparation"
    }
    fn is_source(&self) -> bool {
        true
    }
    fn create(&self, _: i32, lane: i32) -> Box<dyn Operator> {
        assert_eq!(lane, 0, "the next lane must observe the original stop");
        if self.expire {
            assert!(
                self.state
                    .query_options()
                    .unwrap()
                    .query_deadline
                    .as_ref()
                    .unwrap()
                    .shorten(Instant::now())
            );
        } else {
            self.state.error_state().set_error(self.error.clone());
        }
        Box::new(crate::exec::pipeline::shape::Source::new(
            TypedFailureSource {
                error: self.error.clone(),
                during_activation: false,
                exits: ExitReasons::default(),
            },
        ))
    }
}

#[test]
fn preparing_another_driver_observes_cancellation_and_shortened_deadlines() {
    for expire in [false, true] {
        let state = Arc::new(RuntimeState::for_local_execution(
            Some(QueryOptions {
                query_deadline: Some(crate::runtime::query_options::InstalledQueryDeadline::new(
                    Instant::now() + Duration::from_secs(60),
                )),
                ..Default::default()
            }),
            None,
            None,
            Some(test_execution_runtime()),
        ));
        let error = ExecutionFailure::from(novarocks_functions::KernelFailure::Cancelled);
        let failure = prepare(
            vec![PipelinePlan {
                id: 0,
                dop: 2,
                needs_sink: true,
                factories: vec![Box::new(StopDuringPreparation {
                    state: state.clone(),
                    error: error.clone(),
                    expire,
                })],
            }],
            state.clone(),
        )
        .err()
        .expect("stopped before the second lane");
        if expire {
            let elapsed = state
                .query_options()
                .unwrap()
                .elapsed_query_failure()
                .unwrap();
            assert_eq!(failure.failure_fact(), elapsed.failure_fact());
            assert_eq!(failure.safe_detail(), elapsed.safe_detail());
        } else {
            assert!(failure.same_occurrence(&error));
        }
    }
}

struct FixedEndpoint {
    source: bool,
    sink: bool,
    asked: Arc<std::sync::atomic::AtomicUsize>,
}

impl OperatorFactory for FixedEndpoint {
    fn name(&self) -> &str {
        "FIXED_ENDPOINT"
    }
    fn is_source(&self) -> bool {
        self.asked
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.source
    }
    fn is_sink(&self) -> bool {
        self.sink
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        assert!(
            self.source && !self.sink,
            "a misshapen pipeline creates no operator"
        );
        crate::exec::operators::ValuesSourceFactory::new(
            crate::exec::chunk::Chunk::default(),
            driver_id,
        )
        .create(dop, driver_id)
    }
}

/// The factories fix a pipeline's endpoints, so a wrong shape is refused before
/// its first operator and more drivers repeat only per-driver work.
#[test]
fn pipeline_endpoints_are_decided_once_before_any_driver() {
    let refuse = |shapes: &[(bool, bool)]| {
        let factories = shapes
            .iter()
            .map(|&(source, sink)| {
                Box::new(FixedEndpoint {
                    source,
                    sink,
                    asked: Default::default(),
                }) as Box<dyn OperatorFactory>
            })
            .collect();
        prepare(
            vec![PipelinePlan {
                id: 0,
                dop: 4,
                needs_sink: true,
                factories,
            }],
            test_runtime_state(),
        )
        .err()
        .expect("misshapen pipeline refused")
        .to_string()
    };
    // `prepare` appends the root sink after these factories.
    for (shapes, expected) in [
        (&[(true, false), (true, false)][..], "multiple source"),
        (&[(true, false), (false, true)][..], "multiple sink"),
        (&[(false, false)][..], "missing source"),
        (
            &[(false, false), (true, false)][..],
            "source must be the first",
        ),
    ] {
        let actual = refuse(shapes);
        assert!(actual.contains(expected), "{actual}");
    }

    let mut questions = Vec::new();
    for dop in [1, 8] {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        prepare(
            vec![PipelinePlan {
                id: 0,
                dop,
                needs_sink: true,
                factories: vec![Box::new(FixedEndpoint {
                    source: true,
                    sink: false,
                    asked: Arc::clone(&asked),
                })],
            }],
            test_runtime_state(),
        )
        .unwrap();
        questions.push(asked.load(std::sync::atomic::Ordering::Relaxed));
    }
    assert_eq!(questions[0], questions[1]);
}

/// The checks come before the first runner, so a stop there leaves drivers
/// that never belonged to a group.
#[test]
fn a_stop_before_the_batch_is_built_creates_no_driver_group() {
    let state = test_runtime_state();
    let ctx = Arc::new(TaskContext::new(None, state.clone(), None, None, None));
    let driver = Driver::new(
        0,
        vec![
            Box::new(crate::exec::pipeline::shape::Source::new(PanicOperator)),
            crate::exec::operators::NoopSinkOperatorFactory::new().create(2, 0),
        ],
        None,
        vec![],
        state.clone(),
        None,
    );
    let original: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    state.error_state().set_error(original.clone());
    let failure = build_runners(vec![driver], &ctx, Duration::from_millis(10))
        .err()
        .expect("stopped preparation");
    assert!(failure.same_occurrence(&original));
    assert_eq!(Arc::strong_count(&ctx), 1);
}
