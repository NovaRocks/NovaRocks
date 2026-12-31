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

//! The role owns the Worker supervisor until its final synchronous join.
use super::super::{
    api::WorkerTaskControl, execution_job::ExecutionService, preparation::Pool,
    subscription::ObservationProjection,
};
use super::*;
use crate::{TaskExecutionPorts, TaskPreparationLimits, WorkerRequestError, WorkerServingState};
use futures::FutureExt;
use novarocks_coordination_runtime::{CoordinationExecutor, JobExecutor};
use novarocks_worker_decisions::node_execution::NodeExecutionConfig;
use std::{fmt, panic::AssertUnwindSafe, sync::Mutex, time::Instant};

pub struct WorkerNodeConfig<D> {
    pub observation: ObservationProjection,
    pub backend: WorkerProcessId,
    pub clock: Arc<dyn WorkerMonotonicClock>,
    pub assemble: Arc<dyn Fn(NodeExecutionRef) -> crate::NodeServices<D> + Send + Sync>,
    pub execution_ports: TaskExecutionPorts,
    pub node_execution: NodeExecutionConfig,
    pub preparation: TaskPreparationLimits,
    pub coordination: CoordinationExecutor,
    pub data: tokio::runtime::Handle,
}
#[derive(Debug)]
pub struct WorkerNodeStartRefusal(std::io::Error);
impl WorkerNodeStartRefusal {
    pub fn stage(&self) -> &'static str {
        "Worker coordination startup"
    }
}
impl fmt::Display for WorkerNodeStartRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for WorkerNodeStartRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
#[derive(Debug)]
pub struct WorkerNodeShutdownError;
impl fmt::Display for WorkerNodeShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Worker coordination has outstanding jobs")
    }
}
impl std::error::Error for WorkerNodeShutdownError {}

pub struct WorkerNodeRuntime {
    front: Arc<Front>,
    ports: Arc<TaskExecutionPorts>,
    pool: Pool,
    supervisor: tokio::task::JoinHandle<()>,
    done: Mutex<std::sync::mpsc::Receiver<()>>,
}
impl WorkerNodeRuntime {
    /// Server-free fixtures run the same Worker under a shared test runtime.
    #[cfg(novarocks_dev_controls)]
    pub fn fixture_executor() -> CoordinationExecutor {
        use novarocks_coordination_runtime::CoordinationRuntime;
        static COORDINATION: std::sync::LazyLock<CoordinationRuntime> =
            std::sync::LazyLock::new(|| {
                CoordinationRuntime::new(std::num::NonZeroUsize::MIN, 16 * 1024 * 1024, || {})
                    .expect("Worker fixture coordination")
            });
        COORDINATION.executor()
    }

    pub fn start<D: crate::NodeDataControl>(
        config: WorkerNodeConfig<D>,
    ) -> Result<(Self, crate::WorkerDataRoutes<D>), WorkerNodeStartRefusal> {
        let (worker, routes) = Self::start_prepared(config)?;
        worker.publish_ready();
        Ok((worker, routes))
    }
    pub fn start_prepared<D: crate::NodeDataControl>(
        config: WorkerNodeConfig<D>,
    ) -> Result<(Self, crate::WorkerDataRoutes<D>), WorkerNodeStartRefusal> {
        let NodeExecutionConfig {
            info_max_age,
            client_timeout,
            ..
        } = config.node_execution;
        if client_timeout.is_zero() {
            return Err(WorkerNodeStartRefusal(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Worker client timeout must be positive",
            )));
        }
        let core = ControlCore::new(config.backend, config.clock.now());
        let pool = Pool::start(config.preparation).map_err(WorkerNodeStartRefusal)?;
        let serving = Arc::new(WorkerDrainState::with_state(WorkerServingState::Starting));
        let directory = Directory::with_serving(serving.clone());
        let routes = directory.data_routes();
        let (tx, rx) = mpsc::unbounded_channel();
        let (closed, ingress_closed) = watch::channel(false);
        let (inventory, initial) = watch::channel(core.inventory());
        let wake: Arc<Notify> = Arc::default();
        let task_info = Arc::new(TaskInfoIndex::new(info_max_age, wake.clone()));
        let front = Arc::new(Front {
            workers: config.preparation.workers(),
            requests: Default::default(),
            root_deliveries: Default::default(),
            task_info: task_info.clone(),
            inventory: initial,
            backend: config.backend,
            clock: config.clock.clone(),
            serving,
            tx: tx.clone(),
            routes: Arc::new(directory.reader()),
            queue: pool.queue.clone(),
            wake: wake.clone(),
        });
        let ports = Arc::new(config.execution_ports);
        let clock = config.clock.clone();
        ports
            .local_activity()
            .bind_node(move || clock.now(), move || wake.notify_one());
        let steps = tx.clone();
        let reports = tx.clone();
        let services = Services {
            clock: config.clock,
            config: config.node_execution,
            projection: config.observation,
            task_info,
            routes: Arc::new(directory.reader()),
            coordinator: config.coordination.jobs().clone(),
            ingress_closed,
            execution: ExecutionService {
                queue: pool.queue.clone(),
                ports: ports.clone(),
                executor: JobExecutor::data(config.data),
                handoff: Arc::new(move |jobs| {
                    let _ = steps.send(Event::Steps(jobs));
                }),
            },
            report: Arc::new(move |instance, report| {
                let _ = reports.send(Event::Report(instance, report));
            }),
            handoff: Arc::new(move |jobs| {
                let _ = tx.send(Event::Jobs(jobs));
            }),
        };
        let worker = Worker {
            assemble: config.assemble,
            inventory,
            front: front.clone(),
            closed,
            services,
            directory,
            core,
            rx,
            hosted: BTreeMap::new(),
            nodes: JobScope::new(|_| corrupt("Worker lost node supervision")),
            cleanup: JobScope::new(|_| corrupt("Worker lost cleanup supervision")),
        };
        let (complete, done) = std::sync::mpsc::channel();
        let supervisor = config.coordination.spawn_supervisor(async move {
            if AssertUnwindSafe(worker.run()).catch_unwind().await.is_err() {
                corrupt("Worker control task panicked")
            }
            let _ = complete.send(());
        });
        Ok((
            Self {
                front,
                ports,
                pool,
                supervisor,
                done: Mutex::new(done),
            },
            routes,
        ))
    }
    pub fn task_control(&self) -> WorkerTaskControl {
        WorkerTaskControl::new(self.front.clone())
    }
    pub fn now(&self) -> crate::MonotonicInstant {
        self.front.clock.now()
    }
    pub fn backend(&self) -> WorkerProcessId {
        self.front.backend
    }
    pub fn execution_ports(&self) -> &TaskExecutionPorts {
        &self.ports
    }
    pub fn local_activity(&self) -> crate::WorkerLocalActivity {
        self.ports.local_activity()
    }
    pub fn has_active_local_work(&self) -> bool {
        self.local_activity().has_active_local_work()
    }
    pub async fn wait_for_local_work_exit(&self) {
        self.local_activity().wait_for_local_work_exit().await
    }
    pub fn serving_observation(&self) -> Arc<WorkerDrainState> {
        self.front.serving.clone()
    }
    pub fn shutdown_handle(&self) -> crate::WorkerShutdownHandle {
        crate::WorkerShutdownHandle(self.front.serving.clone())
    }
    pub fn publish_ready(&self) -> bool {
        self.front.serving.publish_ready()
    }
    pub fn begin_drain(&self) -> Result<(), WorkerRequestError> {
        // Publish the admission boundary before notifying any writer.
        self.front.serving.publish_drain();
        self.front
            .tx
            .send(Event::Drain)
            .map_err(|_| WorkerRequestError::OwnerFailed)
    }
    pub fn confirm_ingress_closed(&self) -> Result<(), WorkerRequestError> {
        self.front
            .tx
            .send(Event::IngressClosed)
            .map_err(|_| WorkerRequestError::OwnerFailed)
    }
    #[cfg(novarocks_dev_controls)]
    pub fn inject_shared_panic(&self) {
        let _ = self.front.tx.send(Event::Panic);
    }
    pub fn notify_clock_changed(&self) {
        let _ = self.front.tx.send(Event::ClockChanged);
        for address in self.front.routes.addresses() {
            let _ = address.sender.send(NodeMessage::Tick);
        }
    }
    pub fn is_drained(&self) -> bool {
        self.supervisor.is_finished()
    }
    pub fn try_shutdown(self) -> Result<(), (WorkerNodeShutdownError, Self)> {
        if !self.is_drained() {
            return Err((WorkerNodeShutdownError, self));
        }
        self.drain_and_join()
    }
    pub fn drain_and_join(self) -> Result<(), (WorkerNodeShutdownError, Self)> {
        if futures::executor::block_on(self.supervisor).is_err() {
            corrupt("Worker supervisor exited abnormally")
        }
        self.pool.join();
        Ok(())
    }
    /// Called on the role shutdown thread, never on a coordination thread.
    pub fn drain_until(self, deadline: Instant) -> Result<(), (WorkerNodeShutdownError, Self)> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let result = self
            .done
            .lock()
            .expect("Worker completion")
            .recv_timeout(remaining);
        if matches!(result, Err(std::sync::mpsc::RecvTimeoutError::Timeout)) {
            for address in self.front.routes.addresses() {
                tracing::warn!(node=?address.identity,"Worker node execution remains at shutdown");
                let controls = address
                    .published
                    .controls
                    .read()
                    .expect("Task controls")
                    .clone();
                for (task, (_, weak)) in controls {
                    if let Some(control) = weak.upgrade() {
                        tracing::warn!(%task,stage=?control.stage.lock().expect("Task stage"),"Worker Task remains at shutdown");
                    }
                }
            }
            return Err((WorkerNodeShutdownError, self));
        }
        self.drain_and_join()
    }
}
