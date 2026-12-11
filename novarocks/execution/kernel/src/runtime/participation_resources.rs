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
//! Resources of one admitted backend Participation. There is no process table,
//! expiry thread, task-key routing, or count-driven context removal here.

use super::{
    mem_tracker::MemTracker,
    query_memory::{QueryMemoryBinding, QueryMemoryBindingError},
};
use novarocks_execution_types::QueryExecutionId;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub struct ParticipationResources {
    execution: QueryExecutionId,
    tracker: Arc<MemTracker>,
    memory: QueryMemoryBinding,
    active_tasks: Arc<AtomicUsize>,
}
impl ParticipationResources {
    pub fn try_new(
        execution: QueryExecutionId,
        tracker: Arc<MemTracker>,
        memory: QueryMemoryBinding,
    ) -> Result<Self, QueryMemoryBindingError> {
        if memory.execution() != execution {
            return Err(QueryMemoryBindingError::OwnerAttemptMismatch);
        }
        Ok(Self {
            execution,
            tracker,
            memory,
            active_tasks: Arc::new(AtomicUsize::new(0)),
        })
    }
    pub const fn execution(&self) -> QueryExecutionId {
        self.execution
    }
    pub fn tracker(&self) -> Arc<MemTracker> {
        self.tracker.clone()
    }
    pub fn memory_binding(&self) -> &QueryMemoryBinding {
        &self.memory
    }
    pub fn active_tasks(&self) -> usize {
        self.active_tasks.load(Ordering::Acquire)
    }
    pub fn task_guard(self: &Arc<Self>) -> ParticipationTaskGuard {
        self.guard(ParticipationTaskMemory::Participation(self.clone()))
    }

    pub fn prepare_task_memory(
        self: &Arc<Self>,
        stage: u32,
    ) -> Result<(QueryMemoryBinding, ParticipationTaskGuard), novarocks_memory::lane::CoverageError>
    {
        let binding = self.memory.clone().for_task(stage)?;
        let owner = match binding.memory_scope() {
            Some(scope) => ParticipationTaskMemory::Task(scope.clone()),
            None => ParticipationTaskMemory::Participation(self.clone()),
        };
        Ok((binding, self.guard(owner)))
    }

    fn guard(&self, memory: ParticipationTaskMemory) -> ParticipationTaskGuard {
        self.active_tasks
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_add(1)
            })
            .expect("actual query Task count fits usize");
        ParticipationTaskGuard {
            memory: Some(memory),
            active_tasks: self.active_tasks.clone(),
        }
    }
}

enum ParticipationTaskMemory {
    Task(novarocks_memory::MemoryScope),
    Participation(Arc<ParticipationResources>),
}

/// One Task's actual resource reference. Completion owns this guard, rather
/// than terminal publication, a task-key directory, or a runtime alias.
pub struct ParticipationTaskGuard {
    memory: Option<ParticipationTaskMemory>,
    active_tasks: Arc<AtomicUsize>,
}
impl ParticipationTaskGuard {
    pub fn memory_scope(&self) -> Option<&novarocks_memory::MemoryScope> {
        match self.memory.as_ref().expect("live query Task guard") {
            ParticipationTaskMemory::Task(scope) => Some(scope),
            ParticipationTaskMemory::Participation(context) => {
                context.memory_binding().memory_scope()
            }
        }
    }
}
impl Drop for ParticipationTaskGuard {
    fn drop(&mut self) {
        // The original memory reference exits before publishing the diagnostic decrement.
        drop(self.memory.take());
        self.active_tasks
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_sub(1)
            })
            .expect("one actual query Task exit per guard");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryId};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    fn context() -> Arc<ParticipationResources> {
        let manager = LocalMemoryManager::for_worker(1 << 24, 1 << 23, 1 << 23).unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(78301, 78302), AttemptId::new(1).unwrap()).unwrap();
        let query = manager
            .open_query(ExternalRef::new(78301, 78302), None)
            .unwrap();
        let original = query
            .open_memory_scope(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap();
        let binding = QueryMemoryBinding::for_worker_scope(execution, &manager, original).unwrap();
        Arc::new(
            ParticipationResources::try_new(
                execution,
                MemTracker::new_root("original Participation query resources"),
                binding,
            )
            .unwrap(),
        )
    }

    #[test]
    fn task_guards_reference_one_original_context_and_exit_independently() {
        let context = context();
        let (first_binding, first) = context.prepare_task_memory(1).unwrap();
        let (second_binding, second) = context.prepare_task_memory(1).unwrap();
        let first_scope = first_binding.memory_scope().unwrap();
        let second_scope = second_binding.memory_scope().unwrap();
        assert_ne!(first_scope.record_ref(), second_scope.record_ref());
        assert!(std::ptr::eq(
            first_scope.query().pool(),
            second_scope.query().pool()
        ));
        assert_eq!(first_scope.query().id(), second_scope.query().id());
        assert_eq!(context.active_tasks(), 2);
        drop(first_binding);
        drop(first);
        assert_eq!(context.active_tasks(), 1);
        drop(second_binding);
        drop(second);
        assert_eq!(context.active_tasks(), 0);
        let original = context.memory_binding().memory_scope().unwrap();
        original
            .run(|| ())
            .expect("the original Participation memory remains open");
    }

    #[test]
    fn owner_release_keeps_the_context_until_the_last_actual_task_guard_drop() {
        let context = context();
        let first = context.task_guard();
        let second = context.task_guard();
        let weak = Arc::downgrade(&context);
        let diagnostic = context.active_tasks.clone();
        drop(context);
        assert!(weak.upgrade().is_some());
        drop(first);
        assert_eq!(diagnostic.load(Ordering::Acquire), 1);
        assert!(weak.upgrade().is_some());
        drop(second);
        assert!(
            weak.upgrade().is_none(),
            "the last Task released its actual original context reference"
        );
        assert_eq!(diagnostic.load(Ordering::Acquire), 0);
    }

    #[test]
    fn other_attempt_binding_cannot_replace_the_owner() {
        let context = context();
        assert_eq!(context.active_tasks(), 0);
        let other =
            QueryExecutionId::new(context.execution().query_id(), AttemptId::new(2).unwrap())
                .unwrap();
        assert!(matches!(
            ParticipationResources::try_new(
                other,
                context.tracker(),
                context.memory_binding().clone()
            ),
            Err(QueryMemoryBindingError::OwnerAttemptMismatch)
        ));
        assert_ne!(context.execution(), other);
    }
}
