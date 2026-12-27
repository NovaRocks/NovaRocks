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

//! Observe the original activity across consumer joins. The statement
//! tests exercise the admitted capacity and its retirement protocol.
use crate::delivery::{ConsumerActivity, ResultCapacity, SealProducer, StreamedProducer};
use novarocks_query_results::ResultWindowAlias;
use novarocks_statement_context::deadlines::StatementContext;
use novarocks_statement_context::statement_error::StatementError;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Clone)]
pub(super) struct CapacityProbe {
    scope: StatementContext,
    window: ResultWindowAlias,
    source: Option<Probe>,
}
#[derive(Clone, Default)]
pub(super) struct Probe {
    active: Arc<AtomicUsize>,
    sealed: Arc<AtomicBool>,
}
pub(super) struct Consumer(Arc<AtomicUsize>);
impl ConsumerActivity for Consumer {}
impl Drop for Consumer {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
impl Probe {
    pub(super) fn begin(&self) -> Result<Consumer, StatementError> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(StatementError::Conflict);
        }
        self.active.fetch_add(1, Ordering::SeqCst);
        Ok(Consumer(self.active.clone()))
    }
    pub(super) fn exit(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }
}
impl StreamedProducer for Probe {
    fn seal_operation(&self) -> SealProducer {
        let source = self.clone();
        Box::new(move |_, _| {
            source.exit();
            Box::pin(async { Ok(()) })
        })
    }
    fn body_exited(&self) -> Result<(), StatementError> {
        self.exit();
        Ok(())
    }
}
impl CapacityProbe {
    pub(super) fn new(scope: StatementContext, window: ResultWindowAlias, streamed: bool) -> Self {
        assert!(window.belongs_to(scope.results()));
        Self {
            scope,
            window,
            source: streamed.then(Probe::default),
        }
    }
    pub(super) fn probe(&self) -> Probe {
        self.source.clone().unwrap()
    }
    pub(super) fn active_consumers(&self) -> usize {
        self.probe().active.load(Ordering::SeqCst)
    }
}
impl ResultCapacity for CapacityProbe {
    fn scope(&self) -> &StatementContext {
        &self.scope
    }
    fn window_alias(&self) -> ResultWindowAlias {
        self.window.clone()
    }
    fn retain(&self) -> Box<dyn ResultCapacity> {
        Box::new(self.clone())
    }
    fn result_activities_exited(&self) -> crate::logical_source::LogicalFuture<'_, ()> {
        unreachable!("consumer join owns this activity")
    }
    fn streamed_producer(&self) -> Option<Box<dyn StreamedProducer>> {
        self.source.clone().map(|s| Box::new(s) as _)
    }
    fn begin_consumer_activity(&self) -> Result<Option<Box<dyn ConsumerActivity>>, StatementError> {
        self.source
            .as_ref()
            .map(|s| s.begin().map(|a| Box::new(a) as _))
            .transpose()
    }
}
