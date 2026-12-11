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

use std::{alloc::Layout, sync::Arc};

use crate::connector::ConnectorError;

type ObserveWork = dyn Fn(&mut dyn FnMut()) + Send + Sync;

/// A synchronous observation boundary carried by admitted work. It does not
/// grant access or extend the lifetime of the operation.
#[derive(Clone, Default)]
pub struct ConnectorWorkObservation(Option<Arc<ObserveWork>>);

impl ConnectorWorkObservation {
    /// The observer must invoke the original step synchronously, exactly once.
    pub fn new(observe: impl Fn(&mut dyn FnMut()) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(observe)))
    }

    pub fn run<T>(&self, step: impl FnOnce() -> T) -> T {
        let Some(observe) = &self.0 else {
            return step();
        };
        let mut step = Some(step);
        let mut value = None;
        observe(&mut || value = Some(step.take().expect("one observed source step")()));
        value.expect("source observer ran the original step")
    }
}
type DeliverWork = dyn Fn(&mut dyn FnMut() -> bool) -> Result<(), ConnectorError> + Send + Sync;
type AllocateWork =
    dyn Fn(Layout, &mut dyn FnMut() -> bool) -> Result<(), ConnectorError> + Send + Sync;

/// Runs delivery and allocation under the source's original memory scope.
#[derive(Clone, Default)]
pub struct ConnectorWorkDelivery {
    deliver: Option<Arc<DeliverWork>>,
    allocate: Option<Arc<AllocateWork>>,
}

impl ConnectorWorkDelivery {
    pub fn new(
        deliver: impl Fn(&mut dyn FnMut() -> bool) -> Result<(), ConnectorError> + Send + Sync + 'static,
        allocate: impl Fn(Layout, &mut dyn FnMut() -> bool) -> Result<(), ConnectorError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            deliver: Some(Arc::new(deliver)),
            allocate: Some(Arc::new(allocate)),
        }
    }

    pub fn run<T, E: From<ConnectorError>>(
        &self,
        step: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let Some(deliver) = &self.deliver else {
            return step();
        };
        let mut original = Some(step);
        let mut value = None;
        let decision = deliver(&mut || {
            let outcome = original.take().expect("one original source step")();
            let prepared = outcome.is_ok();
            value = Some(outcome);
            prepared
        });
        // The original step's first failure wins. If it never ran, the
        // driver's refusal arrives here without creating a new operation.
        match value {
            Some(Err(error)) => Err(error),
            value => {
                decision?;
                value.expect("successful source delivery ran the original step")
            }
        }
    }

    /// Allocate a known new layout inside the current source's delivery step.
    /// The callback performs only the actual allocation.
    pub fn allocate_exact<T, E: From<ConnectorError>>(
        &self,
        layout: Layout,
        step: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        crate::connector::resources::allocate_once(
            layout,
            |layout, run| self.run_allocation(layout, run),
            step,
        )
    }

    pub fn run_allocation(
        &self,
        layout: Layout,
        step: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        match &self.allocate {
            Some(allocate) => allocate(layout, step),
            None => {
                step();
                Ok(())
            }
        }
    }
}
