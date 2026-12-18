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

use crate::testkit::project::*;
use arrow_array::{Array, Float64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    FunctionKind, PureEngineFunctionCatalog, PureKernelAbi, PurePreparationSource,
    ScalarEvaluationInstance, Selection,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    ValueSchemaCreationFactory, ValueSchemaCreationScope, ValueSchemaScopeBeginFailure,
    ValueTypeStorageHold, ValueTypeStorageLifetime,
};
use std::alloc::Layout;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Control(CompilePhase, u32),
    Holder(usize, usize),
    Exact(usize, usize, usize),
    Opaque(usize, usize),
}
#[derive(Default)]
pub struct Observations {
    pub events: Mutex<Vec<Event>>,
    pub stopped: AtomicBool,
    pub control_stop: Mutex<Option<(usize, CompileControlError)>>,
    pub request_stop: Mutex<Option<usize>>,
    pub next_scope: AtomicUsize,
    pub held: AtomicUsize,
    pub scope_exits: AtomicUsize,
    pub factory_exits: AtomicUsize,
    pub scope_limit: AtomicUsize,
}
impl Observations {
    pub fn start(&self) {
        self.events.lock().unwrap().clear();
        self.stopped.store(false, Ordering::SeqCst);
    }
    pub fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }
    fn quote(
        &self,
        event: Event,
        bytes: usize,
        held: &AtomicUsize,
        token: &Arc<()>,
    ) -> Result<(), FirstH> {
        assert!(
            !self.stopped.load(Ordering::SeqCst),
            "request after primary refusal"
        );
        let mut trace = self.events.lock().unwrap();
        let at = trace.len();
        trace.push(event);
        let next = held
            .load(Ordering::SeqCst)
            .checked_add(bytes)
            .filter(|bytes| *bytes <= self.scope_limit.load(Ordering::SeqCst));
        if *self.request_stop.lock().unwrap() == Some(at) || next.is_none() {
            self.stopped.store(true, Ordering::SeqCst);
            return Err(FirstH(token.clone()));
        }
        held.store(next.unwrap(), Ordering::SeqCst);
        self.held.fetch_add(bytes, Ordering::SeqCst);
        Ok(())
    }
}
impl PureCompileControl for Observations {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        assert!(
            !self.stopped.load(Ordering::SeqCst),
            "control after primary refusal"
        );
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        events.push(Event::Control(phase, units));
        match self.control_stop.lock().unwrap().clone() {
            Some((stop, cause)) if stop == at => {
                self.stopped.store(true, Ordering::SeqCst);
                Err(cause)
            }
            _ => Ok(()),
        }
    }
}
#[derive(Debug)]
pub struct FirstH(pub Arc<()>);
struct Hold {
    observations: Arc<Observations>,
    bytes: AtomicUsize,
}
impl ValueTypeStorageHold for Hold {}
impl Drop for Hold {
    fn drop(&mut self) {
        self.observations
            .held
            .fetch_sub(self.bytes.load(Ordering::SeqCst), Ordering::SeqCst);
        self.observations.scope_exits.fetch_add(1, Ordering::SeqCst);
    }
}
pub struct Scope {
    id: usize,
    hold: Arc<Hold>,
    token: Arc<()>,
}
impl ValueSchemaCreationScope<FirstH> for Scope {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        ValueTypeStorageLifetime::held(self.hold.clone())
    }
    fn request_layout(&mut self, layout: Layout) -> Result<(), FirstH> {
        self.hold.observations.quote(
            Event::Exact(self.id, layout.size(), layout.align()),
            layout.size(),
            &self.hold.bytes,
            &self.token,
        )
    }
    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), FirstH> {
        self.hold.observations.quote(
            Event::Opaque(self.id, bytes),
            bytes,
            &self.hold.bytes,
            &self.token,
        )
    }
}
pub struct Factory {
    pub observations: Arc<Observations>,
    pub token: Arc<()>,
}
impl Factory {
    pub fn new() -> Self {
        Self::with_scope_limit(65536)
    }
    pub fn with_scope_limit(scope_limit: usize) -> Self {
        Self {
            observations: Arc::new(Observations {
                scope_limit: AtomicUsize::new(scope_limit),
                ..Observations::default()
            }),
            token: Arc::new(()),
        }
    }
    fn make(&self) -> Result<Scope, FirstH> {
        let id = self.observations.next_scope.fetch_add(1, Ordering::SeqCst);
        let layout =
            novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<Hold>())
                .unwrap();
        // The real test holder Arc is quoted before allocation; quotes are
        // conservative operations, not physical allocator receipts or grants.
        let bytes = AtomicUsize::new(0);
        self.observations.quote(
            Event::Holder(id, layout.size()),
            layout.size(),
            &bytes,
            &self.token,
        )?;
        Ok(Scope {
            id,
            hold: Arc::new(Hold {
                observations: self.observations.clone(),
                bytes,
            }),
            token: self.token.clone(),
        })
    }
}
impl Drop for Factory {
    fn drop(&mut self) {
        self.observations
            .factory_exits
            .fetch_add(1, Ordering::SeqCst);
    }
}
impl ValueSchemaCreationFactory<FirstH> for Factory {
    type Scope<'a> = Scope;
    fn begin_scope(&self) -> Result<Scope, FirstH> {
        self.make()
    }
    fn begin_scope_observed<O>(
        &self,
        observe: &mut dyn FnMut(Layout) -> Result<(), O>,
    ) -> Result<Scope, ValueSchemaScopeBeginFailure<O, FirstH>> {
        let layout =
            novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<Hold>())
                .unwrap();
        observe(layout).map_err(ValueSchemaScopeBeginFailure::Observer)?;
        self.make().map_err(ValueSchemaScopeBeginFailure::Creator)
    }
}
pub fn assert_rand(
    expected: &PureEngineFunctionCatalog,
    prepared: &novarocks_functions::PureCallSpecialization,
) {
    assert_eq!(prepared.source(), PurePreparationSource::Frozen);
    assert_eq!(prepared.implementation().abi, PureKernelAbi::ScalarV1);

    let contract = prepared.call_contract();
    let installed = expected
        .installed_overload_observed(
            contract.function_id(),
            FunctionKind::Scalar,
            &contract.selected().overload,
            &FixtureControl,
        )
        .unwrap();
    assert_eq!(prepared.implementation(), installed.implementation());
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
        panic!("actual RAND scalar")
    };
    assert_eq!(
        kernel.contract().result_type(),
        &FunctionValueType::new(DataType::Float64, false)
    );
    let mut instance = ScalarEvaluationInstance::instantiate(kernel.clone()).unwrap();
    let result = instance
        .evaluate(Selection::all(3), &[], &EvaluationControl)
        .unwrap();
    assert!(result.errors().is_empty());
    let values = result
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(values.len(), 3);
    assert!(
        values
            .values()
            .iter()
            .all(|value| (0.0..1.0).contains(value))
    );
}

impl Default for Factory {
    fn default() -> Self {
        Self::new()
    }
}
