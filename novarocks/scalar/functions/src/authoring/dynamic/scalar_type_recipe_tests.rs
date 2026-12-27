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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
use super::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, ValueKind, ValueTypeStorageLifetime,
};
use std::sync::Mutex;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn request(args: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments: args,
        logical_argument_count: args.len(),
        expected_result_type: None,
    }
}
// This finite caller-owned request scope is a real rejecting constructor port;
// it records operation requests and releases them at the final actual hold.
// It does not observe allocator bytes or supply a production policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CreatedRefusal {
    FirstCause,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestEvent {
    Exact(usize, usize),
    Opaque(usize),
}
#[derive(Default)]
struct ScopeFacts {
    requests: Mutex<Vec<RequestEvent>>,
    held: std::sync::atomic::AtomicUsize,
    exits: std::sync::atomic::AtomicUsize,
}
struct RequestLifetime(std::sync::Arc<ScopeFacts>);
impl novarocks_scalar_types::ValueTypeStorageHold for RequestLifetime {}
impl Drop for RequestLifetime {
    fn drop(&mut self) {
        self.0.held.store(0, std::sync::atomic::Ordering::SeqCst);
        self.0
            .exits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
struct RequestScope {
    life: std::sync::Arc<RequestLifetime>,
    stop: Option<usize>,
    limit: usize,
}
impl RequestScope {
    fn new(stop: Option<usize>) -> (std::sync::Arc<ScopeFacts>, Self) {
        let facts = std::sync::Arc::new(ScopeFacts::default());
        let life = std::sync::Arc::new(RequestLifetime(facts.clone()));
        (
            facts,
            Self {
                life,
                stop,
                limit: 65536,
            },
        )
    }
    fn admit(&mut self, event: RequestEvent, bytes: usize) -> Result<(), CreatedRefusal> {
        let mut requests = self.life.0.requests.lock().unwrap();
        requests.push(event);
        if self.stop == Some(requests.len()) {
            return Err(CreatedRefusal::FirstCause);
        }
        let held = self.life.0.held.load(std::sync::atomic::Ordering::SeqCst);
        let next = held
            .checked_add(bytes)
            .filter(|value| *value <= self.limit)
            .ok_or(CreatedRefusal::FirstCause)?;
        self.life
            .0
            .held
            .store(next, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
impl novarocks_scalar_types::ValueSchemaCreationScope<CreatedRefusal> for RequestScope {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        ValueTypeStorageLifetime::held(self.life.clone())
    }
    fn request_layout(&mut self, layout: std::alloc::Layout) -> Result<(), CreatedRefusal> {
        self.admit(
            RequestEvent::Exact(layout.size(), layout.align()),
            layout.size(),
        )
    }
    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), CreatedRefusal> {
        self.admit(RequestEvent::Opaque(bytes), bytes)
    }
}
fn array_field_arguments() -> [FunctionArgument; 2] {
    let payload = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let row = crate::signature::declared_struct(vec![("payload".into(), payload)], false).unwrap();
    [
        FunctionArgument::Value {
            value_type: crate::signature::declared_list(&row, false).unwrap(),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Utf8, false),
            constant: Some(crate::testkit::constants::utf8("payload", false)),
        },
    ]
}
#[test]
fn dynamic_created_publisher_keeps_independent_argument_and_result_holds() {
    let args = array_field_arguments();
    let resolver = field_fixture(true);
    let (facts, mut scope) = RequestScope::new(None);
    let selected = resolver
        .resolve_with_creation(request(&args), Some(&mut scope), &Control)
        .unwrap();
    let independent_arguments = selected.argument_types.clone();
    let FunctionResultType::Scalar(result) = &selected.result_type else {
        panic!("scalar result")
    };
    assert!(result.nullable());
    assert!(
        result
            .typed_binding()
            .borrowed()
            .child_at(0)
            .unwrap()
            .value_type()
            .nullable()
    );
    let independent_result = result.clone();
    drop(selected);
    drop(scope);
    assert!(facts.held.load(std::sync::atomic::Ordering::SeqCst) > 0);
    assert_eq!(facts.exits.load(std::sync::atomic::Ordering::SeqCst), 0);
    drop(independent_arguments);
    assert!(facts.held.load(std::sync::atomic::Ordering::SeqCst) > 0);
    assert_eq!(
        independent_result
            .typed_binding()
            .borrowed()
            .child_at(0)
            .unwrap()
            .value_type()
            .kind(),
        &ValueKind::Nominal(ValueLogicalType::Json)
    );
    drop(independent_result);
    assert_eq!(facts.held.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(facts.exits.load(std::sync::atomic::Ordering::SeqCst), 1);
}
