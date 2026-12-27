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

//! Exercise creator failures during private construction and work completion.

use super::*;
use novarocks_scalar_types::{
    CompilePhase, PureCompileControl, ValueTypeStorageHold, ValueTypeStorageLifetime,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
struct Control(AtomicBool);
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        if self.0.load(Ordering::SeqCst) {
            Err(CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}
#[derive(Debug, Eq, PartialEq)]
struct Refusal(u32);
#[test]
fn typed_layout_creator_refusal_is_not_replaced_by_later_control() {
    let control = Control(AtomicBool::new(false));
    let mut request = |_: Layout| {
        control.0.store(true, Ordering::SeqCst);
        Err(Refusal(73))
    };
    let mut opaque = |_: usize| Ok::<_, Refusal>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    assert!(matches!(
        crate::typed_layout::TypedLayoutBuilder::new_with_creation(1, &mut work, &mut creation),
        Err(LayoutCreationFailure::Creator(Refusal(73)))
    ));
}
#[test]
fn typed_array_resource_refusal_precedes_later_compilation_control() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_functions::array_projection::{ArrayProjectionFailure, ArrayProjectionOperation};
    for original in [
        ArrayProjectionFailure::ValueType(novarocks_scalar_types::ValueTypeError::TooDeep),
        ArrayProjectionFailure::RequestArithmetic,
        ArrayProjectionFailure::Arrow {
            operation: ArrayProjectionOperation::RebuildArray,
            source: arrow_schema::ArrowError::MemoryError("original array request".into()),
        },
    ] {
        let expected = original.failure_fact();
        assert_eq!(expected.class(), FailureClass::Resource);
        let control = Control(AtomicBool::new(false));
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        work.step().unwrap();
        control.0.store(true, Ordering::SeqCst);
        let result: Result<(), FragmentCreationError<Refusal>> = finish_attempt(
            Err(FragmentCompileError::ArrayProjection(original).into()),
            work,
        );
        let Err(FragmentCreationError::Compile(FragmentCompileError::ArrayProjection(cause))) =
            result
        else {
            panic!("a later footer must not replace the originating array refusal: {result:?}");
        };
        assert_eq!(cause.failure_fact(), expected);
    }
}
struct Hold(Arc<AtomicUsize>);
impl ValueTypeStorageHold for Hold {}
impl Drop for Hold {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn independently_retained_compiled_layout_keeps_its_real_new_creation_hold() {
    let drops = Arc::new(AtomicUsize::new(0));
    let control = Control(AtomicBool::new(false));
    let mut request = |_: Layout| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::held(Arc::new(Hold(drops.clone()))),
        &mut request,
        &mut opaque,
    );
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let mut builder =
        crate::typed_layout::TypedLayoutBuilder::new_with_creation(1, &mut work, &mut creation)
            .unwrap();
    builder
        .push_with_creation(
            &novarocks_scalar_types::FunctionValueType::new(arrow_schema::DataType::Int64, false),
            "v".to_owned(),
            &mut work,
            &mut creation,
        )
        .unwrap();
    let layout = builder
        .finish_with_creation(
            &[novarocks_local_program::SlotId::new(1)],
            &mut work,
            &mut creation,
        )
        .unwrap();
    let cloned = layout.clone();
    drop(layout);
    drop(creation);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert_eq!(
        cloned.value_binding_at(0).unwrap().data_type(),
        &arrow_schema::DataType::Int64
    );
    drop(cloned);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
#[test]
fn expression_type_backing_request_refusal_has_no_control_tail() {
    let control = Control(AtomicBool::new(false));
    let mut request = |_: Layout| {
        control.0.store(true, Ordering::SeqCst);
        Err(Refusal(79))
    };
    let mut opaque = |_: usize| Ok::<(), Refusal>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let mut types = Vec::<novarocks_scalar_types::FunctionArgumentType>::new();
    assert!(matches!(
        reserve_vec(&mut types, 1, Some(&mut creation), &mut work),
        Err(FragmentCreationError::Creator(Refusal(79)))
    ));
    assert!(types.is_empty());
    assert_eq!(types.capacity(), 0);
}
