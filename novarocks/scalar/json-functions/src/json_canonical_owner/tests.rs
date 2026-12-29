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
//! Check the exact private prepared owner, journal lifetime and retained key alias.
use super::*;
use arrow_array::{ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray};
use arrow_schema::DataType;
use novarocks_functions::opaque_memory::OpaqueAllocationHost;
use novarocks_functions::testkit::checked_evaluation::CheckedInvocation;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionResultType, FunctionValueType,
    InvocationScalarEvaluationInstance, ScopedExpressionEffects, Selection,
    specialize_invocation_scalar,
};
use novarocks_scalar_types::{
    DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId, ExpressionEffectContext,
    ExpressionUseId, SemanticParameters, ValueLogicalType,
};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
};
fn owner(name: &str) -> JsonCanonicalOwner {
    match name {
        FUNCTION_NAME => super::owner(
            name,
            DataType::Binary,
            "builtin.scalar/__json_canonical_key/selected-v2",
        ),
        VIEW_FUNCTION_NAME => super::owner(
            name,
            DataType::BinaryView,
            "builtin.scalar/__json_canonical_key_view/selected-v1",
        ),
        _ => panic!("unknown projection"),
    }
    .unwrap()
}
fn args(nullable: bool, logical: ValueLogicalType) -> [FunctionArgument; 1] {
    [FunctionArgument::Value {
        value_type: FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            nullable,
            logical,
        )
        .unwrap(),
        constant: None,
    }]
}
fn request(args: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments: args,
        logical_argument_count: args.len(),
        expected_result_type: None,
    }
}
#[derive(Default)]
struct Host {
    owned: AtomicUsize,
    opaque: AtomicUsize,
}
impl novarocks_functions::AggregateStateAllocator for Host {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        let p = NonNull::new(unsafe { std::alloc::alloc(layout) })
            .ok_or(KernelFailure::ResourceExhausted)?;
        self.owned.fetch_add(layout.size(), Ordering::SeqCst);
        Ok(p)
    }
    unsafe fn release(&self, p: NonNull<u8>, layout: Layout) {
        self.owned.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { std::alloc::dealloc(p.as_ptr(), layout) };
    }
}
impl OpaqueAllocationHost for Host {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        self.opaque.fetch_add(bytes, Ordering::SeqCst);
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        let before = self.opaque.fetch_sub(bytes, Ordering::SeqCst);
        assert!(before >= bytes);
    }
}
struct Control;
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("JSON canonicalizer does not wait")
    }
}
fn instance(name: &str, host: Arc<Host>) -> InvocationScalarEvaluationInstance {
    instance_for(name, true, host)
}
fn instance_for(name: &str, nullable: bool, host: Arc<Host>) -> InvocationScalarEvaluationInstance {
    let owner = owner(name);
    let args = args(nullable, ValueLogicalType::Json);
    let control = novarocks_functions::binding_test_control();
    let selected = Arc::new(owner.resolve(request(&args), control).unwrap());
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(41),
        region: EvaluationRegionId::new(7),
        demand: EvaluationDemand::Value,
    };
    let parameters = SemanticParameters::try_new([]).unwrap();
    let uses = [Some(ExpressionUseId::new(42))];
    let specialized = specialize_invocation_scalar(
        &owner,
        CallEffectInput {
            context: context.into(),
            argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&uses),
            function_id: owner.declaration.function_id(),
            kind: FunctionKind::Scalar,
            selected: &selected,
            request: request(&args),
            environment: &[],
            parameters: &parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Unconditional,
        },
        selected.clone(),
        ScopedExpressionEffects::pure_value(context),
        control,
    )
    .unwrap();
    let effects = specialized.effects().for_use(context).unwrap();
    assert!(effects.may_raise_invocation_data);
    assert!(!effects.permits_boolean_reordering());
    assert!(!effects.permits_earlier_evaluation());
    InvocationScalarEvaluationInstance::instantiate_with_allocator(
        specialized.into_prepared(),
        Some(host),
    )
    .unwrap()
}
#[test]
fn canonical_key_hidden_exact_json_profile_and_nullability() {
    use novarocks_functions::json_canonical::{FUNCTION_NAME, VIEW_FUNCTION_NAME};

    let catalogue = novarocks_functions::testkit::bundle_metadata(&[&crate::JsonFunctions]);
    let control = novarocks_functions::binding_test_control();
    for (name, carrier) in [
        (FUNCTION_NAME, DataType::Binary),
        (VIEW_FUNCTION_NAME, DataType::BinaryView),
    ] {
        let owner = owner(name);
        assert_eq!(
            catalogue
                .definition_by_id(owner.declaration.function_id())
                .unwrap()
                .visibility(),
            FunctionVisibility::Hidden
        );
        for nullable in [false, true] {
            let args = args(nullable, ValueLogicalType::Json);
            assert!(matches!(
                catalogue.resolve_bound_user(name, FunctionKind::Scalar, request(&args), control),
                Err(FunctionBindingError::HiddenFunction)
            ));
            let binding = catalogue
                .resolve_bound_trusted(name, FunctionKind::Scalar, request(&args), control)
                .unwrap();
            let FunctionResultType::Scalar(result) = binding.selected.result_type else {
                panic!("scalar result")
            };
            assert_eq!(result.data_type(), &carrier);
            assert_eq!(result.logical_type(), ValueLogicalType::Physical);
            assert_eq!(result.nullable(), nullable);
        }
        let physical = args(true, ValueLogicalType::Physical);
        assert!(
            catalogue
                .resolve_bound_trusted(name, FunctionKind::Scalar, request(&physical), control)
                .is_err()
        );
    }
}
#[test]
fn canonical_selected_sparse_and_last_buffer_alias_keep_original_host() {
    let host = Arc::new(Host::default());
    let mut kernel = instance(
        novarocks_functions::json_canonical::FUNCTION_NAME,
        host.clone(),
    );
    let source: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(b"unselected invalid".as_slice()),
        Some(b"\x02\x20".as_slice()),
        None,
        Some(b"\x02\x4A\x01\x00\x00\x00".as_slice()),
    ]));
    let rows = [1, 2, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let arguments = [EvaluatedArgument::Column(&source)];
    let out = kernel
        .evaluate_checked(
            selection,
            &arguments,
            novarocks_functions::ScalarInvocationActivation::Activated,
            &Control,
        )
        .unwrap();
    let array = out.values().as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(
        array.iter().collect::<Vec<_>>(),
        vec![
            Some(b"\x00".as_slice()),
            None,
            Some(b"\x04\x00\x00\x00\x00\x00\x01\x01".as_slice())
        ]
    );
    let alias = array.values().clone();
    drop(out);
    drop(kernel);
    assert!(host.opaque.load(Ordering::SeqCst) > 0);
    drop(alias);
    assert_eq!(host.opaque.load(Ordering::SeqCst), 0);
    assert_eq!(host.owned.load(Ordering::SeqCst), 0);
}

#[test]
fn required_documents_deliver_required_keys_in_both_layouts() {
    use novarocks_functions::json_canonical::{FUNCTION_NAME, VIEW_FUNCTION_NAME};

    let source: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        b"\x02\x20".as_slice(),
        b"\x02\x4A\x01\x00\x00\x00".as_slice(),
    ]));
    let arguments = [EvaluatedArgument::Column(&source)];
    for name in [FUNCTION_NAME, VIEW_FUNCTION_NAME] {
        let mut kernel = instance_for(name, false, Arc::new(Host::default()));
        assert!(!kernel.contract().result_type().nullable());
        let output = kernel
            .evaluate_checked(
                Selection::all(2),
                &arguments,
                novarocks_functions::ScalarInvocationActivation::Activated,
                &Control,
            )
            .unwrap();
        assert!(output.errors().is_empty());
        assert_eq!(output.values().null_count(), 0);
    }
}

#[test]
fn canonical_view_matches_binary_and_keeps_the_long_key_backing_charged() {
    use novarocks_functions::json_canonical::{FUNCTION_NAME, VIEW_FUNCTION_NAME};

    let host = Arc::new(Host::default());
    let mut binary = instance(FUNCTION_NAME, host.clone());
    let mut view = instance(VIEW_FUNCTION_NAME, host.clone());
    let long_json = [
        [novarocks_functions::json_value::VERSION, 0x44, 0x10].as_slice(),
        b"abcdefghijklmnop",
    ]
    .concat();
    let source: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(b"unselected invalid".as_slice()),
        Some(long_json.as_slice()),
        None,
    ]));
    let selection = Selection::try_sparse(3, &[1, 2]).unwrap();
    let arguments = [EvaluatedArgument::Column(&source)];
    let binary_out = binary
        .evaluate_checked(
            selection,
            &arguments,
            novarocks_functions::ScalarInvocationActivation::Activated,
            &Control,
        )
        .unwrap();
    let view_out = view
        .evaluate_checked(
            selection,
            &arguments,
            novarocks_functions::ScalarInvocationActivation::Activated,
            &Control,
        )
        .unwrap();
    let expected = binary_out
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let actual = view_out
        .values()
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap();
    assert!(actual.value(0).len() > 12);
    assert!(actual.iter().eq(expected.iter()));
    let backing = actual.data_buffers()[0].clone();
    drop(view_out);
    drop(binary_out);
    drop(view);
    drop(binary);
    assert!(host.opaque.load(Ordering::SeqCst) > 0);
    drop(backing);
    assert_eq!(host.opaque.load(Ordering::SeqCst), 0);
    assert_eq!(host.owned.load(Ordering::SeqCst), 0);
}

#[test]
fn canonical_invalid_json_preserves_invariant_and_failed_instance_lifecycle() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let host = Arc::new(Host::default());
    let mut kernel = instance(
        novarocks_functions::json_canonical::FUNCTION_NAME,
        host.clone(),
    );
    let source: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(b"not JSON".as_slice())]));
    let failure = kernel
        .evaluate(
            Selection::all(1),
            &[EvaluatedArgument::Column(&source)],
            novarocks_functions::ScalarInvocationActivation::Activated,
            &Control,
        )
        .unwrap_err();
    let novarocks_functions::ScalarInvocationFailure::Kernel(cause) = &failure else {
        panic!("canonical malformed JSON preserves its original invariant failure");
    };
    assert_eq!(cause.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(
        kernel
            .evaluate(
                Selection::all(1),
                &[EvaluatedArgument::Column(&source)],
                novarocks_functions::ScalarInvocationActivation::Activated,
                &Control
            )
            .unwrap_err(),
        novarocks_functions::ScalarInvocationFailure::Kernel(KernelFailure::InstanceFailed)
    );
    drop(kernel);
    drop(failure);
    assert_eq!(host.opaque.load(Ordering::SeqCst), 0);
    assert_eq!(host.owned.load(Ordering::SeqCst), 0);
}

#[test]
fn direct_helper_retains_the_host_journal_with_the_key() {
    let host = Arc::new(Host::default());
    let key = novarocks_functions::json_canonical::normalize_json_key(
        b"\x02\x20",
        host.clone(),
        &Control,
    )
    .unwrap();
    assert!(
        host.owned.load(Ordering::SeqCst)
            >= novarocks_functions::aggregate_host_allocator::HostAggregateAllocator::metadata_allocation_bytes()
    );
    assert_eq!(host.opaque.load(Ordering::SeqCst), 0);
    drop(key);
    assert_eq!(host.opaque.load(Ordering::SeqCst), 0);
    assert_eq!(host.owned.load(Ordering::SeqCst), 0);
}
#[test]
fn opaque_journal_refusal_precedes_first_owned_allocation_and_preserves_cause() {
    struct Refuse;
    impl novarocks_functions::AggregateStateAllocator for Refuse {
        fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
            Some(self)
        }
        fn allocate(&self, _: Layout) -> Result<NonNull<u8>, KernelFailure> {
            panic!("owned allocation must not precede refused journal admission")
        }
        unsafe fn release(&self, _: NonNull<u8>, _: Layout) {
            panic!("no allocation was admitted")
        }
    }
    impl OpaqueAllocationHost for Refuse {
        fn reserve_opaque(&self, _: usize) -> Result<(), KernelFailure> {
            Err(KernelFailure::DeadlineExceeded)
        }
        fn release_opaque(&self, bytes: usize) {
            assert_eq!(bytes, 0, "refused journal was not admitted");
        }
    }
    let host: Arc<dyn novarocks_functions::AggregateStateAllocator> = Arc::new(Refuse);
    assert!(matches!(
        novarocks_functions::json_canonical::normalize_json_key(
            b"\x02\x20",
            host.clone(),
            &Control
        ),
        Err(KernelFailure::DeadlineExceeded)
    ));
}
