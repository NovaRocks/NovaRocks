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

//! Observe original invocation geometry without entering an instance or funding a request.
use super::*;
use crate::source_custody_resources_tests::measured;
use arrow_array::{Array, ArrayRef, Int64Array, LargeListArray, new_empty_array};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
struct ProbeControl {
    calls: AtomicUsize,
    refusal: Option<(usize, KernelFailure)>,
}
impl KernelEvaluationControl for ProbeControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= crate::MAX_UNOBSERVED_KERNEL_WORK);
        let index = self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some((at, cause)) = &self.refusal
            && index == *at
        {
            return Err(cause.clone());
        }
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("request preparation must not wait");
    }
}

#[derive(Debug)]
struct UnreadArray(StringArray);
// SAFETY: Every buffer/lifetime operation delegates to the immutable
// canonical array. Panicking observations witness forbidden later reads.
unsafe impl Array for UnreadArray {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn to_data(&self) -> arrow_data::ArrayData {
        self.0.to_data()
    }
    fn into_data(self) -> arrow_data::ArrayData {
        self.0.into_data()
    }
    fn data_type(&self) -> &DataType {
        panic!("unreachable argument type read")
    }
    fn slice(&self, offset: usize, length: usize) -> ArrayRef {
        Arc::new(self.0.slice(offset, length))
    }
    fn len(&self) -> usize {
        panic!("unreachable argument length read")
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    fn offset(&self) -> usize {
        self.0.offset()
    }
    fn nulls(&self) -> Option<&arrow_buffer::NullBuffer> {
        self.0.nulls()
    }
    fn get_buffer_memory_size(&self) -> usize {
        self.0.get_buffer_memory_size()
    }
    fn get_array_memory_size(&self) -> usize {
        self.0.get_array_memory_size()
    }
}
fn ty(data_type: DataType, nullable: bool) -> novarocks_scalar_types::FunctionValueType {
    novarocks_scalar_types::FunctionValueType::new(data_type, nullable)
}

struct RequestHost {
    typed: AtomicUsize,
    opaque: AtomicUsize,
}
impl crate::opaque_memory::OpaqueAllocationHost for RequestHost {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        self.opaque.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
    fn release_opaque(&self, bytes: usize) {
        assert!(self.opaque.fetch_sub(bytes, Ordering::Relaxed) >= bytes);
    }
}
impl crate::AggregateStateAllocator for RequestHost {
    fn allocate(&self, layout: Layout) -> Result<std::ptr::NonNull<u8>, KernelFailure> {
        let pointer = std::ptr::NonNull::new(unsafe { std::alloc::alloc(layout) })
            .ok_or(KernelFailure::ResourceExhausted)?;
        self.typed.fetch_add(layout.size(), Ordering::Relaxed);
        Ok(pointer)
    }
    unsafe fn release(&self, pointer: std::ptr::NonNull<u8>, layout: Layout) {
        unsafe { std::alloc::dealloc(pointer.as_ptr(), layout) };
        assert!(self.typed.fetch_sub(layout.size(), Ordering::Relaxed) >= layout.size());
    }
    fn opaque_allocation_host(&self) -> Option<&dyn crate::opaque_memory::OpaqueAllocationHost> {
        Some(self)
    }
}

// Exercise the profile's exact owner check and the generic invocation
// latch without installing a whole-invocation SQL JSON_OBJECT.
#[derive(Debug)]
struct ProfileFixture {
    prepared: Arc<dyn crate::PreparedScalarKernel>,
    profile: WholeInvocationResourceProfile,
}
impl crate::PreparedInvocationScalarKernel for ProfileFixture {
    fn contract(&self) -> &Arc<crate::ScalarCallContract> {
        self.prepared.contract()
    }
    fn instance_retained_upper_bound(&self) -> usize {
        size_of::<ProfileInstance>() + self.prepared.instance_retained_upper_bound()
    }
    fn instance_inline_allocation_bytes(&self) -> usize {
        size_of::<ProfileInstance>() + self.prepared.instance_inline_allocation_bytes()
    }
    fn invocation_resource_profile(&self) -> Option<WholeInvocationResourceProfile> {
        Some(self.profile.clone())
    }
    fn create_instance_with_allocator(
        &self,
        host: Arc<dyn crate::AggregateStateAllocator>,
    ) -> Result<Box<dyn crate::InvocationScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(ProfileInstance(
            self.prepared.create_instance_with_allocator(Some(host))?,
        )))
    }
}
struct ProfileInstance(Box<dyn crate::ScalarKernelInstance>);
impl crate::InvocationScalarKernelInstance for ProfileInstance {
    fn evaluate<'a>(
        &mut self,
        input: crate::ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<crate::SelectedValues<'a>, crate::ScalarInvocationFailure> {
        self.0.evaluate(input, control).map_err(Into::into)
    }
    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.0.retained_bytes()
    }
}

fn prepare_profile_fixture() -> Arc<dyn crate::PreparedInvocationScalarKernel> {
    use crate::*;
    use novarocks_scalar_types::{
        CallProofScope, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
        ExpressionEffectContext, ExpressionUseId, SemanticParameters,
    };
    let catalog = crate::testkit::catalog_with_text_identity();
    let definition = catalog
        .definition("test_text_identity", FunctionKind::Scalar)
        .unwrap();
    let arguments = [FunctionArgument::Value {
        value_type: ty(DataType::Utf8, true),
        constant: None,
    }];
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let selected = Arc::new(
        definition
            .binding_resolver()
            .unwrap()
            .resolve(request, crate::binding_test_control())
            .unwrap(),
    );
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(41),
        region: EvaluationRegionId::new(7),
        demand: EvaluationDemand::Value,
    };
    let uses = [Some(ExpressionUseId::new(42))];
    let parameters = SemanticParameters::try_new([]).unwrap();
    let prepared = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses),
                function_id: definition.binding_declaration().unwrap().function_id(),
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                proof_scope: CallProofScope::Unconditional,
            },
            selected.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            crate::binding_test_control(),
        )
        .unwrap()
        .into_prepared();
    let PreparedPureKernel::Scalar(prepared) = prepared else {
        panic!("installed text identity must provide a selected scalar contract");
    };
    Arc::new_cyclic(|owner: &std::sync::Weak<ProfileFixture>| ProfileFixture {
        prepared,
        profile: WholeInvocationResourceProfile {
            source: WholeInvocationSource::JsonObject,
            prepared: owner.clone(),
        },
    })
}

#[test]
fn invocation_scalar_resources_public_ticket_cannot_author_a_different_prepared_owner() {
    #[derive(Debug)]
    struct ForeignPrepared {
        original: Arc<dyn crate::PreparedInvocationScalarKernel>,
        profile: WholeInvocationResourceProfile,
    }
    impl crate::PreparedInvocationScalarKernel for ForeignPrepared {
        fn contract(&self) -> &Arc<crate::ScalarCallContract> {
            self.original.contract()
        }
        fn instance_retained_upper_bound(&self) -> usize {
            self.original.instance_retained_upper_bound()
        }
        fn instance_inline_allocation_bytes(&self) -> usize {
            self.original.instance_inline_allocation_bytes()
        }
        fn invocation_resource_profile(&self) -> Option<WholeInvocationResourceProfile> {
            Some(self.profile.clone())
        }
        fn create_instance_with_allocator(
            &self,
            host: Arc<dyn crate::AggregateStateAllocator>,
        ) -> Result<Box<dyn crate::InvocationScalarKernelInstance>, KernelFailure> {
            self.original.create_instance_with_allocator(host)
        }
    }
    let original = prepare_profile_fixture();
    let profile = original.invocation_resource_profile().unwrap();
    let foreign: Arc<dyn crate::PreparedInvocationScalarKernel> = Arc::new(ForeignPrepared {
        original,
        profile: profile.clone(),
    });
    let host = Arc::new(RequestHost {
        typed: AtomicUsize::new(0),
        opaque: AtomicUsize::new(0),
    });
    let instance = crate::InvocationScalarEvaluationInstance::instantiate_with_allocator(
        foreign,
        Some(host.clone()),
    )
    .unwrap();
    let poison: ArrayRef = Arc::new(UnreadArray(StringArray::from(vec!["unread"])));
    let control = ProbeControl::default();
    let (result, requests) = measured(|| {
        instance
            .invocation_resource_profile()
            .unwrap()
            .requests_for(
                &instance,
                Selection::all(usize::MAX),
                &[EvaluatedArgument::Column(&poison)],
                ScalarInvocationActivation::Activated,
                &control,
            )
    });
    assert_eq!(
        result,
        Err(InvocationPreparationFailure::Source(
            ScalarResourceError::Invariant(
                "whole-invocation profile differs from its exact prepared instance",
            )
        ))
    );
    assert_eq!(requests, (0, 0, 0, 0));
    assert_eq!(control.calls.load(Ordering::Relaxed), 0);
    assert!(!instance.is_failed());
    drop(instance);
    assert_eq!(host.typed.load(Ordering::Relaxed), 0);
    assert_eq!(host.opaque.load(Ordering::Relaxed), 0);
}

#[test]
fn invocation_scalar_resources_public_profile_preserves_early_failure_and_latch() {
    let prepared = prepare_profile_fixture();
    let profile = prepared.invocation_resource_profile().unwrap();
    let prefix = profile.preparation_prefix();
    assert_eq!(
        (prefix.bytes(), prefix.requests(), prefix.peak_bytes()),
        (512, 1, 512)
    );
    assert!(!prefix.requires_host_callback());
    let host = Arc::new(RequestHost {
        typed: AtomicUsize::new(0),
        opaque: AtomicUsize::new(0),
    });
    let mut instance = crate::InvocationScalarEvaluationInstance::instantiate_with_allocator(
        prepared,
        Some(host.clone()),
    )
    .unwrap();
    let poison: ArrayRef = Arc::new(UnreadArray(StringArray::from(vec!["unread"])));
    let arguments = [EvaluatedArgument::Column(&poison)];
    let control = ProbeControl::default();
    let selection = Selection::all(usize::MAX);
    let (facts, requests) = measured(|| {
        profile.requests_for(
            &instance,
            selection,
            &arguments,
            ScalarInvocationActivation::ValidateOnly,
            &control,
        )
    });
    let facts = facts.unwrap();
    assert_eq!(requests, (0, 0, 0, 0));
    assert_eq!((facts.bytes(), facts.requests()), (512, 1));
    assert!(!facts.requires_host_callback());
    assert!(!instance.is_failed());
    assert_eq!(control.calls.load(Ordering::Relaxed), 0);
    assert!(matches!(instance.evaluate(selection, &arguments,
        ScalarInvocationActivation::ValidateOnly, &control),
        Err(crate::ScalarInvocationFailure::Kernel(KernelFailure::InvalidProgram(ref cause)))
        if cause.message() == "nonempty scalar demand cannot be validation-only"));
    assert!(instance.is_failed());
    let facts = profile
        .requests_for(
            &instance,
            selection,
            &arguments,
            ScalarInvocationActivation::Activated,
            &control,
        )
        .unwrap();
    assert_eq!(
        (facts.bytes(), facts.requests(), facts.peak_bytes()),
        (0, 0, 0)
    );
    assert!(!facts.requires_host_callback());
    assert_eq!(control.calls.load(Ordering::Relaxed), 0);
    drop(instance);
    assert_eq!(host.typed.load(Ordering::Relaxed), 0);
    assert_eq!(host.opaque.load(Ordering::Relaxed), 0);
}

#[test]
fn invocation_scalar_resources_public_profile_refusal_does_not_call_or_fail_instance() {
    let prepared = prepare_profile_fixture();
    let host = Arc::new(RequestHost {
        typed: AtomicUsize::new(0),
        opaque: AtomicUsize::new(0),
    });
    let mut instance = crate::InvocationScalarEvaluationInstance::instantiate_with_allocator(
        prepared,
        Some(host.clone()),
    )
    .unwrap();
    let profile = instance.invocation_resource_profile().unwrap();
    let key: ArrayRef = Arc::new(StringArray::from(vec!["key"]));
    let arguments = [EvaluatedArgument::Column(&key)];
    let control = ProbeControl {
        refusal: Some((0, KernelFailure::DeadlineExceeded)),
        ..Default::default()
    };
    assert_eq!(
        profile.requests_for(
            &instance,
            Selection::all(1),
            &arguments,
            ScalarInvocationActivation::Activated,
            &control
        ),
        Err(InvocationPreparationFailure::Kernel(
            KernelFailure::DeadlineExceeded
        ))
    );
    assert!(!instance.is_failed());
    let output = instance
        .evaluate(
            Selection::all(1),
            &arguments,
            ScalarInvocationActivation::Activated,
            &ProbeControl::default(),
        )
        .unwrap();
    let text = output
        .values()
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
        .unwrap();
    assert_eq!(text.value(0), "key");
    drop(output);
    drop(instance);
    assert_eq!(host.typed.load(Ordering::Relaxed), 0);
    assert_eq!(host.opaque.load(Ordering::Relaxed), 0);
}

#[test]
fn invocation_scalar_resources_source_arithmetic_is_distinct_from_same_kernel_callback() {
    let full = AllocationGeometry {
        requested_bytes: usize::MAX,
        requests: 1,
        peak_bytes: 0,
    };
    assert!(matches!(
        source_sum(full, AllocationGeometry::exact(1)),
        Err(InvocationPreparationFailure::Source(
            ScalarResourceError::Arithmetic
        ))
    ));
    assert_eq!(preparation_prefix_geometry().requests, 1);
    assert_eq!(
        preparation_prefix_geometry().requested_bytes,
        crate::MAX_ROW_ERROR_MESSAGE_BYTES
    );
    let poison: ArrayRef = Arc::new(UnreadArray(StringArray::from(vec!["unread"])));
    assert_eq!(
        json_object_invocation_resources(
            true,
            ScalarInvocationActivation::Activated,
            &[ty(DataType::Utf8, true)],
            &[EvaluatedArgument::Column(&poison)],
            Selection::all(usize::MAX),
            &ProbeControl::default()
        )
        .unwrap()
        .geometry,
        AllocationGeometry::default()
    );
    let input: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let control = ProbeControl {
        refusal: Some((0, KernelFailure::ResourceExhausted)),
        ..Default::default()
    };
    assert!(matches!(
        json_object_invocation_resources(
            false,
            ScalarInvocationActivation::Activated,
            &[ty(DataType::Int64, true)],
            &[EvaluatedArgument::Column(&input)],
            Selection::all(1),
            &control
        ),
        Err(InvocationPreparationFailure::Kernel(
            KernelFailure::ResourceExhausted
        ))
    ));
}

#[test]
fn invocation_scalar_resources_early_paths_read_no_arrays_or_giant_selection_rows() {
    let poison: ArrayRef = Arc::new(UnreadArray(StringArray::from(vec!["unread"])));
    let expected = [ty(DataType::Utf8, true)];
    let args = [EvaluatedArgument::Column(&poison)];
    for (failed, activation, types, arguments) in [
        (
            true,
            ScalarInvocationActivation::Activated,
            expected.as_slice(),
            args.as_slice(),
        ),
        (
            false,
            ScalarInvocationActivation::ValidateOnly,
            expected.as_slice(),
            args.as_slice(),
        ),
        (
            false,
            ScalarInvocationActivation::Activated,
            expected.as_slice(),
            &[],
        ),
    ] {
        let control = ProbeControl::default();
        let (result, actual) = measured(|| {
            invocation_input_resources(
                failed,
                activation,
                types,
                arguments,
                Selection::all(usize::MAX),
                &control,
            )
        });
        let result = result.unwrap();
        assert_eq!(result.path, InvocationRequestPath::EarlyFailure);
        assert_eq!(result.metadata, AllocationGeometry::default());
        assert_eq!(control.calls.load(Ordering::Relaxed), 0);
        assert_eq!(actual, (0, 0, 0, 0));
    }
}

#[test]
fn invocation_scalar_resources_first_bad_argument_stops_later_reads_and_preserves_error() {
    let poison: ArrayRef = Arc::new(UnreadArray(StringArray::from(vec!["unread"])));
    let short: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let wrong: ArrayRef = Arc::new(StringArray::from(vec![
        "huge".repeat(32_768),
        "type".into(),
    ]));
    let null: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7)]));
    let expected = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    for (first, contract, message) in [
        (
            &short,
            Some(crate::EvaluationContractError::ArgumentLength),
            "",
        ),
        (
            &wrong,
            None,
            "evaluated argument differs from its exact selected type",
        ),
        (
            &null,
            None,
            "non-null argument contains a selected SQL NULL",
        ),
    ] {
        let args = [
            EvaluatedArgument::Column(first),
            EvaluatedArgument::Column(&poison),
        ];
        let control = ProbeControl::default();
        let (result, actual) = measured(|| {
            invocation_input_resources(
                false,
                ScalarInvocationActivation::Activated,
                &expected,
                &args,
                Selection::all(2),
                &control,
            )
        });
        assert_eq!(result.unwrap().path, InvocationRequestPath::ArgumentFailure);
        assert_eq!(actual, (0, 0, 0, 0));
        // Execute the original validation owner after numerical selection.
        // The later poisoned argument remains unreachable there too.
        let original: Result<(), KernelFailure> =
            args.iter().zip(&expected).try_for_each(|(arg, expected)| {
                crate::kernel_input::validate_argument_observed(
                    *arg,
                    Selection::all(2),
                    expected,
                    &ProbeControl::default(),
                )
            });
        let cause = original.unwrap_err();
        if let Some(contract) = contract {
            crate::kernel_control::test_contract::exact(&cause, contract);
        } else {
            assert!(
                matches!(cause, KernelFailure::InvalidProgram(ref diagnostic)
                if diagnostic.message() == message)
            );
        }
    }
}

#[test]
fn invocation_scalar_resources_metadata_counts_shared_field_occurrences_and_original_requests() {
    let control = ProbeControl::default();
    let metadata: std::collections::HashMap<String, String> = (0..129)
        .map(|i| (format!("key{i}"), format!("value{i}")))
        .collect();
    let field = Arc::new(Field::new("shared", DataType::Int64, true).with_metadata(metadata));
    let once = DataType::Struct(vec![field.clone()].into());
    let twice = DataType::Struct(vec![field.clone(), field].into());
    let (bound, preparation) = measured(|| argument_metadata_geometry(&twice, &control));
    assert_eq!(preparation, (0, 0, 0, 0));
    let bound = bound.unwrap();
    let single = argument_metadata_geometry(&once, &control).unwrap();
    assert_eq!(bound, single.plus(single).unwrap());
    assert!(single.requested_bytes >= 129 * size_of::<(&str, &str)>());
    assert!(single.requests > 0);
    let (equal, actual) = measured(|| {
        novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
            &twice,
            &twice,
            || control.checkpoint(1),
        )
    });
    assert!(equal.unwrap());
    assert_eq!(actual, (0, 0, 0, 0));
}

#[test]
fn invocation_scalar_resources_selected_domain_errors_and_empty_activation_remain_distinct() {
    let array: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(8)]));
    let left = Selection::try_sparse(10, &[2, 8]).unwrap();
    let right = Selection::try_sparse(10, &[3, 8]).unwrap();
    let errors = vec![crate::RowDataError::new(0, "unresolved")].into_boxed_slice();
    let selected =
        crate::SelectedValues::try_new(left, &DataType::Int64, array.clone(), errors).unwrap();
    let expected = [ty(DataType::Int64, true)];
    for selection in [left, right] {
        let result = invocation_input_resources(
            false,
            ScalarInvocationActivation::Activated,
            &expected,
            &[EvaluatedArgument::SelectedColumn(&selected)],
            selection,
            &ProbeControl::default(),
        )
        .unwrap();
        assert_eq!(result.path, InvocationRequestPath::ArgumentFailure);
    }
    let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
    let args = [EvaluatedArgument::Column(&empty)];
    for (activation, path) in [
        (
            ScalarInvocationActivation::Activated,
            InvocationRequestPath::Activated,
        ),
        (
            ScalarInvocationActivation::ValidateOnly,
            InvocationRequestPath::ValidateOnlyEmpty,
        ),
    ] {
        assert_eq!(
            invocation_input_resources(
                false,
                activation,
                &expected,
                &args,
                Selection::all(0),
                &ProbeControl::default()
            )
            .unwrap()
            .path,
            path
        );
    }
}

#[test]
fn invocation_scalar_resources_callback_causes_are_not_ordinary_argument_failures() {
    let mut values = vec![Some(7); 512];
    values.push(None);
    let array: ArrayRef = Arc::new(Int64Array::from(values));
    let expected = [ty(DataType::Int64, false)];
    let args = [EvaluatedArgument::Column(&array)];
    let success = ProbeControl::default();
    assert_eq!(
        invocation_input_resources(
            false,
            ScalarInvocationActivation::Activated,
            &expected,
            &args,
            Selection::all(513),
            &success
        )
        .unwrap()
        .path,
        InvocationRequestPath::ArgumentFailure
    );
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::ResourceExhausted,
        KernelFailure::Internal(crate::KernelDiagnostic::new("original callback")),
        KernelFailure::InvalidProgram(crate::KernelDiagnostic::new("original callback")),
    ] {
        for at in 0..success.calls.load(Ordering::Relaxed) {
            let control = ProbeControl {
                refusal: Some((at, cause.clone())),
                ..Default::default()
            };
            assert!(matches!(invocation_input_resources(false,
                ScalarInvocationActivation::Activated, &expected, &args,
                Selection::all(513), &control),
                Err(InvocationPreparationFailure::Kernel(ref error)) if error == &cause));
            assert_eq!(control.calls.load(Ordering::Relaxed), at + 1);
        }
    }
}

#[test]
fn invocation_scalar_resources_constant_reuses_root_identity_nullability_and_pool_ordinal() {
    use novarocks_scalar_types::{CompilePhase, FunctionValueType, ValueLogicalType};
    let array: ArrayRef = Arc::new(crate::json_value::test_array(&[None, Some("{}")]));
    let actual = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let field = Arc::new(actual.try_to_field("checked-json").unwrap());
    let pool = crate::ConstantPool::try_new(
        field,
        actual.clone(),
        array.to_data(),
        novarocks_constant_types::ConstantValidation::bounded(
            novarocks_constant_types::ConstantPolicy {
                max_rows: 2,
                max_array_nodes: 8,
                max_logical_elements: 16,
                max_retained_buffer_bytes: 4096,
                max_type_depth: 8,
                max_type_nodes: 16,
                max_dictionary_depth: 2,
                max_metadata_bytes: 4096,
                max_library_validation_work: 65536,
                max_library_validation_bytes: 65536,
            },
        ),
        CompilePhase::Validate,
        crate::binding_test_control(),
    )
    .unwrap();
    let value = pool.value(1).unwrap();
    let selection = Selection::try_sparse(1000, &[3, 67, 999]).unwrap();
    let mut nonnullable = actual.clone();
    nonnullable = nonnullable.with_nullable(false).unwrap();
    for expected in [ty(DataType::LargeBinary, true), nonnullable] {
        let resources = invocation_input_resources(
            false,
            ScalarInvocationActivation::Activated,
            std::slice::from_ref(&expected),
            &[EvaluatedArgument::Constant(&value)],
            selection,
            &ProbeControl::default(),
        )
        .unwrap();
        assert_eq!(resources.path, InvocationRequestPath::ArgumentFailure);
        assert!(matches!(crate::kernel_input::validate_argument_observed(
            EvaluatedArgument::Constant(&value), selection, &expected, &ProbeControl::default()),
            Err(KernelFailure::InvalidProgram(ref message)) if message.message() ==
            "constant argument differs from its exact logical type or nullability"));
    }
    assert_eq!(
        invocation_input_resources(
            false,
            ScalarInvocationActivation::Activated,
            &[actual],
            &[EvaluatedArgument::Constant(&value)],
            selection,
            &ProbeControl::default()
        )
        .unwrap()
        .path,
        InvocationRequestPath::Activated
    );
}

#[test]
fn invocation_scalar_resources_empty_constructor_covers_original_global_requests() {
    let (bound, preparation) = measured(validate_only_utf8_geometry);
    assert_eq!(preparation, (0, 0, 0, 0));
    let bound = bound.unwrap();
    let (array, actual) = measured(|| new_empty_array(&DataType::Utf8));
    assert_eq!(array.data_type(), &DataType::Utf8);
    assert_eq!(array.len(), 0);
    assert!(actual.0 > 0 && actual.1 > 0);
    let expected = size_of::<i32>()
        + 2 * size_of::<Buffer>()
        + 15 * size_of::<usize>()
        + size_of::<StringArray>()
        + 2 * size_of::<BufferSpec>();
    assert_eq!(bound.requested_bytes, expected);
    assert_eq!(bound.peak_bytes, expected);
    assert_eq!(bound.requests, 7);
    assert!(actual.0 >= actual.2 && actual.2 >= actual.3);
    drop(array);
}

#[test]
fn invocation_scalar_resources_body_and_contract_error_stay_within_actual_requests() {
    let unsupported: ArrayRef = Arc::new(LargeListArray::new(
        Arc::new(Field::new("field\0µ".repeat(1024), DataType::Utf8, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 0])),
        Arc::new(StringArray::from(Vec::<&str>::new())),
        None,
    ));
    let inputs = [
        vec![
            Arc::new(StringArray::from(vec!["key"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["{\"z\":[2,1],\"a\":\"µ\"}"])),
        ],
        vec![unsupported],
    ];
    for arguments in inputs {
        let selection = Selection::all(1);
        let control = crate::source_custody_direct_tests::Control::default();
        let mut resources = crate::json_object_resources::JsonObjectBatchResources::default();
        let (bound, preparation) = measured(|| {
            resources.add_row(arguments.as_slice(), 0, 0, &control)?;
            resources.body_and_data_geometry(1)
        });
        assert_eq!(preparation, (0, 0, 0, 0));
        let bound = bound.unwrap();
        let (result, actual) =
            measured(|| crate::json_object_core::evaluate_original(&arguments, selection));
        assert!(actual.0 > 0 && actual.1 > 0);
        assert!(actual.0 >= actual.2 && actual.2 >= actual.3);
        assert!(bound.requests > 0 && bound.requested_bytes >= bound.peak_bytes);
        assert_eq!(result.is_err(), arguments.len() == 1);
        if let Err(cause) = &result {
            assert_eq!(
                novarocks_failure_types::FailureProjection::failure_fact(cause).class(),
                novarocks_failure_types::FailureClass::Invariant
            );
            let message = cause.to_string();
            assert!(message.len() <= crate::MAX_ROW_ERROR_MESSAGE_BYTES);
            assert!(message.starts_with("unsupported scalar type: LargeList"));
        }
        drop(result);
    }
}
