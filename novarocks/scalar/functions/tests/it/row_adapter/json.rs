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

use super::*;
use arrow_array::{LargeBinaryArray, NullArray, StringArray, StringViewArray};
use novarocks_functions::{
    authoring::row::{
        Bytes, Json, JsonArray, JsonBinary, JsonPairs, JsonScalar, JsonScalarValue, JsonText,
        RowInputs, RowOutput, Text,
    },
    json_value::JsonWork,
    testkit::{ControlEvent, EvaluationRecorder},
};
use novarocks_scalar_types::{Number, ValueLogicalType};

const NULL: &[u8] = &[2, 32];
const TRUE: &[u8] = &[2, 66, 1];

fn document() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Json)
        .unwrap()
}

fn allocator() -> Arc<CountingAllocator> {
    Arc::new(CountingAllocator::new(1024 * 1024))
}

macro_rules! body {
    ($name:ident, $input:ty, $output:ty, |$value:ident, $out:ident, $work:ident| $body:block) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $input;
            type Output = $output;
            type State = ();

            fn prepare(&self, _: &ScalarCallContract, _: FunctionBindingRequest<'_>, _: &dyn PureCompileControl) -> Result<(), KernelFailure> {
                Ok(())
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self, _: &(),
                $value: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $out: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                $work: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> $body
        }
    };
}

body!(StrictText, JsonText, Json, |value, out, work| {
    assert_eq!(value.expect("strict text"), "null");
    let mut scope = work.json()?;
    let bytes = novarocks_functions::json_value::parse("null", &mut scope).unwrap();
    out.append(&bytes)?;
    Ok(RowResult::Value(()))
});

body!(NumberInput, JsonScalar, Json, |value, out, _work| {
    let JsonScalarValue::Number(number) = value.expect("strict scalar") else {
        panic!("NUMBER lost its domain");
    };
    assert_eq!(number.to_string(), "42");
    out.append(TRUE)?;
    Ok(RowResult::Value(()))
});

#[test]
fn strict_unknown_skips_the_body_and_json_number_keeps_its_domain() {
    let text = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Json),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        StrictText,
    );
    let number = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Json),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        NumberInput,
    );
    for catalog in [&text, &number] {
        let input: ArrayRef = Arc::new(NullArray::new(4));
        let mut call = instantiate(
            catalog,
            &[FunctionValueType::new(DataType::Null, true)],
            Some(allocator()),
        );
        let args = [EvaluatedArgument::Column(&input)];
        let result = call
            .evaluate(Selection::try_sparse(4, &[1, 3]).unwrap(), &args, &Control)
            .unwrap();
        assert_eq!(result.values().null_count(), 2);
        assert!(result.errors().is_empty());
    }
    let mut call = instantiate(
        &text,
        &[FunctionValueType::new(DataType::Utf8, true)],
        Some(allocator()),
    );
    let input: ArrayRef = Arc::new(StringArray::from(vec![None, Some("null")]));
    let args = [EvaluatedArgument::Column(&input)];
    let result = call.evaluate(Selection::all(2), &args, &Control).unwrap();
    let values = result
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(values.is_null(0));
    assert_eq!(values.value(1), NULL);
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Number,
    )
    .unwrap();
    let mut call = instantiate(&number, &[ty], Some(allocator()));
    let source = "42".parse::<Number>().unwrap();
    let input: ArrayRef = Arc::new(LargeBinaryArray::from(vec![source.as_bytes()]));
    let args = [EvaluatedArgument::Column(&input)];
    let result = call.evaluate(Selection::all(1), &args, &Control).unwrap();
    assert_eq!(result.values().null_count(), 0);
    super::domains::rejected(&number, &document());
    super::domains::rejected(
        &number,
        &FunctionValueType::new(DataType::LargeBinary, true),
    );
}

body!(ArrayInput, JsonArray, Json, |group, out, _work| {
    let mut item = None;
    for i in 0..group.len() {
        item = group.value(i)?;
    }
    out.append(item.unwrap_or(NULL))?;
    Ok(RowResult::Value(()))
});

body!(ObjectInput, JsonPairs, Json, |group, out, _work| {
    let mut item = None;
    for i in 0..group.len() {
        let Some(key) = group.key(i)? else {
            return Err(RowFailure::Data(RowDataError::with_static_reason(
                0,
                DataFailureReason::InvalidValue,
                "null key",
            )));
        };
        let value = group.value(i)?;
        if key == "chosen" {
            item = value;
        }
    }
    out.append(item.unwrap_or(NULL))?;
    Ok(RowResult::Value(()))
});

fn object() -> PureEngineFunctionCatalog {
    catalogue(
        Signature::json_pairs(),
        FunctionNullBehavior::CalledOnNull,
        FunctionIntrinsicRowError::MayRaise,
        ObjectInput,
    )
}

#[test]
fn constructor_readers_borrow_empty_single_and_mixed_coordinates() {
    let array = catalogue(
        Signature::json_array(),
        FunctionNullBehavior::CalledOnNull,
        FunctionIntrinsicRowError::MayRaise,
        ArrayInput,
    );
    let object = object();
    for catalog in [&array, &object] {
        let mut call = instantiate(catalog, &[], Some(allocator()));
        let rows = call.evaluate(Selection::all(2), &[], &Control).unwrap();
        assert_eq!(rows.values().null_count(), 0);
    }
    let selection = Selection::try_sparse(5, &[1, 3, 4]).unwrap();
    let input: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(NULL), None, Some(TRUE)]));
    let compact =
        SelectedValues::try_new(selection, &DataType::LargeBinary, input, Box::new([])).unwrap();
    let mut call = instantiate(&array, &[document()], Some(allocator()));
    let args = [EvaluatedArgument::SelectedColumn(&compact)];
    let rows = call.evaluate(selection, &args, &Control).unwrap();
    assert_eq!(
        rows.values()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(NULL), Some(NULL), Some(TRUE)]
    );

    let first: ArrayRef = Arc::new(StringViewArray::from(vec![
        None,
        Some(""),
        None,
        None,
        Some("chosen"),
    ]));
    let second: ArrayRef = Arc::new(StringArray::from(vec!["", "chosen", "", "", ""]));
    let pool = typed_pool(
        &document(),
        Arc::new(LargeBinaryArray::new(
            arrow_buffer::OffsetBuffer::new(vec![0_i64, 2, 5].into()),
            arrow_buffer::Buffer::from([NULL, TRUE].concat()),
            None,
        )),
    );
    let constant = pool.value(1).unwrap();
    let args = [
        EvaluatedArgument::Column(&first),
        EvaluatedArgument::Column(&second),
        EvaluatedArgument::SelectedColumn(&compact),
        EvaluatedArgument::Constant(&constant),
    ];
    let types = [
        FunctionValueType::new(DataType::Utf8View, true),
        FunctionValueType::new(DataType::Utf8, true),
        document(),
        document(),
    ];
    let mut call = instantiate(&object, &types, Some(allocator()));
    assert!(call.permits_selected_row_reuse());
    for i in 0..4 {
        assert!(call.supports_scalar_broadcast(i));
    }
    assert!(!call.supports_scalar_broadcast(4));
    let rows = call.evaluate(selection, &args, &Control).unwrap();
    assert_eq!(rows.errors()[0].selected_ordinal(), 1);
    assert_eq!(
        rows.values()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(TRUE), None, Some(TRUE)]
    );
}

#[test]
fn first_null_key_skips_the_unread_suffix_after_binding() {
    let object = object();
    let key: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
    let empty: ArrayRef = Arc::new(StringArray::from(vec![""]));
    let value: ArrayRef = Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>]));
    let run = |count: usize, keys: &ArrayRef, rows: usize| {
        let mut types = vec![FunctionValueType::new(DataType::Utf8, true); count];
        types.extend(vec![document(); count]);
        let mut args = vec![EvaluatedArgument::Scalar(keys); count];
        args.extend(vec![EvaluatedArgument::Scalar(&value); count]);
        let control = EvaluationRecorder::new(false, None);
        let mut call = instantiate(&object, &types, Some(allocator()));
        let result = call
            .evaluate(Selection::all(rows), &args, &control)
            .unwrap();
        assert_eq!(
            result.errors().len(),
            if keys.is_null(0) { rows } else { 0 }
        );
        let trace = control.snapshot();
        assert!(trace.violation.is_none());
        trace
            .events
            .iter()
            .map(|event| match event {
                ControlEvent::Checkpoint { units } => *units as usize,
                _ => unreachable!(),
            })
            .sum::<usize>()
    };
    let width = 512;
    let narrow = run(1, &key, 1);
    let wide = run(width, &key, 1);
    assert!(wide >= narrow + width);
    assert_eq!(run(1, &key, 4) - narrow, run(width, &key, 4) - wide);
    assert!(run(width, &empty, 4) >= run(width, &empty, 1) + 6 * width);
}

body!(TextResult, (Json, Text), Text, |input, out, work| {
    if input.0 == Some(NULL) {
        return Err(RowFailure::Data(RowDataError::with_static_reason(
            0,
            DataFailureReason::InvalidValue,
            "diagnostic",
        )));
    }
    let mut scope = work.json()?;
    let _scratch = scope.reserve(4096)?;
    scope.reserve_output(4)?;
    out.append("true")?;
    Ok(RowResult::Value(()))
});

body!(BinaryResult, (Json, Bytes), Bytes, |input, out, work| {
    let mut scope = work.json()?;
    let bytes = input.0.unwrap();
    scope.reserve_output(bytes.len())?;
    out.append(bytes)?;
    Ok(RowResult::Value(()))
});

body!(BinaryInput, JsonBinary, Json, |value, out, _work| {
    assert_eq!(value, Some(b"true".as_slice()));
    out.append(TRUE)?;
    Ok(RowResult::Value(()))
});

fn rendered(factory: RowKernelFactory) -> PureEngineFunctionCatalog {
    factory_catalogue(
        Signature::new(vec![TypeSpec::Json, TypeSpec::AnyType], TypeSpec::Utf8),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        FunctionInstanceState::None,
        factory,
        Some(|_, _, _| {
            Ok(novarocks_functions::authoring::ScalarResultType::Argument {
                index: 1,
                nullable: true,
            })
        }),
    )
}

#[test]
fn json_host_is_required_for_every_result_layout_and_alias() {
    let text = rendered(RowKernelFactory::new(TextResult));
    let binary = rendered(RowKernelFactory::new(BinaryResult));
    for ty in [
        DataType::Utf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::BinaryView,
        DataType::LargeBinary,
    ] {
        let catalog = if matches!(ty, DataType::Utf8 | DataType::Utf8View) {
            &text
        } else {
            &binary
        };
        let types = [document(), FunctionValueType::new(ty.clone(), true)];
        let kernel = prepare(catalog, &types);
        assert!(kernel.create_instance().is_err());
        assert!(kernel.permits_selected_row_reuse());
        assert!(kernel.supports_scalar_broadcast(0));
        assert!(kernel.supports_scalar_broadcast(1));
        assert!(!kernel.supports_scalar_broadcast(2));
        let host = allocator();
        let mut call =
            ScalarEvaluationInstance::instantiate_with_allocator(kernel, Some(host.clone()))
                .unwrap();
        let doc: ArrayRef = Arc::new(LargeBinaryArray::from(vec![TRUE]));
        let other: ArrayRef = match ty {
            DataType::Utf8 => Arc::new(StringArray::from(vec![""])),
            DataType::Utf8View => Arc::new(StringViewArray::from(vec![""])),
            DataType::Binary => Arc::new(arrow_array::BinaryArray::from(vec![TRUE])),
            DataType::BinaryView => Arc::new(arrow_array::BinaryViewArray::from(vec![TRUE])),
            DataType::LargeBinary => doc.clone(),
            _ => unreachable!(),
        };
        let args = [
            EvaluatedArgument::Scalar(&doc),
            EvaluatedArgument::Scalar(&other),
        ];
        let result = call.evaluate(Selection::all(3), &args, &Control).unwrap();
        assert_eq!(result.values().data_type(), &ty);
        let alias = Arc::clone(result.values());
        drop(result);
        assert!(host.outstanding() > 0);
        drop(alias);
        assert_eq!(host.outstanding(), 0);
    }
    let read = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Json),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::MayRaise,
        BinaryInput,
    );
    super::domains::rejected(&read, &document());
    let mut call = instantiate(
        &read,
        &[FunctionValueType::new(DataType::BinaryView, true)],
        Some(allocator()),
    );
    let input: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from(vec![b"true".as_slice()]));
    let args = [EvaluatedArgument::Column(&input)];
    let result = call.evaluate(Selection::all(1), &args, &Control).unwrap();
    assert_eq!(result.values().null_count(), 0);
}

#[test]
fn json_scratch_and_journal_growth_refusals_keep_the_first_cause() {
    use novarocks_failure_types::{
        FailureProjection, kernel_reason::EXCEEDED_FUNCTION_MEMORY_LIMIT,
    };
    let catalog = rendered(RowKernelFactory::new(TextResult));
    let types = [document(), FunctionValueType::new(DataType::Utf8, true)];
    let other: ArrayRef = Arc::new(StringArray::from(vec![""]));
    for (frame, request) in [(TRUE, 4096), (NULL, 128 * size_of::<RowDataError>())] {
        let host = Arc::new(CountingAllocator::with_capacity_reason(
            request - 1,
            EXCEEDED_FUNCTION_MEMORY_LIMIT,
        ));
        let mut call = instantiate(&catalog, &types, Some(host.clone()));
        let doc: ArrayRef = Arc::new(LargeBinaryArray::from(vec![frame]));
        let args = [
            EvaluatedArgument::Scalar(&doc),
            EvaluatedArgument::Scalar(&other),
        ];
        let failure = call
            .evaluate(Selection::all(128), &args, &Control)
            .unwrap_err();
        let facts = failure.failure_fact();
        assert_eq!(facts.reason(), EXCEEDED_FUNCTION_MEMORY_LIMIT);
        assert_eq!(facts.resource().unwrap().requested, Some(request as u64));
        assert_eq!(host.outstanding(), 0);
        assert!(matches!(
            call.evaluate(Selection::all(128), &args, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
    }
}

#[test]
fn json_host_rejections_preserve_all_causes_and_release_each_original_block() {
    use novarocks_functions::opaque_memory::OpaqueAllocationHost;
    use std::{alloc::Layout, ptr::NonNull, sync::Mutex};

    struct Host {
        inner: CountingAllocator,
        live: Mutex<Vec<(usize, Layout)>>,
        armed: Mutex<Option<(bool, KernelFailure)>>,
        refused: std::sync::atomic::AtomicBool,
    }
    impl Host {
        fn check(&self, opaque: bool) -> Result<(), KernelFailure> {
            assert!(
                !self.refused.load(Ordering::Relaxed),
                "allocation after refusal"
            );
            if let Some((channel, error)) = &*self.armed.lock().unwrap()
                && *channel == opaque
            {
                self.refused.store(true, Ordering::Relaxed);
                return Err(error.clone());
            }
            Ok(())
        }
    }
    impl AggregateStateAllocator for Host {
        fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
            Some(self)
        }
        fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
            self.check(false)?;
            let block = self.inner.allocate(layout)?;
            self.live
                .lock()
                .unwrap()
                .push((block.as_ptr().addr(), layout));
            Ok(block)
        }
        unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
            let mut live = self.live.lock().unwrap();
            let index = live
                .iter()
                .position(|entry| *entry == (block.as_ptr().addr(), layout))
                .expect("exact original block");
            live.swap_remove(index);
            // SAFETY: this live block came from inner with exactly this layout.
            unsafe { self.inner.release(block, layout) };
        }
    }
    impl OpaqueAllocationHost for Host {
        fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
            self.check(true)?;
            self.inner.reserve_opaque(bytes)
        }
        fn release_opaque(&self, bytes: usize) {
            self.inner.release_opaque(bytes)
        }
    }

    let catalog = rendered(RowKernelFactory::new(TextResult));
    let types = [document(), FunctionValueType::new(DataType::Utf8, true)];
    let doc: ArrayRef = Arc::new(LargeBinaryArray::from(vec![TRUE]));
    let text: ArrayRef = Arc::new(StringArray::from(vec![""]));
    let args = [
        EvaluatedArgument::Column(&doc),
        EvaluatedArgument::Column(&text),
    ];
    for opaque in [true, false] {
        for cause in [
            KernelFailure::Cancelled,
            KernelFailure::DeadlineExceeded,
            KernelFailure::ResourceExhausted,
            KernelFailure::InvalidProgram(KernelDiagnostic::new("host original")),
            KernelFailure::Internal(KernelDiagnostic::new("host original")),
            KernelFailure::Operational(KernelDiagnostic::new("host original")),
            KernelFailure::InstanceFailed,
        ] {
            let host = Arc::new(Host {
                inner: CountingAllocator::new(1024 * 1024),
                live: Mutex::default(),
                armed: Mutex::default(),
                refused: false.into(),
            });
            let mut call = instantiate(&catalog, &types, Some(host.clone()));
            *host.armed.lock().unwrap() = Some((opaque, cause.clone()));
            assert_eq!(
                call.evaluate(Selection::all(1), &args, &Control)
                    .unwrap_err(),
                cause
            );
            assert!(host.refused.load(Ordering::Relaxed));
            assert!(matches!(
                call.evaluate(Selection::all(1), &args, &Control),
                Err(KernelFailure::InstanceFailed)
            ));
            drop(call);
            assert!(host.live.lock().unwrap().is_empty());
            assert_eq!(host.inner.outstanding(), 0);
        }
    }
}

mod elements {
    use super::*;
    use arrow_array::ListArray;
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Field;
    use novarocks_functions::authoring::{
        NestedOperation, TypePath, TypeStep,
        row::{Array as ArrayArg, Nested},
    };
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    const ITEM: TypePath = TypePath::new(0, &[TypeStep::Element]);
    const OBJECT: &[u8] = &[2, 128, 1, 0];

    fn list_type(item: &FunctionValueType) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(
            ValueKind::List(item.value_type().clone()),
            false,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(
            &DataType::List(Arc::new(Field::new_list_field(
                item.data_type().clone(),
                item.nullable(),
            ))),
            storage,
        )
        .unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    }
    fn lists(rows: Vec<&[u8]>) -> ArrayRef {
        let values = Arc::new(LargeBinaryArray::from(rows));
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::LargeBinary, true)),
            OffsetBuffer::new((0..=values.len() as i32).collect::<Vec<_>>().into()),
            values,
            None,
        ))
    }
    fn signature() -> Signature {
        Signature::new(
            vec![TypeSpec::List(Box::new(TypeSpec::Any("E")))],
            TypeSpec::Utf8,
        )
    }

    body!(Render, ArrayArg<Nested>, Text, |input, out, _work| {
        out.append("prefix/")?;
        let value = input.unwrap().get(0)?;
        if value.with_text(|text| out.append(text))?.is_none() {
            out.append("?")?
        }
        Ok(RowResult::Value(()))
    });
    body!(Inspect, ArrayArg<Nested>, Text, |input, out, work| {
        let array = input.unwrap();
        let equal = work.with_keys(|keys| {
            let values = keys.array(ITEM, &array)?;
            let _hash = keys.hash(&values, 0)?;
            Ok(keys.compare(&values, 0, &values, 0)?)
        })?;
        assert_eq!(equal, novarocks_scalar_types::KeyComparison::True);
        out.append("ok")?;
        Ok(RowResult::Value(()))
    });

    fn catalog(
        body: impl RowFunction,
        operations: &[NestedOperation],
    ) -> PureEngineFunctionCatalog {
        catalogue(
            operations
                .iter()
                .fold(signature(), |s, &op| s.with_operation(ITEM, op)),
            FunctionNullBehavior::Strict,
            FunctionIntrinsicRowError::MayRaise,
            body,
        )
    }

    #[test]
    fn only_actual_json_key_operations_disable_reuse_and_broadcast() {
        let catalog = catalog(
            Inspect,
            &[NestedOperation::Identical, NestedOperation::Hash],
        );
        for (item, allowed) in [
            (document(), false),
            (FunctionValueType::new(DataType::Int64, true), true),
        ] {
            let prepared = prepare(&catalog, &[list_type(&item)]);
            assert_eq!(prepared.permits_selected_row_reuse(), allowed);
            assert_eq!(prepared.supports_scalar_broadcast(0), allowed);
            assert!(!prepared.supports_scalar_broadcast(1));
        }
        let host = allocator();
        let mut call = instantiate(&catalog, &[list_type(&document())], Some(host.clone()));
        let array = lists(vec![TRUE, OBJECT, TRUE]);
        let args = [EvaluatedArgument::Column(&array)];
        let result = call.evaluate(Selection::all(3), &args, &Control).unwrap();
        assert!(result.errors().is_empty());
        assert_eq!(result.values().len(), 3);
        drop(result);
        drop(call);
        assert_eq!(host.outstanding(), 0);
    }

    #[test]
    fn nested_json_elements_use_the_original_host_and_restore_text_after_errors() {
        let catalog = catalog(Render, &[NestedOperation::CastToVarchar]);
        let types = [list_type(&document())];
        assert!(
            ScalarEvaluationInstance::instantiate_with_allocator(prepare(&catalog, &types), None)
                .is_err()
        );
        let host = allocator();
        let mut call = instantiate(&catalog, &types, Some(host.clone()));
        let array = lists(vec![OBJECT, TRUE, OBJECT, NULL, TRUE]);
        let args = [EvaluatedArgument::Column(&array)];
        let result = call.evaluate(Selection::all(5), &args, &Control).unwrap();
        assert_eq!(
            result
                .errors()
                .iter()
                .map(RowDataError::selected_ordinal)
                .collect::<Vec<_>>(),
            [0, 2]
        );
        for error in result.errors() {
            assert_eq!(
                error.reason(),
                DataFailureReason::Domain(
                    novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT
                )
            );
        }
        let values = result
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![
                None,
                Some("prefix/true"),
                None,
                Some("prefix/?"),
                Some("prefix/true")
            ]
        );
        drop(result);
        drop(call);
        assert_eq!(host.outstanding(), 0);
    }

    #[test]
    fn selected_element_cast_reads_original_variant_positions() {
        let catalog = catalog(Render, &[NestedOperation::CastToVarchar]);
        let ty = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Variant,
        )
        .unwrap();
        let host = allocator();
        let mut call = instantiate(&catalog, &[list_type(&ty)], Some(host.clone()));
        let seven = &[5, 0, 0, 0, 1, 0, 0, 12, 7][..];
        let inside_null = &[4, 0, 0, 0, 1, 0, 0, 0][..];
        let binary = &[9, 0, 0, 0, 1, 0, 0, 60, 1, 0, 0, 0, 1][..];
        let array = lists(vec![inside_null, seven, binary, seven]);
        let args = [EvaluatedArgument::Column(&array)];
        let result = call.evaluate(Selection::all(4), &args, &Control).unwrap();
        assert_eq!(result.errors().len(), 1);
        assert_eq!(result.errors()[0].selected_ordinal(), 2);
        assert_eq!(
            result.errors()[0].reason(),
            DataFailureReason::Domain(
                novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT
            )
        );
        let values = result
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some("prefix/?"), Some("prefix/7"), None, Some("prefix/7")]
        );
        drop(result);
        drop(call);
        assert_eq!(host.outstanding(), 0);
    }

    #[test]
    fn nested_json_journal_refusal_is_an_invocation_failure() {
        use novarocks_failure_types::{
            FailureProjection, kernel_reason::EXCEEDED_FUNCTION_MEMORY_LIMIT,
        };
        let catalog = catalog(Render, &[NestedOperation::CastToVarchar]);
        let types = [list_type(&document())];
        let host = Arc::new(CountingAllocator::with_capacity_reason(
            128 * size_of::<RowDataError>() - 1,
            EXCEEDED_FUNCTION_MEMORY_LIMIT,
        ));
        let mut call = instantiate(&catalog, &types, Some(host.clone()));
        let array = lists(vec![OBJECT]);
        let args = [EvaluatedArgument::Scalar(&array)];
        let failure = call
            .evaluate(Selection::all(128), &args, &Control)
            .unwrap_err();
        assert_eq!(
            failure.failure_fact().reason(),
            EXCEEDED_FUNCTION_MEMORY_LIMIT
        );
        assert!(matches!(
            call.evaluate(Selection::all(1), &args, &Control),
            Err(KernelFailure::InstanceFailed)
        ));
        drop(call);
        assert_eq!(host.outstanding(), 0);
    }
}

body!(
    BorrowedNumber,
    novarocks_functions::authoring::row::Number,
    Json,
    |value, out, _work| {
        assert_eq!(value.unwrap().to_string(), "42");
        out.append(TRUE)?;
        Ok(RowResult::Value(()))
    }
);

#[test]
fn number_reader_requires_nominal_input_and_decodes_only_selected_non_null_rows() {
    let catalog = catalogue(
        Signature::new(vec![TypeSpec::AnyType], TypeSpec::Json),
        FunctionNullBehavior::Strict,
        FunctionIntrinsicRowError::NoRowError,
        BorrowedNumber,
    );
    for ty in [
        document(),
        FunctionValueType::new(DataType::Binary, true),
        FunctionValueType::new(DataType::LargeBinary, true),
    ] {
        super::domains::rejected(&catalog, &ty);
    }
    let ty = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Number,
    )
    .unwrap();
    let mut instance = instantiate(&catalog, &[ty], Some(allocator()));
    let value = "42".parse::<Number>().unwrap();
    let array: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some(TRUE),
        Some(value.as_bytes()),
        None,
    ]));
    let args = [EvaluatedArgument::Column(&array)];
    let result = instance
        .evaluate(Selection::try_sparse(3, &[1, 2]).unwrap(), &args, &Control)
        .unwrap();
    assert!(result.errors().is_empty());
    assert!(result.values().is_valid(0));
    assert!(result.values().is_null(1));
}
