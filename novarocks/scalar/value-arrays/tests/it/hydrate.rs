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

//! Independent row and byte counts guard against over-reserving the same
//! allocations in both hydration planning and execution.
use allocator_api2::alloc::Global;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, StringArray, StringViewArray, StructArray,
    types::Int32Type,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    TypedValueBinding, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use novarocks_value_arrays::{
    ByteLayout,
    build::ValueBuilder,
    control::{global_growth, uncontrolled},
    decode::ValueConversionContext,
    hydrate::HydratePlan,
};
use std::{convert::Infallible, sync::Arc};

#[test]
fn view_reservations_count_only_reachable_external_values() {
    const LONG: &str = "one reachable long value";
    const INLINE: &str = "123456789012";
    for (keys, visible, expected, copied, adopted) in [
        (
            [Some(0), Some(1), Some(0)],
            [true; 3],
            [Some(INLINE), Some("ok"), Some(INLINE)],
            26,
            0,
        ),
        ([None, Some(3), None], [true; 3], [None; 3], 0, 0),
        (
            [Some(2), Some(1), None],
            [false, true, true],
            [None, Some("ok"), None],
            2,
            0,
        ),
        (
            [Some(2), Some(2), Some(1)],
            [false, true, true],
            [None, Some(LONG), Some("ok")],
            2,
            1,
        ),
        (
            [Some(2), Some(2), Some(0)],
            [true; 3],
            [Some(LONG), Some(LONG), Some(INLINE)],
            12,
            2,
        ),
    ] {
        let strings = StringArray::from(vec![Some(INLINE), Some("ok"), Some(LONG), None]);
        let backing = strings.values().clone();
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys.to_vec()),
                Arc::new(strings),
            )
            .unwrap(),
        );
        let input: ArrayRef = Arc::new(
            StructArray::try_new(
                vec![Arc::new(Field::new(
                    "s",
                    dictionary.data_type().clone(),
                    true,
                ))]
                .into(),
                vec![dictionary],
                Some(NullBuffer::from(visible.to_vec())),
            )
            .unwrap(),
        );
        let target =
            DataType::Struct(vec![Arc::new(Field::new("s", DataType::Utf8View, true))].into());
        let lifetime = ValueTypeStorageLifetime::pure();
        let binding = TypedValueBinding::try_new(
            ValueTypeRef::try_from_declared_arrow(
                &target,
                true,
                ValueLogicalType::Physical,
                lifetime.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&target, lifetime).unwrap(),
        )
        .unwrap();
        let plan = HydratePlan::plan_observed(
            &input,
            &binding,
            &mut ValueConversionContext::default(),
            &mut |_, _| false,
            &mut global_growth,
            &mut uncontrolled,
            &mut |_| Ok(()),
        )
        .unwrap();
        plan.require_complete().unwrap();
        let requests =
            ValueBuilder::<Global>::planned_layouts(ByteLayout::Utf8View, 3, copied, adopted)
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>();
        assert_eq!(plan.requirements().output, requests);
        assert_eq!(
            plan.requirements().logical_bytes,
            (copied + adopted * LONG.len()) as u128
        );
        let mut actual = Vec::new();
        let output = plan
            .execute_observed(
                &mut ValueConversionContext::default(),
                &mut |layout| {
                    actual.push(layout);
                    Ok::<_, Infallible>(())
                },
                &mut uncontrolled,
                &mut |_| Ok(()),
            )
            .unwrap();
        assert_eq!(
            actual,
            requests
                .into_iter()
                .chain(plan.requirements().execution_scratch.iter().copied())
                .filter(|layout| layout.size() != 0)
                .collect::<Vec<_>>()
        );
        drop(plan);
        drop(input);
        output.to_data().validate_full().unwrap();
        assert_eq!(output.data_type(), &target);
        let child = output
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .clone();
        drop(output);
        let array = child.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(array.iter().collect::<Vec<_>>(), expected);
        assert_eq!(array.data_buffers().len(), 1 + usize::from(adopted != 0));
        if adopted != 0 {
            assert_eq!(array.data_buffers()[1].data_ptr(), backing.data_ptr());
        }
        assert_eq!(backing.strong_count(), 1 + usize::from(adopted != 0));
        drop(child);
        assert_eq!(backing.strong_count(), 1);
    }
}
