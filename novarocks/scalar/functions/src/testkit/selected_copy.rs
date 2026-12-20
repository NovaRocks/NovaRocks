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

//! Shared inputs for public selected-copy calls and private layout observations.

use crate::selected_copy::{CopyConstructionError, preflight_zip};
use crate::{KernelEvaluationControl, KernelFailure};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, LargeBinaryArray, LargeStringArray,
    StringArray,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{
    alloc::Layout,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

pub struct Control {
    pub(crate) calls: AtomicUsize,
    stop_at: Option<usize>,
}
impl Control {
    pub fn new(stop_at: Option<usize>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            stop_at,
        }
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= crate::MAX_UNOBSERVED_KERNEL_WORK);
        let calls = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if self.stop_at == Some(calls) {
            Err(KernelFailure::DeadlineExceeded)
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("selected-copy construction must never wait")
    }
}
pub fn source(width: i32, payload: Vec<u8>, validity: Option<Vec<bool>>) -> ArrayRef {
    Arc::new(
        FixedSizeBinaryArray::try_new(
            width,
            Buffer::from_vec(payload),
            validity.map(NullBuffer::from),
        )
        .unwrap(),
    )
}
pub fn attempt<H>(
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    control: &dyn KernelEvaluationControl,
    request: &mut dyn FnMut(Layout) -> Result<(), H>,
    opaque: &mut dyn FnMut(usize) -> Result<(), H>,
) -> Result<ArrayRef, CopyConstructionError<H>> {
    let mut creation = ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), request, opaque);
    crate::selected_copy::copy_nested_values_construction(sources, choices, &mut creation, control)
}
pub fn copied(sources: &[ArrayRef], choices: &[(usize, usize)]) -> ArrayRef {
    attempt(
        sources,
        choices,
        &Control::new(None),
        &mut |_| Ok::<_, ()>(()),
        &mut |_| Ok(()),
    )
    .unwrap()
}

pub fn zip(mask: &BooleanArray, truthy: &ArrayRef, falsy: &ArrayRef) -> ArrayRef {
    preflight_zip(mask, truthy.as_ref(), falsy.as_ref(), |_| Ok(())).unwrap();
    // ArrayRef implements ordinary Datum, so neither side takes ScalarZipper.
    arrow_select::zip::zip(mask, truthy, falsy).unwrap()
}

pub fn bytes(ty: &DataType, values: &[&[u8]], valid: &[bool]) -> ArrayRef {
    assert_eq!(values.len(), valid.len());
    let mut payload = vec![];
    let mut offsets = vec![0usize];
    for value in values {
        payload.extend_from_slice(value);
        offsets.push(payload.len());
    }
    let nulls = Some(NullBuffer::from(valid.to_vec()));
    let data = Buffer::from(payload);
    match ty {
        DataType::Utf8 | DataType::Binary => {
            let offsets = OffsetBuffer::new(ScalarBuffer::from(
                offsets
                    .into_iter()
                    .map(|offset| i32::try_from(offset).unwrap())
                    .collect::<Vec<_>>(),
            ));
            if *ty == DataType::Utf8 {
                Arc::new(StringArray::new(offsets, data, nulls))
            } else {
                Arc::new(BinaryArray::new(offsets, data, nulls))
            }
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let offsets = OffsetBuffer::new(ScalarBuffer::from(
                offsets
                    .into_iter()
                    .map(|offset| i64::try_from(offset).unwrap())
                    .collect::<Vec<_>>(),
            ));
            if *ty == DataType::LargeUtf8 {
                Arc::new(LargeStringArray::new(offsets, data, nulls))
            } else {
                Arc::new(LargeBinaryArray::new(offsets, data, nulls))
            }
        }
        _ => panic!("fixture is an offset byte carrier"),
    }
}
