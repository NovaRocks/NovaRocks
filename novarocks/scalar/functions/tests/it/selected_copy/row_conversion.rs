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

use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, ListArray, StringArray, StructArray,
    types::Int32Type,
};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field};
use novarocks_functions::selected_copy::{
    CopyConstructionError, RowConversionStructureFailure, preflight_row_converter_structure,
};
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{alloc::Layout, cell::Cell, sync::Arc};

#[test]
fn row_converter_constructor_structure_preserves_original_nested_rows() {
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(3), None]),
        None,
        Some(vec![Some(1)]),
    ]));
    let structure: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("n", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![Some(3), None, Some(1)])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("c"), None, Some("a")])) as ArrayRef,
        ),
    ]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["c", "a"])),
        )
        .unwrap(),
    );
    let arrays = [list, structure, dictionary];
    let temporary_requests = Cell::new(0usize);
    let retained_requests = Cell::new(0usize);
    let mut temporary_exact = |_: Layout| {
        temporary_requests.set(temporary_requests.get() + 1);
        Ok::<_, &'static str>(())
    };
    let mut temporary_opaque = |_: usize| {
        temporary_requests.set(temporary_requests.get() + 1);
        Ok::<_, &'static str>(())
    };
    let mut retained_exact = |_: Layout| {
        retained_requests.set(retained_requests.get() + 1);
        Ok::<_, &'static str>(())
    };
    let mut retained_opaque = |_: usize| {
        retained_requests.set(retained_requests.get() + 1);
        Ok::<_, &'static str>(())
    };
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut temporary_exact,
        &mut temporary_opaque,
    );
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut retained_exact,
        &mut retained_opaque,
    );
    preflight_row_converter_structure(
        arrays.iter().map(|a| a.data_type()),
        &mut temporary,
        &mut retained,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(temporary_requests.get() > 0 && retained_requests.get() > 0);
    // Run the actual pinned constructor and codec, not a mirrored encoder.
    let converter = RowConverter::new(
        arrays
            .iter()
            .map(|a| SortField::new(a.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let rows = converter.convert_columns(&arrays).unwrap();
    assert_eq!(rows.num_rows(), 3);
    assert_ne!(rows.row(0), rows.row(1));
    assert_ne!(rows.row(1), rows.row(2));
    let restored = converter.convert_rows(&rows).unwrap();
    // Arrow decodes dictionary values into their value carrier. Re-encode
    // those actual returned declarations instead of reusing encoded fields.
    assert_eq!(restored[2].data_type(), &DataType::Utf8);
    let restored_converter = RowConverter::new(
        restored
            .iter()
            .map(|array| SortField::new(array.data_type().clone()))
            .collect(),
    )
    .unwrap();
    let restored_rows = restored_converter.convert_columns(&restored).unwrap();
    assert!(rows.iter().zip(restored_rows.iter()).all(|(a, b)| a == b));
}

#[test]
fn row_converter_structure_first_host_refusal_has_no_tail_or_retained_request() {
    let events = Cell::new(0usize);
    let at_refusal = Cell::new(0usize);
    let retained_requests = Cell::new(0usize);
    let mut first = |_: Layout| {
        at_refusal.set(events.get());
        Err("first original host")
    };
    let mut unexpected = |_: usize| panic!("opaque after first refusal");
    let mut retained_exact = |_: Layout| {
        retained_requests.set(retained_requests.get() + 1);
        Ok(())
    };
    let mut retained_opaque = |_: usize| {
        retained_requests.set(retained_requests.get() + 1);
        Ok(())
    };
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut first,
        &mut unexpected,
    );
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut retained_exact,
        &mut retained_opaque,
    );
    let failure = preflight_row_converter_structure(
        std::iter::once(&DataType::Int32),
        &mut temporary,
        &mut retained,
        &mut |_| {
            events.set(events.get() + 1);
            Ok(())
        },
    );
    assert!(matches!(
        failure,
        Err(RowConversionStructureFailure::Construction(
            CopyConstructionError::Creator("first original host")
        ))
    ));
    assert_eq!(events.get(), at_refusal.get());
    assert_eq!(retained_requests.get(), 0);
    // This original unsupported carrier is refused before any constructor
    // quote; no default codec, metadata inference or capability is added.
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Int32, false)),
                    Arc::new(Field::new("value", DataType::Utf8, true)),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    let unsupported = preflight_row_converter_structure(
        std::iter::once(&map),
        &mut temporary,
        &mut retained,
        &mut |_| Ok(()),
    );
    assert!(matches!(
        unsupported,
        Err(RowConversionStructureFailure::Unsupported(_))
    ));
    assert_eq!(retained_requests.get(), 0);
}
