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

use arrow_array::{Array, ArrayRef, Int64Array};
use novarocks_functions::selected_copy::{
    ConcatStructureFailure, CopyConstructionError, CopyError,
    preflight_concat_structure_construction,
};
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{alloc::Layout, cell::Cell};

#[test]
fn same_original_concat_values_and_source_refusal_preserve_paired_header_ports() {
    let a: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
    let b: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(7)]));
    let temporary_bytes = Cell::new(0usize);
    let result_bytes = Cell::new(0usize);
    let mut exact = |_: Layout| Ok::<_, &'static str>(());
    let mut temporary_opaque = |bytes| {
        temporary_bytes.set(temporary_bytes.get() + bytes);
        Ok::<_, &'static str>(())
    };
    let mut result_exact = |_: Layout| Ok::<_, &'static str>(());
    let mut result_opaque = |bytes| {
        result_bytes.set(result_bytes.get() + bytes);
        Ok::<_, &'static str>(())
    };
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut exact,
        &mut temporary_opaque,
    );
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut result_exact,
        &mut result_opaque,
    );
    let facts = preflight_concat_structure_construction(
        &[&a, &b],
        &mut temporary,
        &mut retained,
        &mut |_| Ok(()),
    )
    .unwrap();
    // Execute the ONE original Arrow kernel, preserving actual selected
    // values/nulls. This model never constructs or normalizes the result.
    let actual = arrow_select::concat::concat(&[a.as_ref(), b.as_ref()]).unwrap();
    let actual = actual.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        actual,
        &Int64Array::from(vec![Some(1), None, Some(3), Some(7)])
    );
    assert!(temporary_bytes.get() > 0);
    assert!(result_bytes.get() > 0);
    assert!(facts.operation_peak_bytes() > facts.metadata_upper_bytes());
    // A new result port observes headers; none of the payload operation
    // peak is promoted to a result construction fee.
    assert!(result_bytes.get() < facts.operation_peak_bytes());

    let mut exact =
        |_: Layout| -> Result<(), &'static str> { panic!("scratch after first creator refusal") };
    let opaque_calls = Cell::new(0);
    let events = Cell::new(0);
    let refused_work = Cell::new(None);
    let mut opaque = |_: usize| {
        opaque_calls.set(opaque_calls.get() + 1);
        refused_work.set(Some(events.get()));
        Err("original temporary Host")
    };
    let mut temporary =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    let result_before = result_bytes.get();
    assert!(matches!(
        preflight_concat_structure_construction(
            &[&a, &b],
            &mut temporary,
            &mut retained,
            &mut |_| {
                events.set(events.get() + 1);
                Ok(())
            }
        ),
        Err(ConcatStructureFailure::Construction(
            CopyConstructionError::Creator("original temporary Host")
        ))
    ));
    assert_eq!(opaque_calls.get(), 1);
    assert_eq!(result_bytes.get(), result_before);
    assert_eq!(refused_work.get(), Some(events.get()));
    assert_eq!(
        a.as_any().downcast_ref::<Int64Array>().unwrap(),
        &Int64Array::from(vec![Some(1), None, Some(3)])
    );
}

#[test]
fn original_single_concat_slice_and_full_carrier_negative_keep_source_values() {
    let source: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(5), None, Some(9)]));
    let mut exact = |_: Layout| Ok::<_, &'static str>(());
    let mut opaque = |_: usize| Ok::<_, &'static str>(());
    let mut result_exact = |_: Layout| Ok::<_, &'static str>(());
    let mut result_bytes = 0;
    let mut result_opaque = |bytes| {
        result_bytes += bytes;
        Ok::<_, &'static str>(())
    };
    let mut temporary =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    let mut retained = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut result_exact,
        &mut result_opaque,
    );
    preflight_concat_structure_construction(&[&source], &mut temporary, &mut retained, &mut |_| {
        Ok(())
    })
    .unwrap();
    let actual = arrow_select::concat::concat(&[source.as_ref()]).unwrap();
    assert_eq!(
        actual.as_any().downcast_ref::<Int64Array>().unwrap(),
        source.as_any().downcast_ref::<Int64Array>().unwrap()
    );
    // Different exact carrier is a Source failure before either creator.
    let wrong: ArrayRef = std::sync::Arc::new(arrow_array::Int32Array::from(vec![5]));
    let mut no_exact =
        |_: Layout| -> Result<(), &'static str> { panic!("constructor before source equality") };
    let mut no_opaque =
        |_: usize| -> Result<(), &'static str> { panic!("constructor before source equality") };
    let mut temporary = ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut no_exact,
        &mut no_opaque,
    );
    assert!(matches!(
        preflight_concat_structure_construction(
            &[&source, &wrong],
            &mut temporary,
            &mut retained,
            &mut |_| Ok(())
        ),
        Err(ConcatStructureFailure::Construction(
            CopyConstructionError::Copy(CopyError::Invalid(
                "typed concat sources differ in their exact Arrow carrier"
            ))
        ))
    ));
    assert!(result_bytes > 0);
}
