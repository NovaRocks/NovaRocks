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

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, StringArray};
use arrow_schema::DataType;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    ConstantPool, ConstantValidation, EvaluatedArgument, FunctionValueType, Selection,
    testkit::{CompileRecorder, EvaluationRecorder},
};
use novarocks_scalar_types::CompilePhase;

use super::{
    catalogue, kernels,
    map::{instance, maps},
    prepare,
    structure::{argument, ty},
};

mod cardinality;
mod control;
mod entries;
mod metadata;
mod row;

fn map(sorted: bool) -> ArrayRef {
    maps(
        Arc::new(Int32Array::from(vec![2, 1, 7, 5, 5])),
        Arc::new(StringArray::from(vec![
            Some("b"),
            None,
            Some("七"),
            Some("first"),
            Some("last"),
        ])),
        &[0, 2, 2, 2, 3, 5],
        Some(vec![true, true, false, true, true]),
        sorted,
    )
}

fn pool(array: &ArrayRef) -> ConstantPool {
    let source =
        FunctionValueType::from_legacy_declared_projection(array.data_type().clone(), true);
    ConstantPool::try_new(
        Arc::new(
            source
                .try_to_field("original-collection")
                .unwrap()
                .with_data_type(array.data_type().clone()),
        ),
        source,
        array.to_data(),
        ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap()
}

fn evaluate<'a>(
    name: &str,
    source: FunctionValueType,
    selection: Selection<'a>,
    argument: EvaluatedArgument<'a>,
) -> ArrayRef {
    let pair = prepare(name, &[source]);
    let [fresh, frozen] = kernels(&pair).map(|kernel| {
        let control = EvaluationRecorder::new(false, None);
        let args = [argument];
        let output = instance(kernel)
            .evaluate_checked(selection, &args, &control)
            .unwrap();
        assert!(control.snapshot().violation.is_none());
        assert!(output.errors().is_empty());
        assert_eq!(output.selection().len(), selection.len());
        Arc::clone(output.values())
    });
    assert_eq!(fresh.to_data(), frozen.to_data());
    fresh
}
