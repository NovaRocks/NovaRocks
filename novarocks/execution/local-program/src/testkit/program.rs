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

use crate::testkit::OriginalControl;
use crate::{CompileProfile, KernelAbiVersion, SlotId, StaticLayout, StaticValues};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_scalar_types::EvaluationDemand;
use std::{num::NonZeroUsize, sync::Arc};
pub fn values() -> (StaticValues, StaticLayout) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    let layout = StaticLayout::try_new_typed_for_compile(
        schema,
        Arc::from([SlotId::new(1)]),
        vec![(
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false)
                .typed_binding()
                .clone(),
            None,
        )],
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &OriginalControl::default(),
    )
    .unwrap();
    (
        StaticValues::try_new(batch, layout.clone()).unwrap(),
        layout,
    )
}

pub fn profile(layout: &StaticLayout) -> CompileProfile {
    CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        layout.identity().unwrap(),
        KernelAbiVersion::CURRENT,
    )
}

pub fn read_units(
    layout: &StaticLayout,
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    environment: novarocks_expression::EvaluationEnvironment<'_>,
) -> Vec<Arc<novarocks_expression::CompiledExprSet>> {
    vec![crate::testkit::read_unit(
        layout,
        &[novarocks_functions::FunctionValueType::new(
            DataType::Int64,
            false,
        )],
        &[(
            novarocks_expression_types::ValueId::new(1),
            novarocks_functions::FunctionValueType::new(DataType::Int64, false),
        )],
        &[(0, EvaluationDemand::Value)],
        catalog,
        environment,
    )]
}
