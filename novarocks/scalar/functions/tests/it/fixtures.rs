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

use std::time::Duration;

use novarocks_constant_types::{ConstantPolicy, ConstantValidation};
use novarocks_functions::{
    CastRowResult, EvaluatedArgument, KernelEvaluationControl, KernelFailure, PreparedCastRecipe,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, PureCompileControl,
};

/// Synchronous row recipes must bound the work between checkpoints and never wait.
pub(crate) struct RecipeControl;

impl PureCompileControl for RecipeControl {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}

impl KernelEvaluationControl for RecipeControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("row recipe attempted to wait")
    }
}

/// Keep the same bounded constant admission for both nonzero Float64 pool ordinals.
pub(crate) const CONSTANT_VALIDATION: ConstantValidation =
    ConstantValidation::bounded(ConstantPolicy {
        max_rows: 1024,
        max_array_nodes: 4096,
        max_logical_elements: 1_000_000,
        max_retained_buffer_bytes: 4_194_304,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 16,
        max_metadata_bytes: 1_048_576,
        max_library_validation_work: 16_777_216,
        max_library_validation_bytes: 16_777_216,
    });

pub(crate) fn time_modes() -> impl Iterator<Item = (bool, DecimalOverflowPolicy)> {
    [false, true].into_iter().flat_map(|allow| {
        [
            DecimalOverflowPolicy::OutputNull,
            DecimalOverflowPolicy::ReportError,
        ]
        .into_iter()
        .map(move |policy| (allow, policy))
    })
}

pub(crate) fn time_row(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Option<i64> {
    match recipe
        .evaluate_row(argument, ordinal, row, &RecipeControl)
        .unwrap()
    {
        CastRowResult::Null => None,
        CastRowResult::Signed(value) => Some(value),
        other => panic!("TIME recipe returned a different frozen row category: {other:?}"),
    }
}
