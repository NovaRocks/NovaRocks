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

//! Real package and exchange inputs shared by execution and RPC tests.

use crate::worker_task_execution::CompiledPackageInterpreter;
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_plan_codec::{
    physical_package_v2::test_support::decode_limits,
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use std::sync::Arc;

pub mod creation_body;

// Finite source-fixture encoding only; all decoding and retained storage
// still belong to the actual registered receiver under test.
struct FixtureUnitEncoder;
impl novarocks_arrow_batch_codec::UnitObserver for FixtureUnitEncoder {
    type Error = &'static str;
    fn checkpoint(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn before_allocation(&mut self, _: std::alloc::Layout) -> Result<(), Self::Error> {
        Ok(())
    }
    fn before_metadata_verification(&mut self, _: &[u8]) -> Result<(), Self::Error> {
        unreachable!("fixture encoder does not decode")
    }
    fn copy_body(&mut self, _: &[u8]) -> Result<arrow::buffer::Buffer, Self::Error> {
        unreachable!("fixture encoder does not decode")
    }
    fn before_arrow_decode(
        &mut self,
        _: &arrow::datatypes::Schema,
        _: arrow::ipc::RecordBatch<'_>,
        _: &arrow::buffer::Buffer,
        _: &std::collections::HashMap<i64, arrow::array::ArrayRef>,
        _: novarocks_arrow_batch_codec::DecodeKind,
    ) -> Result<(), Self::Error> {
        unreachable!("fixture encoder does not decode")
    }
    fn before_recipe(
        &mut self,
        _: &[novarocks_arrow_batch_codec::RecipeField<'_>],
    ) -> Result<(), Self::Error> {
        Ok(())
    }
    fn before_unit_recipe(
        &mut self,
        _: &novarocks_arrow_batch_codec::BatchRecipe,
        _: &[u8],
    ) -> Result<(), Self::Error> {
        Ok(())
    }
    fn project_carrier(
        &mut self,
        _: usize,
        _: &arrow::array::ArrayRef,
        _: &arrow::datatypes::DataType,
    ) -> Result<arrow::array::ArrayRef, Self::Error> {
        Err("fixture must already have its admitted scalar or dictionary carrier")
    }
    fn before_encode_batch(
        &mut self,
        _: &novarocks_arrow_batch_codec::BatchRecipe,
        _: &arrow::record_batch::RecordBatch,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
    fn before_decode_message(
        &mut self,
        _: &arrow::datatypes::Schema,
        _: arrow::ipc::RecordBatch<'_>,
        _: &[u8],
    ) -> Result<(), Self::Error> {
        unreachable!("fixture encoder does not decode")
    }
}

pub fn declared_exchange_recipe(
    schema: &novarocks_execution::exec::chunk::ChunkSchemaRef,
) -> novarocks_arrow_batch_codec::BatchRecipe {
    use novarocks_arrow_batch_codec::{BatchRecipe, RecipeField, RepresentationPolicy};
    use novarocks_scalar_types::{CarrierNullabilityPolicy, FunctionValueType};
    let declarations = schema
        .slots()
        .iter()
        .map(|slot| {
            FunctionValueType::try_from_typed_binding(slot.typed_binding().clone()).unwrap()
        })
        .collect::<Vec<_>>();
    let fields = schema.arrow_schema_ref();
    let views = fields
        .fields()
        .iter()
        .zip(&declarations)
        .map(|(field, value_type)| RecipeField {
            field,
            value_type,
            representation: if matches!(
                field.data_type(),
                arrow::datatypes::DataType::Utf8 | arrow::datatypes::DataType::LargeUtf8
            ) {
                RepresentationPolicy::CanonicalOrInt32Utf8Dictionary
            } else {
                RepresentationPolicy::Exact
            },
            nullability: CarrierNullabilityPolicy::Permissive,
        })
        .collect::<Vec<_>>();
    BatchRecipe::try_new(&views, &mut FixtureUnitEncoder).unwrap()
}

pub fn encode_declared_exchange_unit(chunk: &novarocks_execution::exec::chunk::Chunk) -> Vec<u8> {
    let recipe = declared_exchange_recipe(&chunk.chunk_schema_ref());
    novarocks_arrow_batch_codec::encode_unit(&recipe, chunk.record_batch(), &mut FixtureUnitEncoder)
        .unwrap()
}

pub fn interpreter_with_functions(
    functions: Arc<PureEngineFunctionCatalog>,
) -> CompiledPackageInterpreter<std::convert::Infallible> {
    let connectors = PureConnectorProgramCatalog::<std::convert::Infallible>::try_new(
        &[],
        vec![],
        &creation_body::Control,
    )
    .expect("empty connector catalog");
    CompiledPackageInterpreter::new(
        FragmentDecodeResourceModel::try_new(&creation_body::Control).expect("decode model"),
        decode_limits(),
        functions,
        Arc::new(connectors),
    )
}
