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
//! Collection lambda signatures and their selected algorithms.
mod kernel;

use kernel::Operation;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionCatalogError,
    authoring::collection_lambda::{self, CollectionLambdaSignature, FixedBody::*, ResultShape::*},
};

pub(super) fn register_reduce(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "reduce",
            false,
            2,
            "(array(T),S,function(S,T,S),function(S,R))",
            "R",
            None,
            Reduce,
        )?,
        |call, bodies, control| kernel::prepare_kernel(Operation::Reduce, call, bodies, control),
    )
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "transform",
            false,
            1,
            "(array(T),function(T,U))",
            "array(U)",
            None,
            ListOfBody,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::Transform, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "filter",
            false,
            1,
            "(array(T),function(T,boolean))",
            "array(T)",
            Some(Boolean),
            Collection,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::Filter, call, body, control),
    )?;
    builder.register_partial_collection_lambda(
        "collection-functions",
        CollectionLambdaSignature::new(
            "array_sort",
            false,
            2,
            "(array(T),function(T,T,integer))",
            "array(T)",
            Some(Integer),
            Collection,
        )?,
        Some(|call, body, control| kernel::prepare_kernel(Operation::Sort, call, body, control)),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "any_match",
            false,
            1,
            "(array(T),function(T,boolean))",
            "boolean",
            Some(Boolean),
            Match,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::Any, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "all_match",
            false,
            1,
            "(array(T),function(T,boolean))",
            "boolean",
            Some(Boolean),
            Match,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::All, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "map_filter",
            true,
            2,
            "(map(K,V),function(K,V,boolean))",
            "map(K,V)",
            Some(Boolean),
            Collection,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::MapFilter, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "transform_keys",
            true,
            2,
            "(map(K1,V),function(K1,V,K2))",
            "map(K2,V)",
            None,
            MapKeyOfBody,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::TransformKeys, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "transform_values",
            true,
            2,
            "(map(K,V1),function(K,V1,V2))",
            "map(K,V2)",
            None,
            MapValueOfBody,
        )?,
        |call, body, control| {
            kernel::prepare_kernel(Operation::TransformValues, call, body, control)
        },
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "none_match",
            false,
            1,
            "(array(T),function(T,boolean))",
            "boolean",
            Some(Boolean),
            Match,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::NoneMatch, call, body, control),
    )?;
    builder.register_partial_collection_lambda(
        "collection-functions",
        CollectionLambdaSignature::new(
            "array_first",
            false,
            1,
            "(array(E),function(E,boolean))",
            "E",
            Some(Boolean),
            FirstMatch,
        )?,
        Some(|call, body, control| {
            kernel::prepare_kernel(Operation::FirstMatch, call, body, control)
        }),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "zip_with",
            false,
            2,
            "(array(T),array(U),function(T,U,R))",
            "array(R)",
            None,
            Zip,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::Zip, call, body, control),
    )?;
    collection_lambda::register(
        builder,
        CollectionLambdaSignature::new(
            "map_zip_with",
            true,
            3,
            "(map(K,V1),map(K,V2),function(K,V1,V2,V3))",
            "map(K,V3)",
            None,
            MapZip,
        )?,
        |call, body, control| kernel::prepare_kernel(Operation::MapZip, call, body, control),
    )?;
    Ok(())
}
