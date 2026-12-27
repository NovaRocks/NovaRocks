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

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionCatalogError,
    authoring::{
        Signature,
        TypeSpec::{Any, Boolean},
        control::{ControlOperation, definition},
        fixed::Nullability,
    },
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for (name, operation, signature, nullable) in [
        (
            "try",
            ControlOperation::Try,
            Signature::new(vec![Any("T")], Any("T")),
            Nullability::Nullable,
        ),
        (
            "if",
            ControlOperation::If,
            Signature::new(vec![Boolean, Any("T"), Any("T")], Any("T")),
            Nullability::Branches,
        ),
        (
            "ifnull",
            ControlOperation::Coalesce,
            Signature::new(vec![Any("T"), Any("T")], Any("T")),
            Nullability::All,
        ),
        (
            "coalesce",
            ControlOperation::Coalesce,
            Signature::variadic(vec![Any("T")], Any("T")),
            Nullability::All,
        ),
    ] {
        builder.register(definition(name, operation, [signature], nullable)?)?;
    }
    Ok(())
}
