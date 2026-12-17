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

use crate::{
    EngineFunctionCatalogBuilder, FunctionCatalogError, FunctionKind, FunctionVisibility,
    authoring::{
        Implementation, Signature, TypeSpec,
        fixed::{FixedRules, fixed_registration},
    },
};
pub(super) fn register_windows(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let mut register =
        |name: &str,
         signatures: Vec<Signature>,
         effects: crate::authoring::FunctionEffectDeclaration,
         definition: fn(
            &str,
            crate::FunctionBindingDeclaration,
            crate::authoring::fixed::FixedResolver,
        ) -> Result<crate::FunctionDefinition, FunctionCatalogError>| {
            let registration = fixed_registration(
                name,
                FunctionKind::Window,
                FunctionVisibility::Public,
                signatures,
                FixedRules::default(),
                Implementation::MetadataOnly(effects),
            )?;
            builder.register(definition(
                name,
                registration.declaration,
                registration.resolver,
            )?)
        };
    use super::{
        window_ntile_owner as ntile, window_offset_owner as offset,
        window_ranking_owner as ranking, window_value_owner as value,
    };
    use TypeSpec::*;
    for name in ["rank", "dense_rank", "row_number"] {
        register(
            name,
            vec![Signature::new(vec![], Int64)],
            ranking::effects(),
            ranking::definition,
        )?;
    }
    for name in ["cume_dist", "percent_rank"] {
        register(
            name,
            vec![Signature::new(vec![], Float64)],
            ranking::effects(),
            ranking::definition,
        )?;
    }
    register(
        "ntile",
        vec![Signature::new(vec![Int64], Int64)],
        ntile::effects(),
        ntile::definition,
    )?;
    for name in ["lag", "lead"] {
        register(
            name,
            vec![
                Signature::new(vec![Any("T")], Any("T")),
                Signature::new(vec![Any("T"), Int64], Any("T")),
                Signature::new(vec![Any("T"), Int64, Any("D")], Any("T")),
            ],
            offset::effects(),
            offset::definition,
        )?;
    }
    for name in ["first_value", "last_value"] {
        register(
            name,
            vec![Signature::new(vec![Any("T")], Any("T"))],
            value::effects(),
            value::definition,
        )?;
    }
    Ok(())
}
