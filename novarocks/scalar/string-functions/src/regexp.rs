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

mod f10;

use f10::RegexpOperation;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionCatalogError, FunctionPublicSignature,
    authoring::{
        CharacterKind, CharacterWidth, Signature, TypeSpec,
        control::{ControlOperation, definition},
        fixed::Nullability,
    },
};
use std::sync::Arc;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let source = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("x"));
    let pattern = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("p"));
    let replacement = TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument("y"));
    let replaced = TypeSpec::Character(
        CharacterKind::Varchar,
        CharacterWidth::RegexpReplace {
            source: "x",
            replacement: "y",
        },
    );
    let signature = |late: Vec<TypeSpec>, result| {
        let mut args = vec![source.clone(), pattern.clone()];
        args.extend(late);
        Signature::new(args, result)
    };
    let extract = |result: TypeSpec| {
        vec![
            signature(vec![], result.clone()),
            signature(vec![TypeSpec::Int64], result),
        ]
    };
    let mut register =
        |name: &str, operation: RegexpOperation, signatures: Vec<Signature>, nullable| {
            builder.register(definition(
                name,
                ControlOperation::OrderedRegexp(Arc::new(operation)),
                signatures,
                nullable,
            )?)
        };
    for (name, operation, result, public, description) in [
        (
            "regexp_like",
            RegexpOperation::Like,
            TypeSpec::Boolean,
            "boolean",
            "Returns whether the pattern is contained within the string",
        ),
        (
            "regexp_split",
            RegexpOperation::Split,
            TypeSpec::List(Box::new(source.clone())),
            "array(varchar(x))",
            "Returns array of strings split by pattern",
        ),
    ] {
        let mut typed = signature(vec![], result);
        let mut form = FunctionPublicSignature::new("varchar(x), joniregexp", public, description);
        form.deterministic = Some(true);
        typed.set_public_forms(vec![form]);
        register(name, operation, vec![typed], Nullability::Any)?;
    }
    register(
        "regexp_count",
        RegexpOperation::Count,
        vec![signature(vec![], TypeSpec::Int64)],
        Nullability::Any,
    )?;
    register(
        "regexp_position",
        RegexpOperation::Position,
        (0..=2)
            .map(|late| signature(vec![TypeSpec::Int32; late], TypeSpec::Int32))
            .collect(),
        Nullability::Any,
    )?;
    register(
        "regexp_extract",
        RegexpOperation::Extract,
        extract(source.clone()),
        Nullability::Nullable,
    )?;
    register(
        "regexp_extract_all",
        RegexpOperation::ExtractAll,
        extract(TypeSpec::List(Box::new(source.clone()))),
        Nullability::Any,
    )?;
    register(
        "regexp_replace",
        RegexpOperation::Replace,
        vec![
            signature(vec![], source.clone()),
            signature(vec![replacement], replaced),
        ],
        Nullability::Any,
    )
}
