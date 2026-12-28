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

//! Traditional JSON functions with ordered, strict inputs.
// Design: ADR-0359 (docs/adr/ADR-0359-keep-legacy-json-paths-typed-and-numeric-spellings-separate.md)
mod native;
mod text;
use super::*;
use json_value::Scalar;
use novarocks_functions::{
    authoring::row::{BigInt, Boolean, Double, JsonPath, RowOutput},
    legacy_json_path::Path,
};

type Read<T> = Result<Option<T>, JsonError>;
#[derive(Clone, Copy)]
enum Needle<'a> {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(&'a str),
}
impl Needle<'_> {
    fn number(self, raw: &str, row: &RowWork<'_>) -> Result<bool, KernelFailure> {
        // The lexer has already checked the complete token. A signed i64
        // occupies at most 20 bytes, and JSON disallows redundant leading zeros.
        Ok(match self {
            Self::Int(i) if raw.len() <= 20 => raw.parse::<i64>() == Ok(i),
            Self::Float(f) if row.opaque(|| raw.contains(['.', 'e', 'E']))? => {
                row.parse_double(raw)? == Some(f)
            }
            _ => false,
        })
    }
}

fn allocate(len: usize, work: &mut impl JsonWork) -> Result<String, JsonError> {
    work.reserve_output(len)?;
    let mut text = String::new();
    text.try_reserve_exact(len)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(text)
}

fn copy_text(s: &str, work: &mut impl JsonWork) -> Result<String, JsonError> {
    let mut out = allocate(s.len(), work)?;
    for ch in s.chars() {
        work.step()?;
        out.push(ch);
    }
    Ok(out)
}

fn path<'a>(bytes: &'a [u8], work: &mut impl JsonWork) -> Result<Path<'a>, KernelFailure> {
    for _ in bytes.chunks(32) {
        work.step()?;
    }
    let invalid = || internal("invalid nominal JsonPath value");
    let value = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    Path::parse(value, || work.step())?.ok_or_else(invalid)
}

fn finish<T>(result: Read<T>) -> Result<RowResult<T>, RowFailure> {
    match result {
        Ok(Some(value)) => Ok(RowResult::Value(value)),
        Ok(None) | Err(JsonError::InvalidText(_) | JsonError::Depth) => Ok(RowResult::Null),
        Err(other) => Err(format_failure(other)),
    }
}

// Every expansion fixes both the marker tuple and the writer. The two
// readers only share SQL null/error handling and row admission.
macro_rules! kernel {
    ($name:ident, $input:ty => $out:ty, |$args:ident,$writer:ident,$row:ident,$work:ident|$body:block) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $input;
            type Output = $out;
            stateless!();
            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                $args: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                $row: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let $work = &mut $row.json()?;
                $body
            }
        }
    };
}

macro_rules! search {
    ($name:ident,$doc:ty,$module:ident,$arg:ty,$kind:ident)=>{
        kernel!($name,($doc,$arg)=>Boolean,|args,_writer,row,work|{
            let search=Needle::$kind(required(args.1)?);
            if matches!(search,Needle::Float(f) if !f.is_finite()){
                return Ok(RowResult::Value(false))
            }
            finish($module::contains(required(args.0)?,search,row,work))
        });
    }
}

macro_rules! readers {
    ($doc:ty,$module:ident,$scalar:ident,$length:ident,$get:ident,$size:ident,$extract:ident,$value:ident,
        $boolean:ident,$integer:ident,$float:ident,$text:ident)=>{
        kernel!($scalar,$doc=>Boolean,|arg,_writer,row,work|{
            match $module::scalar(required(arg)?,work){
                Ok(Some(value))=>Ok(RowResult::Value(value)),
                Ok(None)=>Err(internal("missing JSON scalar classification").into()),
                Err(e)=>Err(item_failure(e,kernel_reason::INVALID_FUNCTION_ARGUMENT)),
            }
        });
        kernel!($length,$doc=>BigInt,|arg,_writer,row,work|{
            finish($module::length(required(arg)?,work))
        });
        kernel!($get,($doc,BigInt)=>Json,|args,writer,row,work|{
            let result=$module::get(required(args.0)?,required(args.1)?,work);
            if let RowResult::Value(bytes)=finish(result)?{
                writer.append(&bytes)?;
                return Ok(RowResult::Value(()))
            }
            Ok(RowResult::Null)
        });
        kernel!($size,($doc,JsonPath)=>BigInt,|args,_writer,row,work|{
            let path=path(required(args.1)?,work)?;
            finish($module::size(required(args.0)?,path,work))
        });
        kernel!($value,($doc,JsonPath)=>Json,|args,writer,row,work|{
            let path=path(required(args.1)?,work)?;
            let result=$module::extract_value(required(args.0)?,path,work);
            if let RowResult::Value(bytes)=finish(result)?{
                writer.append(&bytes)?;
                return Ok(RowResult::Value(()))
            }
            Ok(RowResult::Null)
        });
        kernel!($extract,($doc,JsonPath)=>Text,|args,writer,row,work|{
            let path=path(required(args.1)?,work)?;
            let result=$module::extract(required(args.0)?,path,row,work);
            if let RowResult::Value(text)=finish(result)?{
                writer.append(&text)?;
                return Ok(RowResult::Value(()))
            }
            Ok(RowResult::Null)
        });
        search!($boolean,$doc,$module,Boolean,Bool);
        search!($integer,$doc,$module,BigInt,Int);
        search!($float,$doc,$module,Double,Float);
        search!($text,$doc,$module,JsonText,Text);
    }
}
readers!(
    Json,
    native,
    ScalarJson,
    LengthJson,
    GetJson,
    SizeJson,
    ExtractJson,
    ValueJson,
    BoolJson,
    IntJson,
    DoubleJson,
    StringJson
);
readers!(
    JsonText,
    text,
    ScalarText,
    LengthText,
    GetText,
    SizeText,
    ExtractText,
    ValueText,
    BoolText,
    IntText,
    DoubleText,
    StringText
);

fn varchar(width: &'static str) -> TypeSpec {
    TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument(width))
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec as T;
    for (name, functions) in [
        (
            "is_json_scalar",
            vec![
                (T::Json, None, T::Boolean, RowKernelFactory::new(ScalarJson)),
                (
                    varchar("x"),
                    None,
                    T::Boolean,
                    RowKernelFactory::new(ScalarText),
                ),
            ],
        ),
        (
            "json_array_length",
            vec![
                (T::Json, None, T::Int64, RowKernelFactory::new(LengthJson)),
                (
                    varchar("x"),
                    None,
                    T::Int64,
                    RowKernelFactory::new(LengthText),
                ),
            ],
        ),
        (
            "json_array_get",
            vec![
                (
                    T::Json,
                    Some(T::Int64),
                    T::Json,
                    RowKernelFactory::new(GetJson),
                ),
                (
                    varchar("x"),
                    Some(T::Int64),
                    T::Json,
                    RowKernelFactory::new(GetText),
                ),
            ],
        ),
        (
            "json_size",
            vec![
                (
                    T::Json,
                    Some(T::JsonPath),
                    T::Int64,
                    RowKernelFactory::new(SizeJson),
                ),
                (
                    varchar("x"),
                    Some(T::JsonPath),
                    T::Int64,
                    RowKernelFactory::new(SizeText),
                ),
            ],
        ),
        (
            "json_extract",
            vec![
                (
                    T::Json,
                    Some(T::JsonPath),
                    T::Json,
                    RowKernelFactory::new(ValueJson),
                ),
                (
                    varchar("x"),
                    Some(T::JsonPath),
                    T::Json,
                    RowKernelFactory::new(ValueText),
                ),
            ],
        ),
        (
            "json_extract_scalar",
            vec![
                (
                    T::Json,
                    Some(T::JsonPath),
                    T::Utf8,
                    RowKernelFactory::new(ExtractJson),
                ),
                (
                    varchar("x"),
                    Some(T::JsonPath),
                    varchar("x"),
                    RowKernelFactory::new(ExtractText),
                ),
            ],
        ),
        (
            "json_array_contains",
            vec![
                (
                    T::Json,
                    Some(T::Boolean),
                    T::Boolean,
                    RowKernelFactory::new(BoolJson),
                ),
                (
                    T::Json,
                    Some(T::Int64),
                    T::Boolean,
                    RowKernelFactory::new(IntJson),
                ),
                (
                    T::Json,
                    Some(T::Float64),
                    T::Boolean,
                    RowKernelFactory::new(DoubleJson),
                ),
                (
                    T::Json,
                    Some(varchar("x")),
                    T::Boolean,
                    RowKernelFactory::new(StringJson),
                ),
                (
                    varchar("x"),
                    Some(T::Boolean),
                    T::Boolean,
                    RowKernelFactory::new(BoolText),
                ),
                (
                    varchar("x"),
                    Some(T::Int64),
                    T::Boolean,
                    RowKernelFactory::new(IntText),
                ),
                (
                    varchar("x"),
                    Some(T::Float64),
                    T::Boolean,
                    RowKernelFactory::new(DoubleText),
                ),
                (
                    varchar("x"),
                    Some(varchar("y")),
                    T::Boolean,
                    RowKernelFactory::new(StringText),
                ),
            ],
        ),
    ] {
        let mut overloads = Vec::new();
        for (document, second, result, factory) in functions {
            let scalar = name == "is_json_scalar";
            let raises = scalar && document != T::Json;
            let mut inputs = vec![document];
            inputs.extend(second);
            let unbounded = result == T::Utf8;
            let signature = Signature::new(inputs, result);
            let signature = if unbounded {
                signature.with_explicit_result_layout()
            } else {
                signature
            };
            overloads.push(ScalarOverload {
                signature,
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: if raises {
                        FunctionIntrinsicRowError::MayRaise
                    } else {
                        FunctionIntrinsicRowError::NoRowError
                    },
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: Box::new([]),
                },
                implementation_id: PureImplementationId::try_new(format!(
                    "builtin.scalar/{name}/json-value-v1"
                ))?,
                result_type: if scalar {
                    Some(|args, _, _| {
                        Ok(ScalarResultType::Declared {
                            nullable: args[0].nullable(),
                        })
                    })
                } else {
                    Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true }))
                },
                static_row_error: None,
                preimage: None,
                refine_effects: None,
                implementation: ScalarImplementation::Row(factory),
            });
        }
        let facts = ScalarFunctionFacts {
            name,
            visibility: FunctionVisibility::Public,
            description: "",
        };
        builder.register_partial_scalar("JSON", ScalarPartialDefinition { facts, overloads })?;
    }
    Ok(())
}
