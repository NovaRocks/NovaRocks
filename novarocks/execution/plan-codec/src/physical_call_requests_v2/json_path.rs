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
    allocation_exit_v2::reserve_exit,
    physical_semantics_v2::{
        decode_semantic_parameter_reference_in, encode_semantic_parameter_reference_in,
    },
};
use novarocks_constant_types::{ConstantPoolId, ConstantReference};
use novarocks_function_types::json_path::*;
use novarocks_proto::call_request as wire;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, FunctionId, FunctionOverloadId, FunctionValueType,
    SemanticParameterRef, ValueTypeStorageLifetime,
};

use super::CallRequestCodecError as Error;

mod resources;
pub(crate) use resources::{DecodeFact, visit_decode_facts, visit_encode_allocations};

fn invalid() -> Error {
    Error::InvalidShape("invalid SQL/JSON path request representation")
}

fn required<T>(value: Option<T>) -> Result<T, Error> {
    value.ok_or_else(invalid)
}

fn map_vec<T, U>(
    items: &[T],
    work: &mut CompileCheckpoints<'_>,
    mut map: impl FnMut(&T, &mut CompileCheckpoints<'_>) -> Result<U, Error>,
) -> Result<Vec<U>, Error> {
    work.flush()?;
    let mut output = Vec::new();
    reserve_exit::<Error>(output.try_reserve_exact(items.len()), work)?;
    for item in items {
        output.push(map(item, work)?);
        work.step()?;
    }
    Ok(output)
}

fn copy_text(s: &str, work: &mut CompileCheckpoints<'_>) -> Result<String, Error> {
    let mut out = String::new();
    work.flush()?;
    reserve_exit::<Error>(out.try_reserve_exact(s.len()), work)?;
    let mut remaining = s;
    while !remaining.is_empty() {
        let end = remaining.floor_char_boundary(remaining.len().min(256));
        let (part, rest) = remaining.split_at(end);
        out.push_str(part);
        remaining = rest;
        work.step()?;
    }
    Ok(out)
}

fn copy_boxed_text(s: &str, work: &mut CompileCheckpoints<'_>) -> Result<Box<str>, Error> {
    let output = copy_text(s, work)?;
    work.flush()?;
    Ok(output.into_boxed_str())
}

// Zero is unspecified. Tags are supplied by the dedicated wire enumeration.
macro_rules! enums {
    ($get:ident, $read:ident, $logical:ident, $wire:path, {$($variant:ident => $tag:ident),+ $(,)?}) => {
        fn $get(input: $logical) -> i32 {
            use $wire as Tag;
            match input { $($logical::$variant => Tag::$tag as i32),+ }
        }

        fn $read(input: i32) -> Result<$logical, Error> {
            use $wire as Tag;
            match Tag::try_from(input) {
                $(Ok(Tag::$tag) => Ok($logical::$variant),)+
                _ => Err(invalid()),
            }
        }
    }
}
enums!(mode, read_mode, JsonPathMode, wire::json_path::Mode, {Lax => Lax, Strict => Strict});
enums!(exists_error, read_exists_error, JsonPathExistsError, wire::json_path_exists::Behavior, {
    False => False, True => True, Unknown => Unknown, Error => Error
});
enums!(value_behavior, read_value_behavior, JsonPathValueBehavior, wire::json_path_value::Behavior, {
    Null => Null, Error => Error, Default => Default
});
enums!(items_error, read_items_error, JsonPathItemsError, wire::json_path_items::Behavior, {
    Empty => Empty, Error => Error
});
enums!(query_behavior, read_query_behavior, JsonPathQueryBehavior, wire::json_path_query::Behavior, {
    Null => Null, Error => Error, EmptyArray => EmptyArray, EmptyObject => EmptyObject
});
enums!(wrapper, read_wrapper, JsonPathWrapper, wire::json_path_query::Wrapper, {
    None => None, Conditional => Conditional, Unconditional => Unconditional
});
enums!(unary, read_unary, JsonPathUnary, wire::json_path_unary::Operation, {
    Plus => Plus, Minus => Minus
});
enums!(arithmetic, read_arithmetic, JsonPathBinary, wire::json_path_arithmetic::Operation, {
    Add => Add, Subtract => Subtract, Multiply => Multiply, Divide => Divide, Remainder => Modulus
});
enums!(comparison, read_comparison, JsonPathComparison, wire::json_path_comparison::Operation, {
    Equal => Equal, NotEqual => NotEqual, Less => Less, LessEqual => LessOrEqual, Greater => Greater,
    GreaterEqual => GreaterOrEqual
});
enums!(domain, read_domain, JsonPathTypeDomain, wire::json_path_dynamic_dispatch::Domain, {
    Numeric => Numeric, Comparable => Comparable, TextOrNumeric => TextOrNumeric, Text => Text,
    ScalarResult => ScalarResult
});
enums!(rules, read_rules, JsonPathDispatchRules, wire::json_path_dynamic_dispatch::Rules, {
    Arithmetic => Arithmetic, Comparison => Comparison, ItemConversion => ItemConversion,
    ValueConversion => ValueConversion
});
enums!(failure, read_failure, JsonPathDataFailure, wire::json_path_dynamic_dispatch::Failure, {
    Path => Path, UnknownPredicate => UnknownPredicate, ScalarResult => ScalarResult
});

use wire::JsonPathFormat as Format;

fn format(input: JsonPathInputFormat) -> i32 {
    (match input {
        JsonPathInputFormat::JsonValue => Format::JsonValue,
        JsonPathInputFormat::Text => Format::Text,
        JsonPathInputFormat::Binary(JsonPathEncoding::Utf8) => Format::BinaryUtf8,
        JsonPathInputFormat::Binary(JsonPathEncoding::Utf16) => Format::BinaryUtf16,
        JsonPathInputFormat::Binary(JsonPathEncoding::Utf32) => Format::BinaryUtf32,
        JsonPathInputFormat::SqlValue => Format::SqlValue,
    }) as i32
}

fn read_format(input: i32) -> Result<JsonPathInputFormat, Error> {
    Ok(match Format::try_from(input) {
        Ok(Format::JsonValue) => JsonPathInputFormat::JsonValue,
        Ok(Format::Text) => JsonPathInputFormat::Text,
        Ok(Format::BinaryUtf8) => JsonPathInputFormat::Binary(JsonPathEncoding::Utf8),
        Ok(Format::BinaryUtf16) => JsonPathInputFormat::Binary(JsonPathEncoding::Utf16),
        Ok(Format::BinaryUtf32) => JsonPathInputFormat::Binary(JsonPathEncoding::Utf32),
        Ok(Format::SqlValue) => JsonPathInputFormat::SqlValue,
        _ => return Err(invalid()),
    })
}

struct TypeIds<'a>(std::slice::Iter<'a, u32>);

impl TypeIds<'_> {
    fn take(&mut self) -> Result<Option<u32>, Error> {
        Ok(Some(*required(self.0.next())?))
    }
}

pub(super) fn encode(
    path: &JsonPathCall<ConstantReference>,
    type_ids: &[u32],
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::JsonPathCall, Error> {
    let mut types = TypeIds(type_ids.iter());
    let paths = preorder(path, |path| &path.parts().children, work)?;
    let paths = map_vec(&paths, work, |path, work| {
        encode_path(path, &mut types, work)
    })?;
    if types.0.next().is_some() {
        return Err(invalid());
    }
    Ok(wire::JsonPathCall { paths })
}

/// Trees travel as lists. An item is followed by its children, each with its
/// own children.
fn preorder<'a, T>(
    root: &'a T,
    children: impl Fn(&'a T) -> &'a [T],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<&'a T>, Error> {
    let mut pending = vec![root];
    let mut output = Vec::new();
    while let Some(item) = pending.pop() {
        let children = children(item);
        reserve_exit::<Error>(pending.try_reserve(children.len()), work)?;
        pending.extend(children.iter().rev());
        reserve_exit::<Error>(output.try_reserve(1), work)?;
        output.push(item);
        work.step()?;
    }
    Ok(output)
}

fn from_preorder<T, U>(
    items: &[T],
    child_count: impl Fn(&T) -> u32,
    work: &mut CompileCheckpoints<'_>,
    mut build: impl FnMut(&T, Box<[U]>, &mut CompileCheckpoints<'_>) -> Result<U, Error>,
) -> Result<U, Error> {
    // In reverse, the children of an item are the last ones built.
    let mut built = Vec::new();
    work.flush()?;
    reserve_exit::<Error>(built.try_reserve_exact(items.len()), work)?;
    for item in items.iter().rev() {
        let count = usize::try_from(child_count(item)).map_err(|_| invalid())?;
        let first = built.len().checked_sub(count).ok_or_else(invalid)?;
        let mut children = Vec::new();
        work.flush()?;
        reserve_exit::<Error>(children.try_reserve_exact(count), work)?;
        children.extend(built.drain(first..).rev());
        built.push(build(item, children.into_boxed_slice(), work)?);
        work.step()?;
    }
    let root = built.pop();
    root.filter(|_| built.is_empty()).ok_or_else(invalid)
}

fn encode_path(
    path: &JsonPathCall<ConstantReference>,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::JsonPath, Error> {
    let parts = path.parts();
    let inputs = map_vec(&parts.inputs, work, |input, _| {
        Ok(wire::JsonPathInput {
            value_type_id: types.take()?,
            format: format(input.format),
        })
    })?;
    let nodes = map_vec(&parts.nodes, work, |node, work| {
        Ok(wire::JsonPathNode {
            subtree_start: node.subtree_start,
            kind: Some(encode_node(&node.step, types, work)?),
        })
    })?;
    let result_value_type_id = types.take()?;
    let policy = encode_policy(&parts.policy, types, work)?;
    Ok(wire::JsonPath {
        mode: mode(parts.mode),
        inputs,
        nodes,
        result_value_type_id,
        policy: Some(policy),
        child_count: u32::try_from(parts.children.len()).map_err(|_| invalid())?,
    })
}

fn row_members(rows: &JsonPathRows) -> &[JsonPathRows] {
    match rows {
        JsonPathRows::Path => &[],
        JsonPathRows::Union(members) | JsonPathRows::Cross(members) => members,
    }
}

fn encode_rows(
    rows: &JsonPathRows,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<wire::JsonPathRows>, Error> {
    use wire::json_path_rows::Kind;
    let rows = preorder(rows, row_members, work)?;
    map_vec(&rows, work, |rows, _| {
        let kind = match rows {
            JsonPathRows::Path => Kind::Path,
            JsonPathRows::Union(_) => Kind::Union,
            JsonPathRows::Cross(_) => Kind::Cross,
        };
        Ok(wire::JsonPathRows {
            kind: kind as i32,
            member_count: u32::try_from(row_members(rows).len()).map_err(|_| invalid())?,
        })
    })
}

fn decode_rows(
    input: &[wire::JsonPathRows],
    work: &mut CompileCheckpoints<'_>,
) -> Result<JsonPathRows, Error> {
    use wire::json_path_rows::Kind;
    from_preorder(
        input,
        |rows| rows.member_count,
        work,
        |rows, members, _| match Kind::try_from(rows.kind) {
            Ok(Kind::Path) if members.is_empty() => Ok(JsonPathRows::Path),
            Ok(Kind::Union) => Ok(JsonPathRows::Union(members)),
            Ok(Kind::Cross) => Ok(JsonPathRows::Cross(members)),
            _ => Err(invalid()),
        },
    )
}

fn encode_policy(
    policy: &JsonPathPolicy,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::json_path::Policy, Error> {
    use wire::json_path::Policy as Out;
    Ok(match policy {
        JsonPathPolicy::Exists { on_error } => Out::Exists(wire::JsonPathExists {
            on_error: exists_error(*on_error),
        }),
        JsonPathPolicy::Value {
            on_empty,
            on_error,
            conversion,
        } => Out::Value(wire::JsonPathValue {
            on_empty: value_behavior(*on_empty),
            on_error: value_behavior(*on_error),
            conversion: Some(encode_dispatch(conversion, types, work)?),
        }),
        JsonPathPolicy::Items { on_error, nested } => Out::Items(wire::JsonPathItems {
            on_error: items_error(*on_error),
            nested: match nested {
                Some(nested) => Some(wire::JsonPathNesting {
                    outer: nested.outer,
                    rows: encode_rows(&nested.rows, work)?,
                }),
                None => None,
            },
        }),
        JsonPathPolicy::Query {
            on_empty,
            on_error,
            wrapper: wrap,
            output,
        } => {
            let (target, omit_quotes) = match *output {
                JsonPathOutput::JsonValue => (JsonPathInputFormat::JsonValue, false),
                JsonPathOutput::Text { omit_quotes } => (JsonPathInputFormat::Text, omit_quotes),
                JsonPathOutput::Binary {
                    encoding,
                    omit_quotes,
                } => (JsonPathInputFormat::Binary(encoding), omit_quotes),
            };
            Out::Query(wire::JsonPathQuery {
                on_empty: query_behavior(*on_empty),
                on_error: query_behavior(*on_error),
                wrapper: wrapper(*wrap),
                format: format(target),
                omit_quotes,
            })
        }
    })
}

fn encode_node(
    node: &JsonPathStep<ConstantReference>,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::json_path_node::Kind, Error> {
    use JsonPathStep::*;
    use wire::{JsonPathLeaf as Leaf, json_path_node::Kind as W};
    let pair = |left: JsonPathNodeId, right: JsonPathNodeId| wire::JsonPathPair {
        left: Some(left.get()),
        right: Some(right.get()),
    };
    Ok(match node {
        Context => W::Leaf(Leaf::Context as i32),
        Parameter(slot) => W::Parameter(*slot),
        Current => W::Leaf(Leaf::Current as i32),
        Last => W::Leaf(Leaf::Last as i32),
        Null => W::Leaf(Leaf::Null as i32),
        Literal { value, .. } => W::Literal(wire::OriginalValueArgument {
            value_type_id: types.take()?,
            constant: Some(wire::ConstantReference {
                pool_id: Some(value.pool.get()),
                row_ordinal: value.ordinal,
            }),
        }),
        Member { base, key } => W::Member(wire::JsonPathMember {
            base: Some(base.get()),
            key: key.as_deref().map(|key| copy_text(key, work)).transpose()?,
        }),
        Descendant { base, key } => W::Descendant(wire::JsonPathMember {
            base: Some(base.get()),
            key: Some(copy_text(key, work)?),
        }),
        Array { base, subscripts } => W::Array(wire::JsonPathArray {
            base: Some(base.get()),
            subscripts: map_vec(subscripts, work, |sub, _| {
                Ok(wire::JsonPathSubscript {
                    start: Some(sub.start.get()),
                    end: sub.end.map(JsonPathNodeId::get),
                })
            })?,
        }),
        Filter { base, predicate } => W::Filter(pair(*base, *predicate)),
        Unary {
            operand,
            op,
            dispatch,
        } => W::Unary(wire::JsonPathUnary {
            operand: Some(operand.get()),
            operation: unary(*op),
            dispatch: Some(encode_dispatch(dispatch, types, work)?),
        }),
        Binary {
            left,
            right,
            op,
            dispatch,
        } => W::Binary(wire::JsonPathArithmetic {
            operands: Some(pair(*left, *right)),
            operation: arithmetic(*op),
            dispatch: Some(encode_dispatch(dispatch, types, work)?),
        }),
        Method { base, method } => W::Method(encode_method(*base, method, types, work)?),
        Comparison {
            left,
            right,
            op,
            dispatch,
        } => W::Comparison(wire::JsonPathComparison {
            operands: Some(pair(*left, *right)),
            operation: comparison(*op),
            dispatch: Some(encode_dispatch(dispatch, types, work)?),
        }),
        And(left, right) => W::And(pair(*left, *right)),
        Or(left, right) => W::Or(pair(*left, *right)),
        Not(value) => W::Not(value.get()),
        Exists(value) => W::Exists(value.get()),
        IsUnknown(value) => W::IsUnknown(value.get()),
        StartsWith { value, prefix } => W::StartsWith(pair(*value, *prefix)),
        LikeRegex {
            value,
            pattern,
            flags,
        } => W::LikeRegex(wire::JsonPathRegex {
            value: Some(value.get()),
            pattern: Some(copy_text(pattern, work)?),
            case_insensitive: flags.case_insensitive,
            multi_line: flags.multi_line,
            dot_all: flags.dot_all,
            extended: flags.extended,
        }),
    })
}

fn encode_method(
    base: JsonPathNodeId,
    method: &JsonPathMethod,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::JsonPathMethod, Error> {
    use JsonPathMethod::*;
    use wire::json_path_method::Method as W;
    let (method, dispatch, template) = match method {
        Type => (W::Type, None, None),
        Size => (W::Size, None, None),
        Double(d) => (W::Double, Some(d), None),
        Ceiling(d) => (W::Ceiling, Some(d), None),
        Floor(d) => (W::Floor, Some(d), None),
        Abs(d) => (W::Abs, Some(d), None),
        Datetime { dispatch, template } => (W::Datetime, Some(dispatch), template.as_deref()),
        KeyValue => (W::KeyValue, None, None),
    };
    Ok(wire::JsonPathMethod {
        base: Some(base.get()),
        method: method as i32,
        dispatch: dispatch
            .map(|d| encode_dispatch(d, types, work))
            .transpose()?,
        template: template.map(|t| copy_text(t, work)).transpose()?,
    })
}

fn encode_dispatch(
    dispatch: &JsonPathDispatch,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::JsonPathDispatch, Error> {
    use wire::json_path_dispatch::Kind;
    let kind = match dispatch {
        JsonPathDispatch::Static(recipe) => Kind::StaticRecipe(wire::JsonPathStaticRecipe {
            operation: Some(encode_scalar(&recipe.operation, types, work)?),
            conversions: map_vec(&recipe.conversions, work, |conversion, work| {
                Ok(wire::JsonPathConversion {
                    recipe: conversion
                        .as_ref()
                        .map(|recipe| encode_scalar(recipe, types, work))
                        .transpose()?,
                })
            })?,
            environment: map_vec(&recipe.environment, work, |reference, work| {
                Ok(encode_semantic_parameter_reference_in(reference, work)?)
            })?,
        }),
        JsonPathDispatch::Dynamic(dispatch) => {
            Kind::DynamicDispatch(wire::JsonPathDynamicDispatch {
                domain: domain(dispatch.domain),
                rules: rules(dispatch.rules),
                failure: failure(dispatch.failure),
                environment: map_vec(&dispatch.environment, work, |reference, work| {
                    Ok(encode_semantic_parameter_reference_in(reference, work)?)
                })?,
            })
        }
    };
    Ok(wire::JsonPathDispatch { kind: Some(kind) })
}

fn encode_scalar(
    recipe: &JsonPathScalarRecipe,
    types: &mut TypeIds<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<wire::JsonPathScalarRecipe, Error> {
    Ok(wire::JsonPathScalarRecipe {
        function_id: copy_text(recipe.function.as_str(), work)?,
        overload_id: copy_text(recipe.overload.as_str(), work)?,
        argument_value_type_ids: map_vec(&recipe.arguments, work, |_, _| required(types.take()?))?,
        result_value_type_id: types.take()?,
    })
}

struct Decode<'storage, V> {
    value_type: V,
    storage: &'storage ValueTypeStorageLifetime,
}

impl<V> Decode<'_, V>
where
    V: FnMut(u32, &mut CompileCheckpoints<'_>) -> Result<FunctionValueType, Error>,
{
    fn ty(
        &mut self,
        id: Option<u32>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionValueType, Error> {
        (self.value_type)(required(id)?, work)
    }

    fn path(
        &mut self,
        input: &wire::JsonPath,
        children: Box<[JsonPathCall<ConstantReference>]>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathCall<ConstantReference>, Error> {
        let parts = JsonPathCallParts {
            mode: read_mode(input.mode)?,
            inputs: map_vec(&input.inputs, work, |input, work| {
                Ok(JsonPathInput {
                    value_type: self.ty(input.value_type_id, work)?,
                    format: read_format(input.format)?,
                })
            })?
            .into_boxed_slice(),
            nodes: map_vec(&input.nodes, work, |node, work| {
                Ok(JsonPathNode {
                    subtree_start: node.subtree_start,
                    step: self.node(required(node.kind.as_ref())?, work)?,
                })
            })?
            .into_boxed_slice(),
            result_type: self.ty(input.result_value_type_id, work)?,
            policy: self.policy(required(input.policy.as_ref())?, work)?,
            children,
        };
        JsonPathCall::try_new(parts, self.storage.clone(), work).map_err(Into::into)
    }

    fn policy(
        &mut self,
        input: &wire::json_path::Policy,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathPolicy, Error> {
        use wire::json_path::Policy as W;
        Ok(match input {
            W::Exists(input) => JsonPathPolicy::Exists {
                on_error: read_exists_error(input.on_error)?,
            },
            W::Items(input) => JsonPathPolicy::Items {
                on_error: read_items_error(input.on_error)?,
                nested: match &input.nested {
                    Some(nested) => Some(JsonPathNesting {
                        outer: nested.outer,
                        rows: decode_rows(&nested.rows, work)?,
                    }),
                    None => None,
                },
            },
            W::Value(input) => JsonPathPolicy::Value {
                on_empty: read_value_behavior(input.on_empty)?,
                on_error: read_value_behavior(input.on_error)?,
                conversion: self.dispatch(required(input.conversion.as_ref())?, work)?,
            },
            W::Query(input) => {
                let output = match read_format(input.format)? {
                    JsonPathInputFormat::JsonValue if !input.omit_quotes => {
                        JsonPathOutput::JsonValue
                    }
                    JsonPathInputFormat::Text => JsonPathOutput::Text {
                        omit_quotes: input.omit_quotes,
                    },
                    JsonPathInputFormat::Binary(encoding) => JsonPathOutput::Binary {
                        encoding,
                        omit_quotes: input.omit_quotes,
                    },
                    _ => return Err(invalid()),
                };
                JsonPathPolicy::Query {
                    on_empty: read_query_behavior(input.on_empty)?,
                    on_error: read_query_behavior(input.on_error)?,
                    wrapper: read_wrapper(input.wrapper)?,
                    output,
                }
            }
        })
    }

    fn node(
        &mut self,
        input: &wire::json_path_node::Kind,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathStep<ConstantReference>, Error> {
        use JsonPathStep::*;
        use wire::{JsonPathLeaf as Leaf, json_path_node::Kind as W};
        let id = |n| Ok::<_, Error>(JsonPathNodeId::new(required(n)?));
        let pair = |p: &wire::JsonPathPair| Ok::<_, Error>((id(p.left)?, id(p.right)?));
        Ok(match input {
            W::Leaf(kind) => match Leaf::try_from(*kind) {
                Ok(Leaf::Context) => Context,
                Ok(Leaf::Current) => Current,
                Ok(Leaf::Last) => Last,
                Ok(Leaf::Null) => Null,
                _ => return Err(invalid()),
            },
            W::Parameter(slot) => Parameter(*slot),
            W::Literal(literal) => {
                let address = required(literal.constant.as_ref())?;
                Literal {
                    value: ConstantReference {
                        pool: ConstantPoolId::new(required(address.pool_id)?),
                        ordinal: address.row_ordinal,
                    },
                    value_type: self.ty(literal.value_type_id, work)?,
                }
            }
            W::Member(input) => Member {
                base: id(input.base)?,
                key: input
                    .key
                    .as_deref()
                    .map(|key| copy_boxed_text(key, work))
                    .transpose()?,
            },
            W::Descendant(input) => Descendant {
                base: id(input.base)?,
                key: copy_boxed_text(required(input.key.as_deref())?, work)?,
            },
            W::Array(input) => Array {
                base: id(input.base)?,
                subscripts: map_vec(&input.subscripts, work, |sub, _| {
                    Ok(JsonPathSubscript {
                        start: id(sub.start)?,
                        end: sub.end.map(JsonPathNodeId::new),
                    })
                })?
                .into_boxed_slice(),
            },
            W::Filter(input) => {
                let (base, predicate) = pair(input)?;
                Filter { base, predicate }
            }
            W::Unary(input) => Unary {
                operand: id(input.operand)?,
                op: read_unary(input.operation)?,
                dispatch: self.dispatch(required(input.dispatch.as_ref())?, work)?,
            },
            W::Binary(input) => {
                let (left, right) = pair(required(input.operands.as_ref())?)?;
                Binary {
                    left,
                    right,
                    op: read_arithmetic(input.operation)?,
                    dispatch: self.dispatch(required(input.dispatch.as_ref())?, work)?,
                }
            }
            W::Method(input) => Method {
                base: id(input.base)?,
                method: self.method(input, work)?,
            },
            W::Comparison(input) => {
                let (left, right) = pair(required(input.operands.as_ref())?)?;
                Comparison {
                    left,
                    right,
                    op: read_comparison(input.operation)?,
                    dispatch: self.dispatch(required(input.dispatch.as_ref())?, work)?,
                }
            }
            W::And(input) => {
                let (left, right) = pair(input)?;
                And(left, right)
            }
            W::Or(input) => {
                let (left, right) = pair(input)?;
                Or(left, right)
            }
            W::Not(input) => Not(JsonPathNodeId::new(*input)),
            W::Exists(input) => Exists(JsonPathNodeId::new(*input)),
            W::IsUnknown(input) => IsUnknown(JsonPathNodeId::new(*input)),
            W::StartsWith(input) => {
                let (value, prefix) = pair(input)?;
                StartsWith { value, prefix }
            }
            W::LikeRegex(input) => LikeRegex {
                value: id(input.value)?,
                pattern: copy_boxed_text(required(input.pattern.as_deref())?, work)?,
                flags: JsonPathRegexFlags {
                    case_insensitive: input.case_insensitive,
                    multi_line: input.multi_line,
                    dot_all: input.dot_all,
                    extended: input.extended,
                },
            },
        })
    }

    fn method(
        &mut self,
        input: &wire::JsonPathMethod,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathMethod, Error> {
        use JsonPathMethod::*;
        use wire::json_path_method::Method as W;
        let method = W::try_from(input.method).map_err(|_| invalid())?;
        match method {
            W::Type | W::Size | W::KeyValue
                if input.dispatch.is_some() || input.template.is_some() =>
            {
                Err(invalid())
            }
            W::Type => Ok(Type),
            W::Size => Ok(Size),
            W::KeyValue => Ok(KeyValue),
            W::Unspecified => Err(invalid()),
            other => {
                if other != W::Datetime && input.template.is_some() {
                    return Err(invalid());
                }
                let dispatch = self.dispatch(required(input.dispatch.as_ref())?, work)?;
                Ok(match other {
                    W::Double => Double(dispatch),
                    W::Ceiling => Ceiling(dispatch),
                    W::Floor => Floor(dispatch),
                    W::Abs => Abs(dispatch),
                    W::Datetime => Datetime {
                        template: input
                            .template
                            .as_deref()
                            .map(|s| copy_boxed_text(s, work))
                            .transpose()?,
                        dispatch,
                    },
                    _ => return Err(invalid()),
                })
            }
        }
    }

    fn dispatch(
        &mut self,
        input: &wire::JsonPathDispatch,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathDispatch, Error> {
        use wire::json_path_dispatch::Kind as W;
        match required(input.kind.as_ref())? {
            W::StaticRecipe(input) => {
                let recipe = JsonPathStaticRecipe {
                    operation: self.scalar(required(input.operation.as_ref())?, work)?,
                    conversions: map_vec(&input.conversions, work, |conversion, work| {
                        conversion
                            .recipe
                            .as_ref()
                            .map(|recipe| self.scalar(recipe, work))
                            .transpose()
                    })?
                    .into_boxed_slice(),
                    environment: map_vec(&input.environment, work, |reference, work| {
                        Ok(decode_semantic_parameter_reference_in(reference, work)?)
                    })?
                    .into_boxed_slice(),
                };
                work.flush()?;
                Ok(JsonPathDispatch::Static(Box::new(recipe)))
            }
            W::DynamicDispatch(input) => Ok(JsonPathDispatch::Dynamic(JsonPathDynamicDispatch {
                domain: read_domain(input.domain)?,
                rules: read_rules(input.rules)?,
                failure: read_failure(input.failure)?,
                environment: map_vec(&input.environment, work, |reference, work| {
                    Ok(decode_semantic_parameter_reference_in(reference, work)?)
                })?
                .into_boxed_slice(),
            })),
        }
    }

    fn scalar(
        &mut self,
        input: &wire::JsonPathScalarRecipe,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<JsonPathScalarRecipe, Error> {
        let function = copy_boxed_text(&input.function_id, work)?;
        let overload = copy_boxed_text(&input.overload_id, work)?;
        work.flush()?;
        let function =
            FunctionId::try_from_boxed_in(function, self.storage.clone()).map_err(|_| invalid())?;
        let overload = FunctionOverloadId::try_from_boxed_in(overload, self.storage.clone())
            .map_err(|_| invalid())?;
        Ok(JsonPathScalarRecipe {
            function,
            overload,
            arguments: map_vec(&input.argument_value_type_ids, work, |id, work| {
                self.ty(Some(*id), work)
            })?
            .into_boxed_slice(),
            result: self.ty(input.result_value_type_id, work)?,
        })
    }
}

pub(super) fn decode(
    input: &wire::JsonPathCall,
    value_type: impl FnMut(u32, &mut CompileCheckpoints<'_>) -> Result<FunctionValueType, Error>,
    storage: &ValueTypeStorageLifetime,
    work: &mut CompileCheckpoints<'_>,
) -> Result<JsonPathCall<ConstantReference>, Error> {
    let mut read = Decode {
        value_type,
        storage,
    };
    from_preorder(
        &input.paths,
        |path| path.child_count,
        work,
        |path, children, work| read.path(path, children, work),
    )
}

fn layout_error(_: novarocks_scalar_types::owned_resources::layout::LayoutResourceError) -> Error {
    CompileControlError::ResourceExhausted.into()
}

#[cfg(test)]
mod tests;
