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

use super::*;
use novarocks_proto::physical_semantics_v2::SemanticParameterRef as WireEnvironmentRef;
use std::alloc::Layout;

fn array<T>(n: usize) -> Result<Layout, Error> {
    Layout::array::<T>(n).map_err(|_| CompileControlError::ResourceExhausted.into())
}

type ObserveAllocation<'a, F> =
    dyn FnMut(Layout, &mut CompileCheckpoints<'_>) -> Result<(), F> + 'a;

pub(crate) fn visit_encode_allocations<F: From<Error>>(
    path: &JsonPathCall<ConstantReference>,
    work: &mut CompileCheckpoints<'_>,
    mut observe: impl FnMut(Layout, &mut CompileCheckpoints<'_>) -> Result<(), F>,
) -> Result<(), F> {
    observe(Layout::new::<wire::JsonPathCall>(), work)?;
    let paths = preorder(path, |path| &path.parts().children, work)?;
    observe(array::<wire::JsonPath>(paths.len())?, work)?;
    for path in paths {
        encode_path(path, &mut observe, work)?;
    }
    Ok(())
}

fn encode_path<F: From<Error>>(
    path: &JsonPathCall<ConstantReference>,
    observe: &mut ObserveAllocation<'_, F>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), F> {
    let parts = path.parts();
    observe(array::<wire::JsonPathInput>(parts.inputs.len())?, work)?;
    observe(array::<wire::JsonPathNode>(parts.nodes.len())?, work)?;
    for node in &parts.nodes {
        use JsonPathStep::*;
        match &node.step {
            Member { key: Some(key), .. } | Descendant { key, .. } => {
                observe(array::<u8>(key.len())?, work)?
            }
            Array { subscripts, .. } => {
                observe(array::<wire::JsonPathSubscript>(subscripts.len())?, work)?
            }
            Unary { dispatch, .. } | Binary { dispatch, .. } | Comparison { dispatch, .. } => {
                encode_dispatch(dispatch, observe, work)?;
            }
            Method { method, .. } => match method {
                JsonPathMethod::Double(dispatch)
                | JsonPathMethod::Ceiling(dispatch)
                | JsonPathMethod::Floor(dispatch)
                | JsonPathMethod::Abs(dispatch) => {
                    encode_dispatch(dispatch, observe, work)?;
                }
                JsonPathMethod::Datetime { template, dispatch } => {
                    if let Some(template) = template {
                        observe(array::<u8>(template.len())?, work)?;
                    }
                    encode_dispatch(dispatch, observe, work)?;
                }
                _ => {}
            },
            LikeRegex { pattern, .. } => observe(array::<u8>(pattern.len())?, work)?,
            _ => {}
        }
        work.step().map_err(Error::from)?;
    }
    if let JsonPathPolicy::Value { conversion, .. } = &parts.policy {
        encode_dispatch(conversion, observe, work)?;
    }
    if let JsonPathPolicy::Items {
        nested: Some(nested),
        ..
    } = &parts.policy
    {
        let rows = preorder(&nested.rows, row_members, work)?;
        observe(array::<wire::JsonPathRows>(rows.len())?, work)?;
    }
    Ok(())
}

fn encode_dispatch<F: From<Error>>(
    dispatch: &JsonPathDispatch,
    observe: &mut ObserveAllocation<'_, F>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), F> {
    let environment = match dispatch {
        JsonPathDispatch::Static(recipe) => {
            encode_scalar(&recipe.operation, observe, work)?;
            observe(
                array::<wire::JsonPathConversion>(recipe.conversions.len())?,
                work,
            )?;
            for conversion in &recipe.conversions {
                if let Some(conversion) = conversion {
                    encode_scalar(conversion, observe, work)?;
                }
                work.step().map_err(Error::from)?;
            }
            &recipe.environment
        }
        JsonPathDispatch::Dynamic(dispatch) => &dispatch.environment,
    };
    observe(array::<WireEnvironmentRef>(environment.len())?, work)?;
    Ok(())
}

fn encode_scalar<F: From<Error>>(
    recipe: &JsonPathScalarRecipe,
    observe: &mut ObserveAllocation<'_, F>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), F> {
    observe(array::<u8>(recipe.function.as_str().len())?, work)?;
    observe(array::<u8>(recipe.overload.as_str().len())?, work)?;
    observe(array::<u32>(recipe.arguments.len())?, work)
}

pub(crate) enum DecodeFact<'a> {
    Source(Layout),
    Allocation { layout: Layout, copies: usize },
    Type(u32),
    Literal(&'a wire::OriginalValueArgument),
    Visit,
}

pub(crate) fn visit_decode_facts<'a, F: From<Error>>(
    input: &'a wire::JsonPathCall,
    work: &mut CompileCheckpoints<'_>,
    mut observe: impl FnMut(DecodeFact<'a>, &mut CompileCheckpoints<'_>) -> Result<(), F>,
) -> Result<(), F> {
    let mut visitor = DecodeVisitor {
        observe: &mut observe,
        work,
    };
    visitor.emit(DecodeFact::Source(Layout::new::<wire::JsonPathCall>()))?;
    visitor.arrays::<_, JsonPathCall<ConstantReference>>(&input.paths)?;
    for path in &input.paths {
        decode_path(path, &mut visitor)?;
    }
    Ok(())
}

fn decode_path<'s, F: From<Error>>(
    input: &'s wire::JsonPath,
    visitor: &mut DecodeVisitor<'s, '_, '_, '_, F>,
) -> Result<(), F> {
    visitor.emit(DecodeFact::Allocation {
        layout: JsonPathCall::<ConstantReference>::backing_layout().map_err(layout_error)?,
        copies: 1,
    })?;
    visitor.arrays::<_, JsonPathInput>(&input.inputs)?;
    visitor.arrays::<_, JsonPathNode<ConstantReference>>(&input.nodes)?;
    for input in &input.inputs {
        visitor.emit(DecodeFact::Type(required(input.value_type_id)?))?;
    }
    for node in &input.nodes {
        use wire::json_path_node::Kind as W;
        visitor.emit(DecodeFact::Visit)?;
        match required(node.kind.as_ref())? {
            W::Literal(literal) => {
                required(literal.constant.as_ref())?;
                visitor.emit(DecodeFact::Literal(literal))?;
            }
            W::Member(node) | W::Descendant(node) => visitor.optional_text(node.key.as_ref())?,
            W::Array(node) => visitor.arrays::<_, JsonPathSubscript>(&node.subscripts)?,
            W::Unary(node) => visitor.dispatch(required(node.dispatch.as_ref())?)?,
            W::Binary(node) => visitor.dispatch(required(node.dispatch.as_ref())?)?,
            W::Method(node) => {
                visitor.optional_text(node.template.as_ref())?;
                if let Some(dispatch) = &node.dispatch {
                    visitor.dispatch(dispatch)?;
                }
            }
            W::Comparison(node) => visitor.dispatch(required(node.dispatch.as_ref())?)?,
            W::LikeRegex(node) => visitor.optional_text(node.pattern.as_ref())?,
            _ => {}
        }
    }
    visitor.emit(DecodeFact::Type(required(input.result_value_type_id)?))?;
    match required(input.policy.as_ref())? {
        wire::json_path::Policy::Value(value) => {
            visitor.dispatch(required(value.conversion.as_ref())?)?;
        }
        wire::json_path::Policy::Items(items) => {
            if let Some(nested) = &items.nested {
                visitor.arrays::<_, JsonPathRows>(&nested.rows)?;
            }
        }
        _ => {}
    }
    Ok(())
}

type ObserveFact<'s, 'a, F> =
    dyn FnMut(DecodeFact<'s>, &mut CompileCheckpoints<'_>) -> Result<(), F> + 'a;

struct DecodeVisitor<'s, 'a, 'loan, 'control, F> {
    observe: &'loan mut ObserveFact<'s, 'a, F>,
    work: &'loan mut CompileCheckpoints<'control>,
}

impl<'s, F: From<Error>> DecodeVisitor<'s, '_, '_, '_, F> {
    fn emit(&mut self, fact: DecodeFact<'s>) -> Result<(), F> {
        (self.observe)(fact, self.work)?;
        self.work.step().map_err(Error::from)?;
        Ok(())
    }

    fn arrays<Wire, Out>(&mut self, wire: &Vec<Wire>) -> Result<(), F> {
        self.emit(DecodeFact::Source(array::<Wire>(wire.capacity())?))?;
        self.emit(DecodeFact::Allocation {
            layout: array::<Out>(wire.len())?,
            copies: 2,
        })
    }

    fn optional_text(&mut self, value: Option<&String>) -> Result<(), F> {
        if let Some(value) = value {
            self.text(value)?;
        }
        Ok(())
    }

    fn text(&mut self, text: &String) -> Result<(), F> {
        self.emit(DecodeFact::Source(array::<u8>(text.capacity())?))?;
        self.emit(DecodeFact::Allocation {
            layout: array::<u8>(text.len())?,
            copies: 2,
        })
    }

    fn dispatch(&mut self, input: &'s wire::JsonPathDispatch) -> Result<(), F> {
        use wire::json_path_dispatch::Kind as W;
        let environment = match required(input.kind.as_ref())? {
            W::StaticRecipe(input) => {
                self.emit(DecodeFact::Allocation {
                    layout: Layout::new::<JsonPathStaticRecipe>(),
                    copies: 1,
                })?;
                self.scalar(required(input.operation.as_ref())?)?;
                self.arrays::<_, Option<JsonPathScalarRecipe>>(&input.conversions)?;
                for conversion in &input.conversions {
                    self.emit(DecodeFact::Visit)?;
                    if let Some(conversion) = &conversion.recipe {
                        self.scalar(conversion)?;
                    }
                }
                &input.environment
            }
            W::DynamicDispatch(input) => &input.environment,
        };
        self.arrays::<_, SemanticParameterRef>(environment)?;
        Ok(())
    }

    fn scalar(&mut self, input: &wire::JsonPathScalarRecipe) -> Result<(), F> {
        FunctionId::validate_str(&input.function_id).map_err(|_| invalid())?;
        FunctionOverloadId::validate_str(&input.overload_id).map_err(|_| invalid())?;
        self.text(&input.function_id)?;
        self.text(&input.overload_id)?;
        self.emit(DecodeFact::Allocation {
            layout: FunctionId::storage_allocation_layout().map_err(layout_error)?,
            copies: 1,
        })?;
        self.emit(DecodeFact::Allocation {
            layout: FunctionOverloadId::storage_allocation_layout().map_err(layout_error)?,
            copies: 1,
        })?;
        self.arrays::<_, FunctionValueType>(&input.argument_value_type_ids)?;
        for &id in &input.argument_value_type_ids {
            self.emit(DecodeFact::Type(id))?;
        }
        self.emit(DecodeFact::Type(required(input.result_value_type_id)?))
    }
}
