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

/// Original path sources in frozen wire order. Storage describes each owned
/// request separately and excludes the backing owned by value types.
pub enum JsonPathSourceFact<'a, C> {
    Storage {
        layout: Result<Layout, LayoutResourceError>,
        items: usize,
    },
    Visit,
    Environment(&'a [SemanticParameterRef]),
    ValueType(&'a FunctionValueType),
    Constant {
        value: &'a C,
        value_type: &'a FunctionValueType,
    },
}

impl<C> JsonPathCall<C> {
    pub fn visit_source_facts<'a, E>(
        &'a self,
        mut visit: impl FnMut(JsonPathSourceFact<'a, C>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.visit_facts(&mut SourceVisitor { visit: &mut visit })
    }

    fn visit_facts<'a, E>(&'a self, facts: &mut SourceVisitor<'a, '_, '_, C, E>) -> Result<(), E> {
        let parts = self.parts();
        facts.storage(Self::backing_layout(), 1)?;
        facts.array::<JsonPathInput>(parts.inputs.len())?;
        for input in &parts.inputs {
            facts.fact(JsonPathSourceFact::ValueType(&input.value_type))?;
        }
        facts.array::<JsonPathNode<C>>(parts.nodes.len())?;
        for node in &parts.nodes {
            facts.fact(JsonPathSourceFact::Visit)?;
            facts.node(&node.step)?;
        }
        facts.fact(JsonPathSourceFact::ValueType(&parts.result_type))?;
        if let JsonPathPolicy::Value { conversion, .. } = &parts.policy {
            facts.dispatch(conversion)?;
        }
        if let JsonPathPolicy::Items {
            nested: Some(nested),
            ..
        } = &parts.policy
        {
            facts.rows(&nested.rows)?;
        }
        facts.array::<JsonPathCall<C>>(parts.children.len())?;
        for child in &parts.children {
            child.visit_facts(facts)?;
        }
        Ok(())
    }
}

type VisitFact<'source, 'callback, C, E> =
    dyn FnMut(JsonPathSourceFact<'source, C>) -> Result<(), E> + 'callback;

struct SourceVisitor<'source, 'loan, 'callback, C, E> {
    visit: &'loan mut VisitFact<'source, 'callback, C, E>,
}

impl<'source, C, E> SourceVisitor<'source, '_, '_, C, E> {
    fn fact(&mut self, fact: JsonPathSourceFact<'source, C>) -> Result<(), E> {
        (self.visit)(fact)
    }

    fn storage(
        &mut self,
        layout: Result<Layout, LayoutResourceError>,
        items: usize,
    ) -> Result<(), E> {
        self.fact(JsonPathSourceFact::Storage { layout, items })
    }

    fn rows(&mut self, rows: &JsonPathRows) -> Result<(), E> {
        self.fact(JsonPathSourceFact::Visit)?;
        if let JsonPathRows::Union(members) | JsonPathRows::Cross(members) = rows {
            self.array::<JsonPathRows>(members.len())?;
            for member in members {
                self.rows(member)?;
            }
        }
        Ok(())
    }

    fn array<T>(&mut self, len: usize) -> Result<(), E> {
        self.storage(
            Layout::array::<T>(len).map_err(|_| LayoutResourceError::Arithmetic),
            len,
        )
    }

    fn text(&mut self, text: &str) -> Result<(), E> {
        self.storage(
            Layout::array::<u8>(text.len()).map_err(|_| LayoutResourceError::Arithmetic),
            0,
        )
    }

    fn scalar(&mut self, recipe: &'source JsonPathScalarRecipe) -> Result<(), E> {
        self.storage(FunctionId::storage_allocation_layout(), 1)?;
        self.text(recipe.function.as_str())?;
        self.storage(FunctionOverloadId::storage_allocation_layout(), 1)?;
        self.text(recipe.overload.as_str())?;
        self.array::<FunctionValueType>(recipe.arguments.len())?;
        for ty in &recipe.arguments {
            self.fact(JsonPathSourceFact::ValueType(ty))?;
        }
        self.fact(JsonPathSourceFact::ValueType(&recipe.result))
    }

    fn dispatch(&mut self, dispatch: &'source JsonPathDispatch) -> Result<(), E> {
        let environment = match dispatch {
            JsonPathDispatch::Static(recipe) => {
                self.array::<JsonPathStaticRecipe>(1)?;
                self.scalar(&recipe.operation)?;
                self.array::<Option<JsonPathScalarRecipe>>(recipe.conversions.len())?;
                for conversion in &recipe.conversions {
                    self.fact(JsonPathSourceFact::Visit)?;
                    if let Some(conversion) = conversion {
                        self.scalar(conversion)?;
                    }
                }
                &recipe.environment
            }
            JsonPathDispatch::Dynamic(dynamic) => &dynamic.environment,
        };
        self.array::<SemanticParameterRef>(environment.len())?;
        self.fact(JsonPathSourceFact::Environment(environment))
    }

    fn node(&mut self, node: &'source JsonPathStep<C>) -> Result<(), E> {
        use JsonPathStep::*;
        match node {
            Literal { value, value_type } => {
                self.fact(JsonPathSourceFact::ValueType(value_type))?;
                self.fact(JsonPathSourceFact::Constant { value, value_type })
            }
            Member { key: Some(key), .. } | Descendant { key, .. } => self.text(key),
            Array { subscripts, .. } => self.array::<JsonPathSubscript>(subscripts.len()),
            Unary { dispatch, .. } | Binary { dispatch, .. } | Comparison { dispatch, .. } => {
                self.dispatch(dispatch)
            }
            Method { method, .. } => match method {
                JsonPathMethod::Double(dispatch)
                | JsonPathMethod::Ceiling(dispatch)
                | JsonPathMethod::Floor(dispatch)
                | JsonPathMethod::Abs(dispatch) => self.dispatch(dispatch),
                JsonPathMethod::Datetime { template, dispatch } => {
                    if let Some(template) = template {
                        self.text(template)?;
                    }
                    self.dispatch(dispatch)
                }
                _ => Ok(()),
            },
            LikeRegex { pattern, .. } => self.text(pattern),
            _ => Ok(()),
        }
    }
}
