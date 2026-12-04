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

use super::{PathDataError, PathEvaluationError, PathItem, PathOperations, PathScalar};
use crate::KernelFailure;
use crate::json_value::Scratch as WorkVec;
use crate::json_value::{self, Container, Entries, JsonWork, Kind, Scalar};
use crate::kernel_control::internal;
use novarocks_function_types::json_path::{
    JsonPathCall, JsonPathComparison, JsonPathMethod, JsonPathMode, JsonPathNodeId, JsonPathStep,
    JsonPathSubscript,
};

struct Items<'a, R> {
    values: WorkVec<PathItem<'a>, R>,
    seen: usize,
    retain: usize,
}

impl<'a, R> Items<'a, R> {
    fn new(retain: usize) -> Self {
        Self {
            values: WorkVec::new(),
            seen: 0,
            retain,
        }
    }

    fn push(
        &mut self,
        value: PathItem<'a>,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        self.seen = self
            .seen
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        if self.len() < self.retain {
            self.values.push(value, work)?;
        }
        Ok(())
    }
}

impl<'a, R> std::ops::Deref for Items<'a, R> {
    type Target = [PathItem<'a>];

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

#[derive(Clone, Copy, Default)]
struct Scope<'a> {
    current: Option<PathItem<'a>>,
    last: Option<i32>,
}

#[derive(Clone, Copy)]
pub(super) struct KeyValue<'a> {
    pub(super) name: &'a str,
    pub(super) value: PathItem<'a>,
    pub(super) id: i32,
}

pub struct PathRow<'a, R> {
    items: Items<'a, R>,
    objects: WorkVec<KeyValue<'a>, R>,
}

impl<'a, R> PathRow<'a, R> {
    pub fn items(&self) -> &[PathItem<'a>] {
        &self.items
    }

    pub(super) fn object(&self, index: usize) -> Result<&KeyValue<'a>, KernelFailure> {
        self.objects
            .get(index)
            .ok_or_else(|| internal("SQL/JSON path generated object has no backing"))
    }
}

type BodyResult<'a, R> = Result<Body<'a, R>, PathDataError<'a>>;

enum Body<'a, R> {
    Sequence(Items<'a, R>),
    Predicate(Option<bool>),
}

enum Control<'a, R> {
    Enter(JsonPathNodeId, Scope<'a>),
    Deliver(BodyResult<'a, R>),
}

enum Continuation<'a, R> {
    Left {
        node: JsonPathNodeId,
        scope: Scope<'a>,
    },
    Right {
        node: JsonPathNodeId,
        left: Body<'a, R>,
    },
    Filter(FilterFrame<'a, R>),
    Index(ArrayAccess<'a, R>, ContainerView<'a>, Endpoint),
}

struct FilterFrame<'a, R> {
    input: Items<'a, R>,
    output: Items<'a, R>,
    next: usize,
    predicate: JsonPathNodeId,
    scope: Scope<'a>,
}

struct ArrayAccess<'a, R> {
    input: Items<'a, R>,
    output: Items<'a, R>,
    subscripts: &'a [JsonPathSubscript],
    input_position: usize,
    subscript_position: usize,
    scope: Scope<'a>,
}

#[derive(Clone, Copy)]
enum Endpoint {
    Start(Option<JsonPathNodeId>),
    End(i32),
}

#[derive(Clone, Copy)]
enum ContainerView<'a> {
    Array(Container<'a>),
    Singleton(PathItem<'a>),
}

impl<'a> ContainerView<'a> {
    fn len(self) -> usize {
        match self {
            Self::Array(array) => array.len(),
            Self::Singleton(_) => 1,
        }
    }

    fn at(self, index: usize) -> Result<PathItem<'a>, KernelFailure> {
        match self {
            Self::Array(array) => array
                .get(index)
                .map_err(invalid_value)?
                .map(|entry| PathItem::JsonValue(entry.value))
                .ok_or_else(|| internal("checked JSON array index has no value")),
            Self::Singleton(item) => Ok(item),
        }
    }
}

struct Machine<'a, 'i, C, W: JsonWork, O> {
    program: &'a JsonPathCall<C>,
    operations: &'i O,
    work: &'i mut W,
    inputs: &'i [Option<PathItem<'a>>],
    continuations: WorkVec<Continuation<'a, W::Reservation>, W::Reservation>,
    objects: WorkVec<KeyValue<'a>, W::Reservation>,
    next_object_id: i32,
    lax: bool,
    terminal_retention: usize,
}

pub fn evaluate_path<'a, C, W: JsonWork, O: PathOperations<'a, C, W>>(
    program: &'a JsonPathCall<C>,
    operations: &O,
    inputs: &[Option<PathItem<'a>>],
    work: &mut W,
) -> Result<PathRow<'a, W::Reservation>, PathEvaluationError<'a>> {
    evaluate_path_retaining(program, operations, inputs, usize::MAX, work)
}

pub(super) fn evaluate_path_retaining<'a, C, W: JsonWork, O: PathOperations<'a, C, W>>(
    program: &'a JsonPathCall<C>,
    operations: &O,
    inputs: &[Option<PathItem<'a>>],
    terminal_retention: usize,
    work: &mut W,
) -> Result<PathRow<'a, W::Reservation>, PathEvaluationError<'a>> {
    if inputs.len() != program.control().inputs() as usize {
        return Err(internal("prepared SQL/JSON path input arity changed").into());
    }
    let mut machine = Machine {
        program,
        operations,
        work,
        inputs,
        continuations: WorkVec::new(),
        objects: WorkVec::new(),
        next_object_id: 0,
        lax: program.parts().mode == JsonPathMode::Lax,
        terminal_retention,
    };
    let items = machine.evaluate()?;
    Ok(PathRow {
        items,
        objects: machine.objects,
    })
}

impl<'a, C, W, O> Machine<'a, '_, C, W, O>
where
    W: JsonWork,
    O: PathOperations<'a, C, W>,
{
    fn output(&self) -> Items<'a, W::Reservation> {
        let retain = if self.continuations.is_empty() {
            self.terminal_retention
        } else {
            usize::MAX
        };
        Items::new(retain)
    }

    fn evaluate(&mut self) -> Result<Items<'a, W::Reservation>, PathEvaluationError<'a>> {
        let mut control = Control::Enter(self.program.root(), Scope::default());
        loop {
            self.work.step()?;
            control = match control {
                Control::Enter(id, scope) => self.enter(id, scope)?,
                Control::Deliver(result) => {
                    let Some(frame) = self.continuations.pop() else {
                        return as_items(result?).map_err(Into::into);
                    };
                    self.resume(frame, result)?
                }
            };
        }
    }

    fn enter(
        &mut self,
        id: JsonPathNodeId,
        scope: Scope<'a>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        use JsonPathStep::*;
        let step = self.step(id)?;
        let result = match step {
            Context => self.singleton(self.inputs[0])?,
            Parameter(slot) => self.singleton(self.inputs[*slot as usize])?,
            Current => match scope.current {
                Some(item) => self.singleton(Some(item))?,
                None => Err(PathDataError::MissingCurrent),
            },
            Last => match scope.last {
                Some(index) => self.singleton(Some(PathItem::Scalar(Scalar::Integer(index))))?,
                None => Err(PathDataError::MissingLast),
            },
            Null => self.singleton(Some(PathItem::Null))?,
            Literal { value, value_type } => {
                let item = self.operations.literal(id, value, value_type, self.work)?;
                self.singleton(Some(item))?
            }
            original => {
                let first = match original {
                    Member { base, .. }
                    | Descendant { base, .. }
                    | Array { base, .. }
                    | Filter { base, .. }
                    | Method { base, .. } => *base,
                    Unary { operand, .. } => *operand,
                    Comparison { left, .. } | Binary { left, .. } | And(left, _) | Or(left, _) => {
                        *left
                    }
                    Not(child) | IsUnknown(child) | Exists(child) => *child,
                    StartsWith { value, .. } | LikeRegex { value, .. } => *value,
                    _ => return Err(internal("SQL/JSON path step lost its first child")),
                };
                self.continuations
                    .push(Continuation::Left { node: id, scope }, self.work)?;
                return Ok(Control::Enter(first, scope));
            }
        };
        Ok(Control::Deliver(result))
    }

    fn step(&self, id: JsonPathNodeId) -> Result<&'a JsonPathStep<C>, KernelFailure> {
        self.program
            .node(id)
            .map(|node| &node.step)
            .ok_or_else(|| internal("validated SQL/JSON path has an absent step"))
    }

    fn singleton(
        &mut self,
        item: Option<PathItem<'a>>,
    ) -> Result<BodyResult<'a, W::Reservation>, KernelFailure> {
        let mut items = self.output();
        if let Some(item) = item {
            items.push(item, self.work)?;
        }
        Ok(Ok(Body::Sequence(items)))
    }

    fn resume(
        &mut self,
        frame: Continuation<'a, W::Reservation>,
        returned: BodyResult<'a, W::Reservation>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        match frame {
            Continuation::Left { node, scope } => self.after_left(node, scope, returned),
            Continuation::Right { node, left } => self.after_right(node, left, returned),
            Continuation::Filter(mut filter) => {
                if returned.map_or(Ok(None), as_predicate)? == Some(true) {
                    filter
                        .output
                        .push(filter.input[filter.next - 1], self.work)?;
                }
                self.next_filter_item(filter)
            }
            Continuation::Index(array, container, endpoint) => {
                let items = match returned {
                    Ok(body) => as_items(body)?,
                    Err(error) => return Ok(Control::Deliver(Err(error))),
                };
                let index = match self.index_value(&items)? {
                    Ok(index) => index,
                    Err(error) => return Ok(Control::Deliver(Err(error))),
                };
                self.array_endpoint(array, container, endpoint, index)
            }
        }
    }

    fn after_left(
        &mut self,
        node: JsonPathNodeId,
        scope: Scope<'a>,
        returned: BodyResult<'a, W::Reservation>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        use JsonPathStep::*;
        let step = self.step(node)?;
        let left = match returned {
            Ok(result) => result,
            Err(_) if step.is_predicate() => return self.predicate(None),
            Err(error) => return Ok(Control::Deliver(Err(error))),
        };
        let next = match step {
            Binary { right, .. } | Comparison { right, .. } => Some(*right),
            StartsWith { prefix, .. } => Some(*prefix),
            And(_, right) => {
                if predicate_value(&left)? == Some(false) {
                    return self.predicate(Some(false));
                }
                Some(*right)
            }
            Or(_, right) => {
                if predicate_value(&left)? == Some(true) {
                    return self.predicate(Some(true));
                }
                Some(*right)
            }
            _ => None,
        };
        if let Some(right) = next {
            self.continuations
                .push(Continuation::Right { node, left }, self.work)?;
            return Ok(Control::Enter(right, scope));
        }
        let result = match step {
            Exists(_) => return self.predicate(Some(!as_items(left)?.is_empty())),
            Not(_) => return self.predicate(as_predicate(left)?.map(|value| !value)),
            IsUnknown(_) => return self.predicate(Some(as_predicate(left)?.is_none())),
            LikeRegex { .. } => {
                let input = self.unwrap(as_items(left)?)?;
                let mut found = false;
                for &item in input.iter() {
                    self.work.step()?;
                    let Some(text) = self.text(item)? else {
                        return self.predicate(None);
                    };
                    found |= self.operations.regex(node, text, self.work)?;
                }
                return self.predicate(Some(found));
            }
            Filter { predicate, .. } => {
                let input = self.unwrap(as_items(left)?)?;
                return self.next_filter_item(FilterFrame {
                    input,
                    output: self.output(),
                    next: 0,
                    predicate: *predicate,
                    scope,
                });
            }
            Array { subscripts, .. } => {
                return self.next_array_input(ArrayAccess {
                    input: as_items(left)?,
                    output: self.output(),
                    subscripts,
                    input_position: 0,
                    subscript_position: 0,
                    scope,
                });
            }
            Member { key, .. } => self.member(as_items(left)?, key.as_deref())?,
            Descendant { key, .. } => self.descendant(as_items(left)?, key)?,
            Method { method, .. } => self.method(node, as_items(left)?, method)?,
            Unary { .. } => self.unary(node, as_items(left)?)?,
            _ => return Err(internal("SQL/JSON path step has an invalid continuation")),
        };
        Ok(Control::Deliver(result))
    }

    fn after_right(
        &mut self,
        node: JsonPathNodeId,
        left: Body<'a, W::Reservation>,
        returned: BodyResult<'a, W::Reservation>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        use JsonPathStep::*;
        let step = self.step(node)?;
        let right = match returned {
            Ok(result) => result,
            Err(_) if step.is_predicate() => return self.predicate(None),
            Err(error) => return Ok(Control::Deliver(Err(error))),
        };
        match step {
            And(..) | Or(..) => {
                let decisive = matches!(step, Or(..));
                let a = as_predicate(left)?;
                let b = as_predicate(right)?;
                let result = if b == Some(decisive) {
                    b
                } else if a.is_some() && b.is_some() {
                    Some(!decisive)
                } else {
                    None
                };
                self.predicate(result)
            }
            Binary { .. } => {
                let left = self.unwrap(as_items(left)?)?;
                let right = self.unwrap(as_items(right)?)?;
                let ([left], [right]) = (&*left, &*right) else {
                    return Ok(Control::Deliver(Err(PathDataError::ArithmeticCardinality)));
                };
                let scalar = match (self.scalar(*left)?, self.scalar(*right)?) {
                    (Some(left), Some(right)) => {
                        self.operations.binary(node, left, right, self.work)?
                    }
                    _ => Err(PathDataError::Type("NUMBER")),
                };
                match scalar {
                    Ok(value) => Ok(Control::Deliver(self.singleton(Some(value))?)),
                    Err(error) => Ok(Control::Deliver(Err(error))),
                }
            }
            Comparison { op, .. } => {
                let left = self.unwrap(as_items(left)?)?;
                let right = self.unwrap(as_items(right)?)?;
                let result = self.compare(node, *op, &left, &right)?;
                self.predicate(result)
            }
            StartsWith { .. } => {
                let right = as_items(right)?;
                let [prefix] = &*right else {
                    return self.predicate(None);
                };
                let Some(prefix) = self.text(*prefix)? else {
                    return self.predicate(None);
                };
                let left = self.unwrap(as_items(left)?)?;
                let mut found = false;
                for &item in left.iter() {
                    self.work.step()?;
                    let Some(text) = self.text(item)? else {
                        return self.predicate(None);
                    };
                    found |= observed_prefix(text.as_bytes(), prefix.as_bytes(), self.work)?;
                }
                self.predicate(Some(found))
            }
            _ => Err(internal("SQL/JSON path step has no second operand")),
        }
    }

    fn predicate(
        &self,
        result: Option<bool>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        Ok(Control::Deliver(Ok(Body::Predicate(result))))
    }

    fn next_filter_item(
        &mut self,
        mut filter: FilterFrame<'a, W::Reservation>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        let Some(&item) = filter.input.get(filter.next) else {
            return Ok(Control::Deliver(Ok(Body::Sequence(filter.output))));
        };
        filter.next += 1;
        let scope = Scope {
            current: Some(item),
            ..filter.scope
        };
        let predicate = filter.predicate;
        self.continuations
            .push(Continuation::Filter(filter), self.work)?;
        Ok(Control::Enter(predicate, scope))
    }

    fn next_array_input(
        &mut self,
        mut array: ArrayAccess<'a, W::Reservation>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        while let Some(&item) = array.input.get(array.input_position) {
            self.work.step()?;
            let container = match self.kind(item)? {
                ItemKind::Array(array) => ContainerView::Array(array),
                _ if self.lax => ContainerView::Singleton(item),
                _ => return Ok(Control::Deliver(Err(PathDataError::Type("ARRAY")))),
            };
            if array.subscripts.is_empty() {
                for index in 0..container.len() {
                    self.work.step()?;
                    array.output.push(container.at(index)?, self.work)?;
                }
                array.input_position += 1;
                continue;
            }
            return self.next_subscript(array, container);
        }
        Ok(Control::Deliver(Ok(Body::Sequence(array.output))))
    }

    fn next_subscript(
        &mut self,
        mut array: ArrayAccess<'a, W::Reservation>,
        container: ContainerView<'a>,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        let Some(&subscript) = array.subscripts.get(array.subscript_position) else {
            array.input_position += 1;
            array.subscript_position = 0;
            return self.next_array_input(array);
        };
        let scope = subscript_scope(array.scope, container)?;
        self.continuations.push(
            Continuation::Index(array, container, Endpoint::Start(subscript.end)),
            self.work,
        )?;
        Ok(Control::Enter(subscript.start, scope))
    }

    fn array_endpoint(
        &mut self,
        mut array: ArrayAccess<'a, W::Reservation>,
        container: ContainerView<'a>,
        endpoint: Endpoint,
        index: i32,
    ) -> Result<Control<'a, W::Reservation>, KernelFailure> {
        let (begin, end) = match endpoint {
            Endpoint::Start(Some(end)) => {
                let scope = subscript_scope(array.scope, container)?;
                self.continuations.push(
                    Continuation::Index(array, container, Endpoint::End(index)),
                    self.work,
                )?;
                return Ok(Control::Enter(end, scope));
            }
            Endpoint::Start(None) => (index, index),
            Endpoint::End(begin) => (begin, index),
        };
        let len = i64::try_from(container.len())
            .map_err(|_| internal("JSON array length cannot be represented"))?;
        let (begin, end) = (i64::from(begin), i64::from(end));
        if !self.lax && (begin < 0 || begin > end || end >= len) {
            return Ok(Control::Deliver(Err(PathDataError::ArrayBounds {
                begin,
                end,
            })));
        }
        for index in begin.max(0)..=end.min(len - 1) {
            self.work.step()?;
            array
                .output
                .push(container.at(index as usize)?, self.work)?;
        }
        array.subscript_position += 1;
        self.next_subscript(array, container)
    }

    fn index_value(
        &mut self,
        items: &[PathItem<'a>],
    ) -> Result<Result<i32, PathDataError<'a>>, KernelFailure> {
        let [item] = items else {
            return Ok(Err(PathDataError::Subscript));
        };
        let Some(scalar) = self.scalar(*item)? else {
            return Ok(Err(PathDataError::Subscript));
        };
        self.operations.subscript(scalar, self.work)
    }

    fn unwrap(
        &mut self,
        input: Items<'a, W::Reservation>,
    ) -> Result<Items<'a, W::Reservation>, KernelFailure> {
        if !self.lax {
            return Ok(input);
        }
        let mut output = Items::new(usize::MAX);
        for &item in input.iter() {
            self.work.step()?;
            match self.kind(item)? {
                ItemKind::Array(array) => {
                    for entry in array.entries() {
                        self.work.step()?;
                        output.push(
                            PathItem::JsonValue(entry.map_err(invalid_value)?.value),
                            self.work,
                        )?;
                    }
                }
                _ => output.push(item, self.work)?,
            }
        }
        Ok(output)
    }

    fn member(
        &mut self,
        input: Items<'a, W::Reservation>,
        key: Option<&'a str>,
    ) -> Result<BodyResult<'a, W::Reservation>, KernelFailure> {
        let input = self.unwrap(input)?;
        let mut output = self.output();
        for &item in input.iter() {
            self.work.step()?;
            let before = output.seen;
            match self.kind(item)? {
                ItemKind::Object(object) => {
                    self.object_members(object, key, &mut output)?;
                }
                ItemKind::Generated(id) => {
                    for (name, child) in self.generated_children(id)? {
                        self.work.step()?;
                        if key.is_none_or(|key| key == name) {
                            output.push(child, self.work)?;
                        }
                    }
                }
                _ if !self.lax => return Ok(Err(PathDataError::Type("OBJECT"))),
                _ => {}
            }
            if !self.lax
                && before == output.seen
                && let Some(key) = key
            {
                return Ok(Err(PathDataError::MissingMember(key)));
            }
        }
        Ok(Ok(Body::Sequence(output)))
    }

    fn object_members(
        &mut self,
        container: Container<'a>,
        key: Option<&'a str>,
        output: &mut Items<'a, W::Reservation>,
    ) -> Result<(), KernelFailure> {
        let mut entries = container.entries();
        while let Some(entry) = entries
            .next_observed(|| self.work.step())
            .map_err(observed_value)?
        {
            let name = entry
                .key
                .ok_or_else(|| internal("JSON member is missing its key"))?;
            if key.is_none()
                || key.is_some_and(|key| key.len() == name.len())
                    && observed_prefix(
                        name.as_bytes(),
                        key.unwrap_or_default().as_bytes(),
                        self.work,
                    )?
            {
                output.push(PathItem::JsonValue(entry.value), self.work)?;
            }
        }
        Ok(())
    }

    fn descendant(
        &mut self,
        input: Items<'a, W::Reservation>,
        key: &'a str,
    ) -> Result<BodyResult<'a, W::Reservation>, KernelFailure> {
        enum Walk<'a> {
            Visit(PathItem<'a>),
            Children(Entries<'a>),
        }
        let mut output = self.output();
        let mut walk = WorkVec::new();
        for &item in input.iter() {
            walk.push(Walk::Visit(item), self.work)?;
            while let Some(frame) = walk.pop() {
                self.work.step()?;
                match frame {
                    Walk::Visit(item) => match self.kind(item)? {
                        ItemKind::Object(object) => {
                            self.object_members(object, Some(key), &mut output)?;
                            walk.push(Walk::Children(object.entries()), self.work)?;
                        }
                        ItemKind::Array(array) => {
                            walk.push(Walk::Children(array.entries()), self.work)?;
                        }
                        ItemKind::Generated(id) => {
                            let children = self.generated_children(id)?;
                            for (name, child) in children {
                                self.work.step()?;
                                if name == key {
                                    output.push(child, self.work)?;
                                }
                            }
                            for (_, child) in children.into_iter().rev() {
                                self.work.step()?;
                                walk.push(Walk::Visit(child), self.work)?;
                            }
                        }
                        _ => {}
                    },
                    Walk::Children(mut children) => {
                        if let Some(entry) = children
                            .next_observed(|| self.work.step())
                            .map_err(observed_value)?
                        {
                            walk.push(Walk::Children(children), self.work)?;
                            walk.push(Walk::Visit(PathItem::JsonValue(entry.value)), self.work)?;
                        }
                    }
                }
            }
        }
        Ok(Ok(Body::Sequence(output)))
    }

    fn method(
        &mut self,
        node: JsonPathNodeId,
        input: Items<'a, W::Reservation>,
        method: &JsonPathMethod,
    ) -> Result<BodyResult<'a, W::Reservation>, KernelFailure> {
        let input = if matches!(method, JsonPathMethod::Type | JsonPathMethod::Size) {
            input
        } else {
            self.unwrap(input)?
        };
        let mut output = self.output();
        for &item in input.iter() {
            self.work.step()?;
            let kind = self.kind(item)?;
            let value = match method {
                JsonPathMethod::Type => PathItem::Scalar(Scalar::String(kind.type_name())),
                JsonPathMethod::Size => {
                    let len = match kind {
                        ItemKind::Array(array) => i32::try_from(array.len())
                            .map_err(|_| internal("JSON array size exceeds INTEGER"))?,
                        _ if self.lax => 1,
                        _ => return Ok(Err(PathDataError::Type("ARRAY"))),
                    };
                    PathItem::Scalar(Scalar::Integer(len))
                }
                JsonPathMethod::KeyValue => {
                    if !self.keyvalue(kind, &mut output)? {
                        return Ok(Err(PathDataError::Type("OBJECT")));
                    }
                    continue;
                }
                _ => match kind {
                    ItemKind::Scalar(scalar) => {
                        match self.operations.method(node, scalar, self.work)? {
                            Ok(item) => item,
                            Err(error) => return Ok(Err(error)),
                        }
                    }
                    _ => return Ok(Err(PathDataError::Type(super::method_domain(method)))),
                },
            };
            output.push(value, self.work)?;
        }
        Ok(Ok(Body::Sequence(output)))
    }

    fn keyvalue(
        &mut self,
        kind: ItemKind<'a>,
        output: &mut Items<'a, W::Reservation>,
    ) -> Result<bool, KernelFailure> {
        let id = self.next_object_id;
        match kind {
            ItemKind::Object(object) => {
                let mut entries = object.entries();
                while let Some(entry) = entries
                    .next_observed(|| self.work.step())
                    .map_err(observed_value)?
                {
                    let name = entry
                        .key
                        .ok_or_else(|| internal("JSON object entry has no key"))?;
                    self.push_keyvalue(name, PathItem::JsonValue(entry.value), id, output)?;
                }
            }
            ItemKind::Generated(entry) => {
                for (name, child) in self.generated_children(entry)? {
                    self.work.step()?;
                    self.push_keyvalue(name, child, id, output)?;
                }
            }
            _ => return Ok(false),
        }
        self.next_object_id = self.next_object_id.wrapping_add(1);
        Ok(true)
    }

    fn push_keyvalue(
        &mut self,
        name: &'a str,
        value: PathItem<'a>,
        id: i32,
        output: &mut Items<'a, W::Reservation>,
    ) -> Result<(), KernelFailure> {
        if output.len() >= output.retain {
            return output.push(PathItem::Null, self.work);
        }
        let position = self.objects.len();
        self.objects.push(KeyValue { name, value, id }, self.work)?;
        output.push(PathItem::GeneratedObject(position), self.work)
    }

    fn generated_children(
        &self,
        index: usize,
    ) -> Result<[(&'a str, PathItem<'a>); 3], KernelFailure> {
        let item = self
            .objects
            .get(index)
            .ok_or_else(|| internal("SQL/JSON generated item has no row backing"))?;
        Ok([
            ("name", PathItem::Scalar(Scalar::String(item.name))),
            ("value", item.value),
            ("id", PathItem::Scalar(Scalar::Integer(item.id))),
        ])
    }

    fn unary(
        &mut self,
        node: JsonPathNodeId,
        input: Items<'a, W::Reservation>,
    ) -> Result<BodyResult<'a, W::Reservation>, KernelFailure> {
        let input = self.unwrap(input)?;
        let mut output = self.output();
        for &item in input.iter() {
            self.work.step()?;
            let Some(value) = self.scalar(item)? else {
                return Ok(Err(PathDataError::Type("NUMBER")));
            };
            match self.operations.unary(node, value, self.work)? {
                Ok(result) => output.push(result, self.work)?,
                Err(error) => return Ok(Err(error)),
            }
        }
        Ok(Ok(Body::Sequence(output)))
    }

    fn compare(
        &mut self,
        node: JsonPathNodeId,
        operation: JsonPathComparison,
        left: &[PathItem<'a>],
        right: &[PathItem<'a>],
    ) -> Result<Option<bool>, KernelFailure> {
        let mut found = false;
        for &left in left {
            self.work.step()?;
            let left = self.kind(left)?;
            for &right in right {
                self.work.step()?;
                let right = self.kind(right)?;
                let result = match (left, right) {
                    (ItemKind::Null, ItemKind::Null) => {
                        Some(operation == JsonPathComparison::Equal)
                    }
                    (ItemKind::Null, other) | (other, ItemKind::Null) => match operation {
                        JsonPathComparison::Equal => Some(false),
                        JsonPathComparison::NotEqual => Some(true),
                        _ if self.lax || !matches!(other, ItemKind::Scalar(_)) => Some(false),
                        _ => None,
                    },
                    (ItemKind::Scalar(left), ItemKind::Scalar(right)) => {
                        self.operations.compare(node, left, right, self.work)?
                    }
                    _ => None,
                };
                match result {
                    Some(result) => found |= result,
                    None => return Ok(None),
                }
            }
        }
        Ok(Some(found))
    }

    fn text(&mut self, item: PathItem<'a>) -> Result<Option<&'a str>, KernelFailure> {
        match self.scalar(item)? {
            Some(PathScalar::JsonValue(Scalar::String(text))) => Ok(Some(text)),
            _ => Ok(None),
        }
    }

    fn scalar(&mut self, item: PathItem<'a>) -> Result<Option<PathScalar<'a>>, KernelFailure> {
        match self.kind(item)? {
            ItemKind::Scalar(value) => Ok(Some(value)),
            _ => Ok(None),
        }
    }

    fn kind(&mut self, item: PathItem<'a>) -> Result<ItemKind<'a>, KernelFailure> {
        match item {
            PathItem::Null => Ok(ItemKind::Null),
            PathItem::Scalar(value) => Ok(ItemKind::Scalar(PathScalar::JsonValue(value))),
            PathItem::Char { text, .. } => Ok(ItemKind::Scalar(PathScalar::JsonValue(
                Scalar::String(text),
            ))),
            PathItem::Number(value) => Ok(ItemKind::Scalar(PathScalar::Number(value))),
            PathItem::GeneratedObject(index) => Ok(ItemKind::Generated(index)),
            PathItem::JsonValue(node) => match node
                .kind_observed(|| self.work.step())
                .map_err(observed_value)?
            {
                Kind::Null => Ok(ItemKind::Null),
                Kind::Array(a) => Ok(ItemKind::Array(a)),
                Kind::Object(o) => Ok(ItemKind::Object(o)),
                Kind::Scalar(s) => Ok(ItemKind::Scalar(PathScalar::JsonValue(s))),
            },
        }
    }
}

#[derive(Clone, Copy)]
enum ItemKind<'a> {
    Null,
    Scalar(PathScalar<'a>),
    Array(Container<'a>),
    Object(Container<'a>),
    Generated(usize),
}

impl ItemKind<'_> {
    fn type_name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Array(_) => "array",
            Self::Object(_) | Self::Generated(_) => "object",
            Self::Scalar(PathScalar::Number(_)) => "number",
            Self::Scalar(PathScalar::JsonValue(value)) => match value {
                Scalar::String(_) => "string",
                Scalar::Boolean(_) => "boolean",
                Scalar::Date(_) => "date",
                Scalar::Temporal { value, .. } => {
                    use novarocks_type_contract::TemporalValue::*;
                    match value {
                        Time(_) => "time without time zone",
                        TimeWithTimeZone { .. } => "time with time zone",
                        Timestamp(_) => "timestamp without time zone",
                        TimestampWithTimeZone { .. } => "timestamp with time zone",
                        IntervalYearMonth(_) | IntervalDayTime(_) => "interval",
                    }
                }
                _ => "number",
            },
        }
    }
}

fn subscript_scope<'a>(
    scope: Scope<'a>,
    container: ContainerView<'a>,
) -> Result<Scope<'a>, KernelFailure> {
    let last = container
        .len()
        .checked_sub(1)
        .map(i32::try_from)
        .transpose()
        .map_err(|_| internal("JSON array index exceeds INTEGER"))?;
    Ok(Scope { last, ..scope })
}

fn as_items<R>(result: Body<'_, R>) -> Result<Items<'_, R>, KernelFailure> {
    match result {
        Body::Sequence(items) => Ok(items),
        Body::Predicate(_) => Err(internal(
            "SQL/JSON path predicate was used as an item sequence",
        )),
    }
}

fn predicate_value<R>(result: &Body<'_, R>) -> Result<Option<bool>, KernelFailure> {
    match result {
        Body::Predicate(value) => Ok(*value),
        Body::Sequence(_) => Err(internal(
            "SQL/JSON path item sequence was used as a predicate",
        )),
    }
}

fn as_predicate<R>(result: Body<'_, R>) -> Result<Option<bool>, KernelFailure> {
    predicate_value(&result)
}

fn observed_prefix(
    text: &[u8],
    prefix: &[u8],
    work: &mut impl JsonWork,
) -> Result<bool, KernelFailure> {
    let Some(head) = text.get(..prefix.len()) else {
        return Ok(false);
    };
    for (left, right) in head.chunks(128).zip(prefix.chunks(128)) {
        work.step()?;
        if left != right {
            return Ok(false);
        }
    }
    Ok(true)
}

fn invalid_value(error: json_value::JsonValueError) -> KernelFailure {
    KernelFailure::from_domain(error)
}

fn observed_value(error: json_value::ObservedError<KernelFailure>) -> KernelFailure {
    match error {
        json_value::ObservedError::Value(error) => invalid_value(error),
        json_value::ObservedError::Control(error) => error,
    }
}
