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

//! Encode one fragment at a time from its display facts. Neither
//! serialization nor destruction recurses down the plan.

use super::{
    DisplayFragment, DisplayIndex, DisplayNode, display::source_fragments, facts::Facts, invalid,
    node, symbols::Symbols,
};
use crate::compiler::{SqlCompileControl, SqlCompileError, SqlDisplayAnnotation};
use novarocks_physical_plan::{FragmentId, PhysicalPlan};
use serde_json::{Map, Value};

pub struct DistributedJson<'a> {
    index: DisplayIndex<'a>,
    symbols: Symbols<'a>,
    facts: &'a Facts,
    control: &'a SqlCompileControl,
}

enum Step<'a> {
    Visit(&'a DisplayNode),
    Comma,
    End,
}

impl<'a> DistributedJson<'a> {
    pub fn new(
        plan: &'a PhysicalPlan,
        annotations: &'a [SqlDisplayAnnotation],
        control: &'a SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let facts = annotations
            .iter()
            .find_map(|annotation| annotation.distributed.as_deref())
            .ok_or_else(|| invalid("Distributed EXPLAIN requires display facts"))?;
        Ok(Self {
            index: DisplayIndex::new(plan, control)?,
            symbols: Symbols::new(plan, facts, control)?,
            facts,
            control,
        })
    }

    pub fn index(&self) -> &DisplayIndex<'a> {
        &self.index
    }

    pub fn fragment(&self, fragment: FragmentId) -> Result<String, SqlCompileError> {
        let mut text = String::new();
        self.write_fragment(&mut text, fragment)?;
        Ok(text)
    }

    pub fn encode(&self) -> Result<String, SqlCompileError> {
        let mut text = String::from("{");
        for (number, &id) in self.index.numbers().fragments().iter().enumerate() {
            if number > 0 {
                text.push(',');
            }
            text.push_str(&format!("\"{number}\":"));
            self.write_fragment(&mut text, id)?;
        }
        text.push('}');
        Ok(text)
    }

    fn write_fragment(&self, text: &mut String, id: FragmentId) -> Result<(), SqlCompileError> {
        self.control.check()?;
        let port = self.index.plan().result_port();
        let fragment = DisplayFragment::build(&self.index, id, self.facts, |fragment, node| {
            self.control.check()?;
            match (node, port) {
                (Some(node), _) => {
                    node::require_read(node)?;
                    node::describe(fragment, node, &self.symbols, self.facts, self.control)
                        .map(Some)
                }
                (None, Some(port)) => node::output(port, &self.symbols).map(Some),
                (None, None) => Err(invalid("Missing EXPLAIN result port")),
            }
        })?;
        write(text, &fragment, 0, &mut || self.control.check())
    }
}

/// The one rendering of a fragment. `stage_base` is added to the number of
/// every fragment it reads.
pub(super) fn write(
    text: &mut String,
    fragment: &DisplayFragment,
    stage_base: u32,
    check: &mut dyn FnMut() -> Result<(), SqlCompileError>,
) -> Result<(), SqlCompileError> {
    let mut work = vec![Step::Visit(fragment.root())];
    while let Some(step) = work.pop() {
        check()?;
        match step {
            Step::End => text.push_str("]}"),
            Step::Comma => text.push(','),
            Step::Visit(node) => {
                start(text, node, stage_base)?;
                work.push(Step::End);
                for (position, child) in node.children.iter().enumerate().rev() {
                    work.push(Step::Visit(fragment.child(child)));
                    if position > 0 {
                        work.push(Step::Comma);
                    }
                }
            }
        }
    }
    Ok(())
}

fn start(text: &mut String, node: &DisplayNode, stage_base: u32) -> Result<(), SqlCompileError> {
    let mut descriptor = node.descriptor.clone();
    if !node.remote_sources.is_empty() {
        let ids = source_fragments(&node.remote_sources, stage_base)
            .ok_or_else(|| invalid("Public stage number overflow"))?;
        descriptor.insert("sourceFragmentIds".into(), Value::String(ids));
    }
    let details = node.details.iter().cloned().map(Value::String).collect();
    let fields = Map::from_iter([
        ("name".into(), Value::String(node.name.into())),
        ("descriptor".into(), Value::Object(descriptor)),
        ("outputs".into(), Value::Array(node.outputs.clone())),
        ("details".into(), Value::Array(details)),
        ("id".into(), Value::String(node.id.to_string())),
        (
            "estimates".into(),
            Value::Array(node.estimate.iter().cloned().collect()),
        ),
    ]);
    text.push_str(&serde_json::to_string(&fields).map_err(|e| invalid(&e.to_string()))?);
    text.pop();
    text.push_str(",\"children\":[");
    Ok(())
}
