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

//! Encode one fragment at a time. Only the fields of the current node need
//! a JSON value. Neither serialization nor destruction recurses down the plan.

use super::{DisplayIndex, facts::Facts, node, symbols::Symbols};
use crate::compiler::{
    SqlCompileControl, SqlCompileError, SqlDisplayAnnotation, SqlExplainNodeKey,
};
use novarocks_physical_plan::{FragmentId, NodeId, PhysicalPlan};
use serde_json::{Map, Value};

pub struct DistributedJson<'a> {
    index: DisplayIndex<'a>,
    symbols: Symbols<'a>,
    facts: &'a Facts,
    control: &'a SqlCompileControl,
}

fn invalid(message: &str) -> SqlCompileError {
    SqlCompileError::Compilation(message.into())
}

enum Step {
    Visit(NodeId),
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
        for (i, &id) in self.index.plan().fragments().keys().enumerate() {
            if i > 0 {
                text.push(',');
            }
            text.push_str(&format!("\"{}\":", id.get()));
            self.write_fragment(&mut text, id)?;
        }
        text.push('}');
        Ok(text)
    }

    fn write_fragment(&self, text: &mut String, id: FragmentId) -> Result<(), SqlCompileError> {
        self.control.check()?;
        let plan = self.index.plan();
        let fragment = plan
            .fragments()
            .get(&id)
            .ok_or_else(|| invalid("Unknown EXPLAIN fragment"))?;
        let mut work = Vec::new();
        if let Some(port) = plan.result_port().filter(|port| port.fragment == id) {
            start(
                text,
                self.index.root(id),
                node::output(port, &self.symbols)?,
                None,
            )?;
            work.push(Step::End);
        }
        work.push(Step::Visit(fragment.root()));
        while let Some(step) = work.pop() {
            self.control.check()?;
            match step {
                Step::End => text.push_str("]}"),
                Step::Comma => text.push(','),
                Step::Visit(local) => {
                    let node = fragment
                        .nodes()
                        .get(&local)
                        .ok_or_else(|| invalid("Unknown EXPLAIN node"))?;
                    let key = SqlExplainNodeKey::new(id, local);
                    start(
                        text,
                        self.index.real(key),
                        node::fields(fragment, node, &self.symbols, self.facts, self.control)?,
                        self.facts.estimates.get(&key),
                    )?;
                    work.push(Step::End);
                    for (position, child) in node.inputs.iter().enumerate().rev() {
                        work.push(Step::Visit(*child));
                        if position > 0 {
                            work.push(Step::Comma);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn start(
    text: &mut String,
    id: Option<&str>,
    mut fields: Map<String, Value>,
    estimate: Option<&Value>,
) -> Result<(), SqlCompileError> {
    let id = id.ok_or_else(|| invalid("Missing EXPLAIN display ID"))?;
    fields.insert("id".into(), Value::String(id.into()));
    fields.insert(
        "estimates".into(),
        Value::Array(estimate.into_iter().cloned().collect()),
    );
    text.push_str(&serde_json::to_string(&fields).map_err(|e| invalid(&e.to_string()))?);
    text.pop();
    text.push_str(",\"children\":[");
    Ok(())
}
