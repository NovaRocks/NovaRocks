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

//! Values are fragment-local. Only a bound exchange mapping allows a name
//! to follow a value across fragments, including independent reads of a CTE.

use super::facts::Facts;
use crate::{
    compiler::{SqlCompileControl, SqlCompileError},
    explain::sql_type,
};
use novarocks_physical_plan::{FragmentId, PhysicalPlan, ValueId, ValueType};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Key = (FragmentId, ValueId);

pub(super) struct Symbols<'plan> {
    pub(super) plan: &'plan PhysicalPlan,
    names: BTreeMap<Key, String>,
}

#[derive(Default)]
struct Names {
    names: BTreeMap<Key, String>,
    used: BTreeMap<FragmentId, BTreeSet<String>>,
}

impl Names {
    fn assign(&mut self, key: Key, mut name: String) {
        let used = self.used.entry(key.0).or_default();
        if !used.insert(name.clone()) {
            let prefix = format!("{name}_{}", key.1.get());
            name.clone_from(&prefix);
            let mut n = 1;
            while !used.insert(name.clone()) {
                name = format!("{prefix}_{n}");
                n += 1;
            }
        }
        self.names.insert(key, name);
    }

    fn imports(
        &mut self,
        mut imports: BTreeMap<Key, Key>,
        control: &SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        // A receiving fragment may itself be the source of another edge.
        // Resolve each path once, without depending on fragment numbering.
        let mut path = Vec::new();
        while let Some((destination, mut source)) = imports.pop_first() {
            control.check()?;
            path.push(destination);
            while let Some(next) = imports.remove(&source) {
                path.push(source);
                source = next;
            }
            while let Some(destination) = path.pop() {
                let name = self.names.get(&source).ok_or_else(missing_symbol)?.clone();
                self.assign(destination, name);
                source = destination;
            }
        }
        Ok(())
    }
}

impl<'plan> Symbols<'plan> {
    pub(super) fn new(
        plan: &'plan PhysicalPlan,
        facts: &Facts,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut imports = BTreeMap::new();
        for edge in plan.edges().values() {
            for (&source, &(_, destination)) in edge
                .source
                .projection
                .iter()
                .zip(&edge.destination.receive_mapping)
            {
                control.check()?;
                imports.insert(
                    (edge.destination.fragment, destination),
                    (edge.source.fragment, source),
                );
            }
        }

        let mut names = Names::default();
        for (&key, name) in &facts.columns {
            control.check()?;
            names.assign(key, name.clone());
        }
        for fragment in plan.fragments().values() {
            for &value in fragment.values().keys() {
                control.check()?;
                let key = (fragment.id(), value);
                if !names.names.contains_key(&key) && !imports.contains_key(&key) {
                    names.assign(key, format!("expr_{}_{}", fragment.id().get(), value.get()));
                }
            }
        }
        names.imports(imports, control)?;
        Ok(Self {
            plan,
            names: names.names,
        })
    }

    pub(super) fn name(
        &self,
        fragment: FragmentId,
        value: ValueId,
    ) -> Result<&str, SqlCompileError> {
        self.names
            .get(&(fragment, value))
            .map(String::as_str)
            .ok_or_else(missing_symbol)
    }

    pub(super) fn outputs(
        &self,
        fragment: FragmentId,
        values: &[ValueId],
    ) -> Result<Vec<Value>, SqlCompileError> {
        let definitions = self
            .plan
            .fragments()
            .get(&fragment)
            .ok_or_else(missing_symbol)?
            .values();
        values
            .iter()
            .map(|&value| {
                let definition = definitions.get(&value).ok_or_else(missing_symbol)?;
                typed(self.name(fragment, value)?, &definition.ty)
            })
            .collect()
    }
}

fn missing_symbol() -> SqlCompileError {
    SqlCompileError::Compilation("Unbound symbol in distributed EXPLAIN".into())
}

pub(super) fn typed(name: &str, ty: &ValueType) -> Result<Value, SqlCompileError> {
    Ok(json!({"name": name, "type": sql_type::render(ty)?}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separate_cte_imports_keep_their_identity_across_multiple_hops() {
        let key = |fragment, value| (FragmentId::new(fragment), ValueId::new(value));
        let producer = key(3, 5);
        let direct = key(1, 5);
        let second = key(1, 7);
        let forwarded = key(0, 2);
        let imports = BTreeMap::from([(direct, producer), (second, producer), (forwarded, direct)]);
        let mut names = Names::default();
        names.assign(producer, "k".into());
        names.assign(key(1, 1), "k_7".into());
        names
            .imports(imports, &SqlCompileControl::unbounded())
            .unwrap();
        assert_eq!(names.names[&producer], names.names[&direct]);
        assert_eq!(names.names[&direct], names.names[&forwarded]);
        assert_ne!(names.names[&direct], names.names[&second]);
        assert_ne!(names.names[&key(1, 1)], names.names[&second]);
    }
}
