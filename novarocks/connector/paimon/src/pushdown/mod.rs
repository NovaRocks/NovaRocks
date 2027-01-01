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

//! Immutable scan choices. Dynamic partition feedback is local to planning.
mod predicate;
use crate::domain::{PaimonColumn as Key,PaimonReadView as Table};
use crate::recipe::{invalid,Recipe};
use novarocks_connector_types::ConnectorError as Error;
use paimon::spec::{Predicate,TableSchema};
use serde::{Deserialize,Serialize};
use std::collections::BTreeSet;

#[derive(Clone,Default,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Choices {
    pub(crate) narrow:bool,
    pub(crate) filter:Option<Predicate>,
    pub(crate) limit:Option<u64>,
}

pub(crate) fn append(schema:&TableSchema)->bool {
    schema.primary_keys().is_empty()
        && !schema.core_options().deletion_vectors_enabled()
}

impl Choices {
    pub(crate) fn check(&self,schema:&TableSchema)->Result<(),Error>{
        if self.filter.as_ref().is_some_and(|p|!predicate::validate(schema,p))
            || self.limit.is_some_and(|n|n==0||usize::try_from(n).is_err())
            || ((self.filter.is_some()||self.limit.is_some())&&!append(schema))
            || (self.filter.is_some()&&self.limit.is_some()) {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Table {
    pub(crate) fn with_choices(&self,choices:Choices)->Result<Self,Error>{
        Self::encode(Recipe{choices,..self.recipe.as_ref().clone()})
    }
    /// Baseline from the identical frozen table and output bindings.
    #[cfg(feature="testkit")]
    pub fn without_pushdown(&self)->Result<Self,Error>{
        self.with_choices(Choices::default())
    }
    pub(crate) fn inputs(&self)->Result<Vec<Key>,Error>{
        if !self.recipe.choices.narrow || self.projection().is_empty() {
            return self.columns();
        }
        let mut used=BTreeSet::new();
        Ok(self.keys()?.into_iter().filter(|k|used.insert(k.field_id())).collect())
    }
}
