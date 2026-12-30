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

//! What one analysis read and called, for the statement's public description.
//! Access records serve authorization and keep every occurrence. A reference
//! is entered where SQL text names an object, and equal ones merge.

use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RelationReference {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    /// The user whose access was checked. `None` is the statement's own user.
    pub user: Option<Arc<str>>,
    /// Named by the statement or the refreshed definition itself, rather than
    /// by a view or a policy it reached.
    pub direct: bool,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FunctionReference {
    pub name: String,
    pub user: Option<Arc<str>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatementReferences {
    pub relations: BTreeSet<RelationReference>,
    pub functions: BTreeSet<FunctionReference>,
}

impl StatementReferences {
    /// Name the statement's user. A definer with that same name is then no
    /// longer a different reference.
    pub fn for_user(self, user: &Arc<str>) -> Self {
        let name = |checked: Option<Arc<str>>| Some(checked.unwrap_or_else(|| Arc::clone(user)));
        Self {
            relations: self
                .relations
                .into_iter()
                .map(|reference| RelationReference {
                    user: name(reference.user),
                    ..reference
                })
                .collect(),
            functions: self
                .functions
                .into_iter()
                .map(|reference| FunctionReference {
                    user: name(reference.user),
                    ..reference
                })
                .collect(),
        }
    }
}
