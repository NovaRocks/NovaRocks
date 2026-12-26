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

//! Statement facts shared by resource group selection and admission.

/// Original client tags in first-seen order, with case-sensitive membership.
pub type ClientTags = indexmap::IndexSet<String>;

/// Estimates supplied by the client, independent of configured selector ranges.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RequestEstimates {
    pub execution_millis: Option<u64>,
    pub cpu_millis: Option<u64>,
    pub peak_bytes: Option<u64>,
}

/// The statement kinds of Trino 484, including those NovaRocks does not run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryType {
    Select,
    Explain,
    Describe,
    Insert,
    Update,
    Delete,
    Analyze,
    DataDefinition,
    AlterTableExecute,
    Merge,
}

/// Borrowed only during selection. The queue retains no request text or identity.
pub struct SelectionCriteria<'a> {
    pub user: &'a str,
    pub groups: &'a [String],
    pub original_user: &'a str,
    pub authenticated_user: Option<&'a str>,
    pub source: Option<&'a str>,
    pub client_tags: &'a ClientTags,
    pub estimates: RequestEstimates,
    pub query_text: &'a str,
    pub query_type: Option<QueryType>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PriorityOrigin {
    Default,
    Session,
    Statement,
}

/// The signed session value. Only actual queue insertion requires a positive priority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueryPriority {
    pub value: i32,
    pub origin: PriorityOrigin,
}

impl QueryPriority {
    pub const DEFAULT: Self = Self {
        value: 1,
        origin: PriorityOrigin::Default,
    };
}
