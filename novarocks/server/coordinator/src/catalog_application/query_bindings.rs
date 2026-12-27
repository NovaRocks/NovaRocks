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

use super::query_catalog::relation::StatementRelationObservations;
use crate::mv::bindings::MvBindings;
pub use novarocks_catalog::query_bindings::*;
use novarocks_query::preparation::bindings::{BindingScope, ExternalViews};
pub type QueryTableBindingStore = BindingScope<StatementCatalog, MvBindings>;
pub(crate) type FrozenStatementViews = novarocks_query::preparation::bindings::FrozenStatementViews<
    <StatementRelationObservations as ExternalViews>::Snapshot,
    <MvBindings as novarocks_query::preparation::bindings::StorageViews>::Snapshot,
>;
