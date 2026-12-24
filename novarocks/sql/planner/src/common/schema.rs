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

use crate::column_id::ColumnId;

/// Query-local identifier of one already-sealed common-table-expression.
///
/// This scalar carries no planner construction capability; execution uses it
/// only to correlate CTE producer and consumer artifacts in the same plan.
pub type CteId = u32;

#[derive(Clone, Debug, PartialEq)]
pub struct OutputColumn {
    pub column_id: ColumnId,
    pub name: String,
    pub value_type: novarocks_scalar_types::FunctionValueType,
    pub is_internal: bool,
}
