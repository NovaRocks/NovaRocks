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

//! Bind mark consumers and optimize correlated aggregates.
mod apply_to_window;
mod consumers;
mod scalar_utils;
mod win_magic_util;

use crate::optimizer::rewrite::rule::LogicalRewriteRule;
pub(crate) use consumers::resolve_consumers;
#[cfg(test)]
pub(crate) use scalar_utils::assert_scalar_subquery;
pub(crate) use scalar_utils::{
    opt_output_columns, project_item_for_column, rewrite_scalar_children,
};

pub(crate) fn subquery_rewrite_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![Box::new(apply_to_window::ApplyToWindow)]
}
