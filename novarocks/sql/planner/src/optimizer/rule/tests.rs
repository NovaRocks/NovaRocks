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

//! Check the default pattern supplied by the internal rule trait.

use super::*;
struct DummyRule;
impl Rule for DummyRule {
    fn name(&self) -> &str {
        "Dummy"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }
    fn matches(&self, _op: &Operator) -> bool {
        true
    }
    fn apply(
        &self,
        _expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        Ok(vec![])
    }
}
#[test]
fn default_pattern_is_leaf() {
    assert!(matches!(
        DummyRule.pattern(),
        crate::optimizer::pattern::Pattern::Leaf
    ));
}
