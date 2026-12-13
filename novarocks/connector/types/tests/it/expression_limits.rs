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

use novarocks_connector_types::{
    ConnectorExpression, ConnectorFunctionName, ConnectorValue, ConnectorValueType, Constraint,
    MAX_CONNECTOR_EXPRESSION_DEPTH, TupleDomain,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn constraints_require_every_expression_variable_to_be_assigned() {
    let expression = ConnectorExpression::Call {
        function: ConnectorFunctionName::try_new("$like").expect("name"),
        value_type: ConnectorValueType::Boolean,
        arguments: vec![ConnectorExpression::Variable {
            name: Arc::from("v0"),
            value_type: ConnectorValueType::Varchar,
        }],
    };
    assert!(
        Constraint::<u32>::try_new(TupleDomain::all(), expression.clone(), BTreeMap::new())
            .is_err()
    );
    let mut assignments = BTreeMap::new();
    assignments.insert(Arc::from("v0"), 7_u32);
    assert!(Constraint::try_new(TupleDomain::all(), expression, assignments).is_ok());
}

#[test]
fn expression_depth_is_bounded() {
    let mut expression = ConnectorExpression::Constant {
        value: Some(ConnectorValue::BigInt(1)),
        value_type: ConnectorValueType::BigInt,
    };
    for _ in 0..MAX_CONNECTOR_EXPRESSION_DEPTH {
        expression = ConnectorExpression::Call {
            function: ConnectorFunctionName::try_new("$negate").expect("name"),
            value_type: ConnectorValueType::BigInt,
            arguments: vec![expression],
        };
    }
    assert!(expression.validate().is_err());
}
