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

//! Inspect result guarantees at the private declaration boundary.

use super::*;
use arrow::datatypes::DataType;
use novarocks_physical_plan::{FragmentId, NodeId, OutputPort, ResultValueDomain, ValueId};
use novarocks_scalar_types::FunctionValueType;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
fn port(ty: FunctionValueType) -> ResultPort {
    ResultPort {
        fragment: FragmentId::new(0),
        output: OutputPort {
            node: NodeId::new(1),
            columns: Box::from([ValueId::new(2)]),
        },
        fields: Box::from([ResultField {
            domain: ResultValueDomain::Plain,
            name: "value".into(),
            alias: Some("alias".into()),
            value: ValueId::new(2),
            ty,
        }]),
    }
}
#[test]
fn published_guarantee_is_exact_after_original_owner_admission() {
    let version = PlanVersionId::try_new([5; 16]).unwrap();
    let required = port(FunctionValueType::new(DataType::Int8, false));
    let nullable = port(required.fields[0].ty.with_nullable(true).unwrap());
    let admitted = SqlResultDeclaration::capture(version, required.clone())
        .publish(version, &nullable, &Control)
        .unwrap();
    assert_eq!(admitted.checked_loan().original_port(), &nullable);
    admitted
        .recheck_observed(version, &nullable, &Control)
        .unwrap();
    assert!(matches!(
        admitted.recheck_observed(version, &required, &Control),
        Err(ResultDeclarationError::Association(
            "source result declaration differs from its completed guarantee"
        ))
    ));
    let unchanged = SqlResultDeclaration::capture(version, required.clone())
        .publish(version, &required, &Control)
        .unwrap();
    // A published required guarantee cannot silently widen later either.
    assert!(matches!(
        unchanged.recheck_observed(version, &nullable, &Control),
        Err(ResultDeclarationError::Association(
            "source result declaration differs from its completed guarantee"
        ))
    ));
    let different_carrier = port(FunctionValueType::new(DataType::Int16, true));
    assert!(matches!(
        SqlResultDeclaration::capture(version, required).publish(
            version,
            &different_carrier,
            &Control
        ),
        Err(ResultDeclarationError::Association(_))
    ));
}
