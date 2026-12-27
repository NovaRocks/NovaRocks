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

//! Inspect result field domain diagnostics directly in the validation context.

use super::super::*;
use crate::{FragmentBuilder, PipelineDopDomain, ResultField, ResultPort, ResultValueDomain};
use novarocks_scalar_types::{
    FunctionValueType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
    ValueTypeStorageLifetime as Hold,
};
use std::sync::Arc;

fn json(nested: bool) -> FunctionValueType {
    let item = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        Hold::pure(),
    )
    .unwrap();
    if !nested {
        return FunctionValueType::try_from_value(
            item,
            ValueLayout::try_new(&arrow_schema::DataType::LargeBinary, Hold::pure()).unwrap(),
        )
        .unwrap();
    }
    let root = ValueTypeRef::try_new(ValueKind::List(item), false, Hold::pure()).unwrap();
    let layout = arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
        "item",
        arrow_schema::DataType::LargeBinary,
        true,
    )));
    FunctionValueType::try_from_value(root, ValueLayout::try_new(&layout, Hold::pure()).unwrap())
        .unwrap()
}

#[test]
fn result_port_checks_the_top_level_domain_even_when_storage_matches() {
    for (actual, domain) in [
        (json(false), ResultValueDomain::Json),
        (json(true), ResultValueDomain::Plain),
    ] {
        let id = FragmentId::new(0);
        let root = NodeId::new(1);
        let mut builder = FragmentBuilder::new(id);
        let value = builder
            .add_value(
                actual.clone(),
                ValueOrigin::NodeOutput {
                    node: root,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        builder
            .add_values(root, Box::default(), Box::from([value]))
            .unwrap();
        let fragment = builder
            .finish_fixture_definition(
                root,
                FragmentSink::Result,
                PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let mut result = ResultPort {
            fragment: id,
            output: fragment.nodes()[&root].output.clone(),
            fields: Box::from([ResultField {
                domain,
                name: "result".into(),
                alias: None,
                value,
                ty: actual,
            }]),
        };
        let mut errors = ValidationContext::new();
        validate_result_port_fields(&fragment, &result, &mut errors);
        assert!(errors.is_empty(), "{:?}", *errors);
        if domain == ResultValueDomain::Json {
            result.fields[0].domain = ResultValueDomain::Variant;
            assert!(ResultValueDomain::Variant.matches_storage(result.fields[0].ty.data_type()));
            validate_result_port_fields(&fragment, &result, &mut errors);
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].path(), "result_port.fields");
        }
    }
}
