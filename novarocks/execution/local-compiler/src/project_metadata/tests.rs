// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Check the private request recipe before the metadata host is called.

use arrow_schema::DataType;
use novarocks_expression::testkit::HarnessControl as FixtureControl;
use novarocks_physical_plan::NodeId;
use novarocks_scalar_types::{CompilePhase, FunctionValueType};
use std::sync::Arc;

fn recipe(
    value: &FunctionValueType,
    count: usize,
) -> novarocks_scalar_types::CompleteMetadataRequestFacts {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &FixtureControl,
        CompilePhase::LowerProgram,
    )
    .unwrap();
    let facts = crate::project_metadata::project_output_requests(
        NodeId::new(41),
        0,
        count,
        std::iter::repeat_n((value, Some("same")), count).map(Ok),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    facts.requests
}
#[test]
fn project_metadata_recipe_counts_typed_occurrences_without_external_metadata_or_dictionary_boxes()
{
    let physical = FunctionValueType::new(DataType::Utf8, true);
    let physical_binary = FunctionValueType::new(DataType::LargeBinary, true);
    let dictionary = FunctionValueType::new(
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        true,
    );
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        novarocks_scalar_types::ValueLogicalType::Json,
    )
    .unwrap();
    let child = |metadata: std::collections::HashMap<String, String>| {
        FunctionValueType::new(
            DataType::Struct(
                vec![Arc::new(
                    arrow_schema::Field::new("child", DataType::Int64, true)
                        .with_metadata(metadata),
                )]
                .into(),
            ),
            true,
        )
    };
    let plain_child = child(Default::default());
    let external_child = child(std::collections::HashMap::from([(
        "source-key".into(),
        "source-value".into(),
    )]));
    for count in [0, 1, 3, 128] {
        let physical = recipe(&physical, count);
        assert_eq!(
            recipe(&dictionary, count),
            physical,
            "runtime dictionary encoding does not recreate logical layout boxes"
        );
        assert_eq!(
            recipe(&json, count),
            recipe(&physical_binary, count),
            "complete nominal binding is shared without an execution metadata map"
        );
        assert_eq!(
            recipe(&plain_child, count),
            recipe(&external_child, count),
            "external metadata belongs to the source owner, not the execution projection"
        );
        if count > 0 {
            assert!(physical.allocation_requests_upper_bound > 0);
        }
    }
    assert!(
        recipe(&physical, 128).allocation_request_bytes_upper_bound
            > recipe(&physical, 3).allocation_request_bytes_upper_bound
    );
}
