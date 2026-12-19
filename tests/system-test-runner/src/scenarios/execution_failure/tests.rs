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

use novarocks_execution_types::{
    failure::{
        FailureClass, FailureFact, ResourceDimension, ResourceFacts, ResourceScope, memory_reason,
    },
    local_memory::{LocalMemoryConsumers, LocalMemoryLimitFacts},
};

fn limit_fact(
    requested: u64,
    growth: Option<u64>,
    committed: Option<u64>,
    request: bool,
) -> FailureFact {
    FailureFact::new(
        FailureClass::Resource,
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
    )
    .with_resource(ResourceFacts {
        request_scope: request.then_some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Query),
        dimension: ResourceDimension::Bytes,
        requested: Some(requested),
        required_growth: growth,
        limit: Some(1024),
        live: None,
        committed,
    })
}

#[test]
fn local_memory_limit_distinguishes_target_delta_and_report() {
    let negative = "local-memory-consumers-v1;-264;s1:256;";
    let positive = "local-memory-consumers-v1;s1:800;";
    for (fact, detail, allocated, delta) in [
        (limit_fact(1152, Some(896), None, true), negative, -264, 896),
        (
            limit_fact(512, Some(256), Some(800), true),
            positive,
            800,
            256,
        ),
        (limit_fact(512, None, Some(800), true), positive, 800, 512),
        (limit_fact(512, None, Some(800), false), positive, 800, 512),
    ] {
        assert_eq!(
            LocalMemoryLimitFacts::from_failure(fact, detail),
            Some(LocalMemoryLimitFacts {
                limit_bytes: 1024,
                allocated_bytes: allocated,
                delta_bytes: delta,
            })
        );
        assert_eq!(LocalMemoryConsumers::decode(detail).unwrap().len(), 1);
        super::assert_query_memory_per_node_fact(fact, Some(detail), 1024).unwrap();
    }
    for (fact, detail) in [
        (limit_fact(896, Some(1152), None, true), negative),
        (limit_fact(1024, Some(896), None, true), negative),
        (limit_fact(1152, Some(0), None, true), negative),
        (limit_fact(1152, Some(896), Some(0), true), negative),
        (limit_fact(512, Some(128), Some(800), true), positive),
        (limit_fact(512, Some(512), Some(800), false), positive),
    ] {
        assert!(LocalMemoryLimitFacts::from_failure(fact, detail).is_none());
        assert!(super::assert_query_memory_per_node_fact(fact, Some(detail), 1024).is_err());
    }
}
