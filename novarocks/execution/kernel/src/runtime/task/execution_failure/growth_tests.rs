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

use super::*;
use novarocks_execution_types::local_memory::{
    LocalMemoryConsumer, LocalMemoryConsumers, LocalMemoryLimitFacts,
};
use novarocks_failure_types::FailureProjection;
use novarocks_memory::{ExceededMemoryLimit, GrowthError};

#[test]
fn local_memory_limit_domain_and_kernel_keep_the_original_growth_or_real_report() {
    let task = crate::runtime::query_memory::test_task_memory_context(100 * 1024);
    let mut held = task.growth();
    held.set_bytes(256).unwrap();
    for (cause, target, growth, allocated, limit) in [
        (
            GrowthError::QueryLimit {
                requested: 1152,
                required_growth: 896,
                allocated: -264,
                limit: 1024,
            },
            1152,
            Some(896),
            -264,
            1024,
        ),
        (
            GrowthError::Exceeded(ExceededMemoryLimit {
                allocated_bytes: 90 * 1024,
                delta_bytes: 20 * 1024,
                limit_bytes: 100 * 1024,
            }),
            20 * 1024,
            None,
            90 * 1024,
            100 * 1024,
        ),
    ] {
        for failure in [
            ExecutionFailure::growth_refusal(&task, cause),
            ExecutionFailure::from(ExecutionFailure::growth_kernel_refusal(&task, cause)),
        ] {
            let fact = failure.failure_fact();
            let resource = fact.resource().unwrap();
            assert_eq!(resource.requested, Some(target));
            assert_eq!(resource.required_growth, growth);
            assert_eq!(resource.committed, u64::try_from(allocated).ok());
            let detail = failure.safe_detail();
            assert_eq!(
                LocalMemoryLimitFacts::from_failure(fact, detail.as_str()),
                Some(LocalMemoryLimitFacts {
                    limit_bytes: limit,
                    allocated_bytes: allocated,
                    delta_bytes: growth.unwrap_or(target),
                })
            );
            let consumers = LocalMemoryConsumers::decode(detail.as_str()).unwrap();
            assert_eq!(consumers[0].bytes, 256);
            assert!(matches!(consumers[0].consumer,LocalMemoryConsumer::Stage(id) if id.get()==1));
        }
    }
}
