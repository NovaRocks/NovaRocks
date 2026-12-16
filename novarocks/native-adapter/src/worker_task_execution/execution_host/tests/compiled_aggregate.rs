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
use novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort;

fn aggregate_fixture(query: i64, dop: i32, profile: bool) -> OwnerFixture {
    OwnerFixture::with_host(query, dop, 256 * 1024 * 1024, profile, |host| {
        host.compiler = Arc::new(compiled_package_host::interpreter_with_functions(
            novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        ));
        host.exchange_receiver_port = Arc::new(ExecutionRuntimeExchangeReceiverPort::new(
            host.execution_runtime.clone(),
        ));
    })
}

#[test]
fn compiled_aggregate_host_creates_a_task_with_and_without_profiling() {
    for profile in [false, true] {
        let fixture = aggregate_fixture(44, 1, profile);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(291, 292));
        let reply = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        let info = fixture.final_info(task);
        let rows = info.operator_statistics();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].operator().as_str(), "ValuesSource");
        assert_eq!(rows[0].peak_memory_bytes(), Some(0));
        fixture.abort();
    }
}
