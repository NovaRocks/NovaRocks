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

//! Passive diagnostic samples shared by coordinator tests.
//! No runtime, round, transport, authorization or exit evidence is constructed.

/// One available runtime-filter contribution from GetFinalNodeExecutionInfo.
pub(crate) fn fixture_runtime_filter_contribution()
-> novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry {
    use novarocks_proto::novarocks as wire;
    novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry::parse(
        wire::QueryTerminalProfileContributionTelemetry {
            telemetry: Some(
                wire::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                    wire::QueryTerminalProfileContributionV1 {
                        version: novarocks_rpc_codec::lifecycle::terminal::QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
                        channels: vec![wire::QueryTerminalRuntimeFilterChannelV1 {
                            channel_binding_id: 1,
                            channel_id: 7,
                            install_state:
                                wire::QueryTerminalRuntimeFilterChannelInstallStateV1::Installed
                                    as i32,
                            terminal_state:
                                wire::QueryTerminalRuntimeFilterChannelTerminalStateV1::Completed
                                    as i32,
                            latest_published_logical_version: Some(3),
                            published_count: 1,
                            completed_count: 1,
                            unavailable_count: 0,
                            cancelled_count: 0,
                        }],
                        ..Default::default()
                    },
                ),
            ),
        },
    )
    .expect("the fixture contribution satisfies the terminal contract")
}

/// Stands in for the optimizer's own timeout, which only the optimizer can
/// author. The text is longer than any bounded diagnostic keeps.
pub(crate) fn optimizer_timeout() -> (novarocks_failure_types::SharedFailureCause, String) {
    use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, sql_reason};
    #[derive(Debug)]
    struct Timeout(String);
    impl std::fmt::Display for Timeout {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }
    impl std::error::Error for Timeout {}
    impl FailureProjection for Timeout {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(FailureClass::Unexpected, sql_reason::OPTIMIZER_TIMEOUT)
        }
    }
    let text = format!(
        "The optimizer exhausted the time limit of 180000 ms: Top rules: {{\n\t\t{}: 9 ms}}",
        "R".repeat(novarocks_failure_types::DIAGNOSTIC_MAX_BYTES)
    );
    let cause = novarocks_failure_types::SharedFailureCause::new(Timeout(text.clone()));
    (cause, text)
}
