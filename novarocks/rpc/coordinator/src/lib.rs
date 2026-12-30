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

//! Coordinator-side Worker RPC calls, connection selection and wire outcomes.

use novarocks_rpc_codec::{TransportBudget, TransportMessageLimits};
/// Server-frozen deployment limits for the Coordinator Task transport.
///
/// The adapter alone materializes the RPC codec budget consumed by its wire
/// ports. Coordinator receives the validated value and never owns a second
/// codec-budget conversion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorTaskTransportBudget(TransportBudget);

impl CoordinatorTaskTransportBudget {
    pub const DEFAULT: Self = Self(TransportBudget::DEFAULT);
    pub fn try_new(message_limits: TransportMessageLimits) -> Option<Self> {
        TransportBudget::new(message_limits).map(Self)
    }
    pub const fn message_limits(self) -> TransportMessageLimits {
        self.0.message_limits()
    }

    pub const fn into_codec(self) -> TransportBudget {
        self.0
    }
}

#[cfg(test)]
mod tests {

    use super::CoordinatorTaskTransportBudget;

    #[test]
    fn coordinator_task_transport_budget_preserves_the_validated_codec_limits() {
        let limits = super::TransportMessageLimits::DEFAULT;
        let budget =
            CoordinatorTaskTransportBudget::try_new(limits).expect("valid transport limits");
        assert_eq!(budget.message_limits(), limits);
        assert_eq!(budget.into_codec().message_limits(), limits);
    }
}

#[cfg(test)]
mod coordinator_selected_origin_tests {
    use novarocks_cluster_types::RpcEndpoint;
    use novarocks_rpc_trust::RpcClientTransport;
    use novarocks_rpc_trust::{
        AutomaticTlsMaterial, DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust,
        ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;

    #[test]
    fn frozen_coordinator_policy_projects_the_same_origin_as_its_actual_connector_without_io() {
        let endpoint = RpcEndpoint::from_host_port("SELECTED.example", 443).unwrap();
        let trust = RpcTrust::new(
            DeploymentId::parse("coordinator-origin-pure").unwrap(),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .unwrap(),
            RpcCallerSubject::parse("fe@localhost:19040").unwrap(),
            RpcTransportMode::Automatic,
        );
        let material = AutomaticTlsMaterial::for_endpoint(trust.clone(), endpoint.clone()).unwrap();
        assert!(!crate::transport::protects_query_credentials(
            &material.client_transport(),
            &trust
        ));
        trust
            .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        for (transport, expected) in [
            (
                RpcClientTransport::plaintext(),
                "http://selected.example:443",
            ),
            (material.client_transport(), "https://selected.example"),
        ] {
            let projected = transport
                .selected_network_origin(&endpoint)
                .unwrap()
                .into_owned();
            let connector = transport.connector_for(endpoint.clone()).unwrap();
            assert_eq!(projected.as_str(), expected);
            assert_eq!(
                crate::transport::protects_query_credentials(&transport, &trust),
                expected.starts_with("https://")
            );
            assert_eq!(
                projected,
                connector.selected_network_origin().unwrap().into_owned()
            );
        }
    }
}

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub mod apply;
pub mod apply_send_owner;
#[cfg(novarocks_dev_controls)]
pub mod control_rpc;
pub mod creation_header;
pub mod data_runtime;
pub mod membership;
pub mod pricing;
pub mod reads;
mod root_result_codec;
pub mod send;
pub mod subscription;
pub mod task_result_transport;
pub mod transport;
pub mod wire;

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}
pub mod query_options;
pub mod split;

pub mod runtime_filter;
