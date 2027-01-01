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

use novarocks_execution::runtime_filter::{RuntimeFilterBindingId, RuntimeFilterChannelId};

use super::*;
use crate::runtime_filter::domain::{
    BackendParticipantIdentity, CollectingWorkerRuntimeFilterEventObserver,
};

fn group() -> (
    BackendSubscriptionGroup,
    BackendRouteEdgeId,
    Arc<CollectingWorkerRuntimeFilterEventObserver>,
) {
    let participant = BackendParticipantIdentity::new(UniqueId::new(1, 2), 3);
    let channel = BackendChannelIdentity::new(
        participant,
        RuntimeFilterBindingId::new(7),
        RuntimeFilterChannelId::new(9),
    );
    let route = BackendRouteEdgeId::new(11);
    let events = Arc::new(CollectingWorkerRuntimeFilterEventObserver::default());
    (
        BackendSubscriptionGroup::new(
            channel,
            RuntimeFilterBindingId::new(7),
            [route],
            [UniqueId::new(12, 13)],
            events.clone(),
        ),
        route,
        events,
    )
}

#[test]
fn a_delivery_without_an_artifact_ends_the_subscription_with_its_reason() {
    for (delivery, reason) in [
        (
            BackendConsumerDelivery::Unavailable(UnavailableReason::RouteUnavailable),
            UnavailableReason::RouteUnavailable,
        ),
        // No representation this consumer accepts leaves it without a filter.
        (
            BackendConsumerDelivery::Unsupported,
            UnavailableReason::MaterializationFailed,
        ),
    ] {
        let (group, route, events) = group();
        let slot = group.subscription(UniqueId::new(12, 13)).unwrap();
        assert!(matches!(
            slot.poll_after(None),
            LivePollOutcome::Idle {
                latest_version: None,
                terminal: None,
            }
        ));
        group.publish(route, delivery, None).unwrap();
        let expected = LiveTerminal::Unavailable(reason);
        let LivePollOutcome::Idle {
            latest_version: None,
            terminal,
        } = slot.poll_after(None)
        else {
            panic!("no artifact was delivered")
        };
        assert_eq!(terminal, Some(expected));
        assert!(events.events().iter().any(|event| matches!(
            event,
            WorkerRuntimeFilterEvent::LiveSubscriptionTerminal {
                terminal,
                retained_version: None,
                ..
            } if *terminal == expected
        )));
    }
}

#[test]
fn materialization_unavailable_overrides_logical_channel_completion() {
    let (group, route, _) = group();
    group
        .publish(
            route,
            BackendConsumerDelivery::Unavailable(UnavailableReason::ResourceLimit),
            Some(LiveTerminal::Completed),
        )
        .unwrap();
    let slot = group.subscription(UniqueId::new(12, 13)).unwrap();
    assert!(matches!(
        slot.poll_after(None),
        LivePollOutcome::Idle {
            latest_version: None,
            terminal: Some(LiveTerminal::Unavailable(UnavailableReason::ResourceLimit)),
        }
    ));
}
