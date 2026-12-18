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

use super::super::AttemptEffectEnvelope;
use crate::control_runtime::host::purpose_tests::stopped_admission_fixture;
use novarocks_attempt::effect::{AttemptEffect, EffectBody, EffectClass};
use novarocks_control_runtime::exit_work::HandoffState;
use novarocks_coordination_types::AttemptActionId;
use std::{num::NonZeroU64, sync::Arc};

#[test]
fn stopped_ordinary_batch_can_retire_before_the_stop_cursor_reuses_its_input() {
    use novarocks_attempt::{config::DispatchLane, effect::DispatchBatch};
    use novarocks_coordination_types::MonotonicInstant;
    let id = NonZeroU64::MIN;
    let batch = AttemptEffectEnvelope::new(AttemptEffect {
        id: AttemptActionId::new(id),
        class: EffectClass::Business,
        body: EffectBody::SendBatch {
            batch: DispatchBatch {
                backend: novarocks_cluster_types::testkit::worker_process_id(),
                lane: DispatchLane::Ordinary,
                control_progress: false,
                operations: Box::new([]),
                deadline: MonotonicInstant::from_origin(std::time::Duration::from_secs(2)),
            },
        },
    });
    let original = stopped_admission_fixture(batch.clone()).expect("unused batch teardown");
    assert!(Arc::ptr_eq(&original, &batch));
    assert_eq!(original.handoff().unwrap().state(), HandoffState::Withdrawn);
}
