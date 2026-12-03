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

use std::time::Duration;

use novarocks_query_application::serving_admission::{
    FrontendAdmissionError, FrontendServingAdmission, FrontendServingPhase, FrontendServingState,
};

#[test]
fn serving_admission_stopped_during_startup_retains_unstarted_phase() {
    let admission = FrontendServingAdmission::new();
    assert_eq!(
        admission.phase(),
        FrontendServingPhase {
            state: FrontendServingState::Starting,
            ever_ready: false,
        },
    );

    admission.mark_stopping();
    assert_eq!(
        admission.mark_ready_with(
            || panic!("stopped admission opened new Root work"),
            std::convert::identity,
        ),
        Err(FrontendAdmissionError::Stopping)
    );
    assert_eq!(
        admission.register_session(|| panic!("session opened after stop")),
        Err::<(), _>(FrontendAdmissionError::Stopping),
    );
    assert_eq!(
        admission.phase(),
        FrontendServingPhase {
            state: FrontendServingState::Stopping,
            ever_ready: false,
        },
    );
}

#[test]
fn serving_admission_ready_and_startup_history_survive_drain() {
    let admission = FrontendServingAdmission::new();
    admission.mark_ready().expect("publish startup");
    assert_eq!(admission.register_session(|| 7), Ok(7));
    assert_eq!(
        admission.phase(),
        FrontendServingPhase {
            state: FrontendServingState::Ready,
            ever_ready: true,
        },
    );

    admission.begin_drain(Duration::from_secs(1));
    let first_drain = admission.snapshot();
    admission.begin_drain(Duration::from_secs(60));
    assert_eq!(admission.snapshot(), first_drain);
    assert_eq!(
        admission.phase(),
        FrontendServingPhase {
            state: FrontendServingState::Draining,
            ever_ready: true,
        },
    );
    assert_eq!(
        admission.register_session(|| panic!("session opened during drain")),
        Err::<(), _>(FrontendAdmissionError::Draining),
    );

    admission.mark_stopping();
    assert_eq!(
        admission.phase(),
        FrontendServingPhase {
            state: FrontendServingState::Stopping,
            ever_ready: true,
        },
    );
}
