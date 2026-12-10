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

//! Participation convergence wire codec.

use novarocks_execution_types::task_execution::participation_convergence::{
    ParticipationConvergenceReceipt, ParticipationConvergenceState, ParticipationConvergenceVersion,
};
use novarocks_proto::novarocks;
use novarocks_proto_codec::{FieldPath, ProtocolError};

use crate::identity::{decode_participation_ref, encode_participation_ref};
use crate::{invalid, invalid_enum, missing};

pub fn decode_participation_convergence_state(
    value: i32,
    path: FieldPath,
) -> Result<ParticipationConvergenceState, ProtocolError> {
    match novarocks::ParticipationConvergenceState::try_from(value) {
        Ok(novarocks::ParticipationConvergenceState::WorkerStoppedAndParticipationFenced) => {
            Ok(ParticipationConvergenceState::WorkerStoppedAndParticipationFenced)
        }
        Ok(novarocks::ParticipationConvergenceState::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "participation convergence state must be a known non-default value",
        )),
    }
}

pub fn encode_participation_convergence_state(value: ParticipationConvergenceState) -> i32 {
    match value {
        ParticipationConvergenceState::WorkerStoppedAndParticipationFenced => {
            novarocks::ParticipationConvergenceState::WorkerStoppedAndParticipationFenced as i32
        }
    }
}

pub fn decode_participation_convergence_receipt(
    src: &novarocks::ParticipationConvergenceReceipt,
    path: FieldPath,
) -> Result<ParticipationConvergenceReceipt, ProtocolError> {
    let participation = src.participation.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("participation"),
            "participation convergence receipt requires an exact participation",
        )
    })?;
    let participation =
        decode_participation_ref(participation, path.clone().field("participation"))?;
    let version = ParticipationConvergenceVersion::new(src.version)
        .map_err(|error| invalid(path.clone().field("version"), error.to_string()))?;
    let state = decode_participation_convergence_state(src.state, path.field("state"))?;
    Ok(ParticipationConvergenceReceipt::new(
        participation,
        version,
        state,
    ))
}

pub fn encode_participation_convergence_receipt(
    value: ParticipationConvergenceReceipt,
) -> novarocks::ParticipationConvergenceReceipt {
    novarocks::ParticipationConvergenceReceipt {
        participation: Some(encode_participation_ref(value.participation())),
        version: value.version().get(),
        state: encode_participation_convergence_state(value.state()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operation::{
        CoveredStatusStreamFact, decode_revision_status_event,
        encode_participation_convergence_event,
    };
    use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
    use novarocks_execution_types::task_execution::identity::ParticipationRef;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_proto_codec::ProtocolErrorKind;

    fn participation() -> ParticipationRef {
        ParticipationRef::new(
            QueryExecutionId::new(
                QueryId::new(41, 42),
                AttemptId::new(3).expect("nonzero attempt"),
            )
            .expect("nonzero query"),
            CoordinatorProcessId::new_v7(),
            WorkerProcessId::new_v7(),
        )
    }

    fn receipt() -> ParticipationConvergenceReceipt {
        ParticipationConvergenceReceipt::new(
            participation(),
            ParticipationConvergenceVersion::FIRST,
            ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
        )
    }

    #[test]
    fn receipt_round_trips_exact_identity_version_and_state() {
        let receipt = receipt();
        let encoded = encode_participation_convergence_receipt(receipt);
        let decoded = decode_participation_convergence_receipt(
            &encoded,
            FieldPath::root("participation_convergence"),
        )
        .expect("valid receipt");
        assert_eq!(decoded, receipt);
    }

    #[test]
    fn receipt_rejects_missing_identity_zero_version_and_unknown_state() {
        let encoded = encode_participation_convergence_receipt(receipt());

        let mut missing_identity = encoded.clone();
        missing_identity.participation = None;
        let error = decode_participation_convergence_receipt(
            &missing_identity,
            FieldPath::root("participation_convergence"),
        )
        .expect_err("identity is mandatory");
        assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);

        let mut zero_version = encoded.clone();
        zero_version.version = 0;
        let error = decode_participation_convergence_receipt(
            &zero_version,
            FieldPath::root("participation_convergence"),
        )
        .expect_err("receipt version must be nonzero");
        assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);

        let mut unknown_state = encoded;
        unknown_state.state = i32::MAX;
        let error = decode_participation_convergence_receipt(
            &unknown_state,
            FieldPath::root("participation_convergence"),
        )
        .expect_err("state set is closed");
        assert_eq!(error.kind(), &ProtocolErrorKind::InvalidEnum);
    }

    #[test]
    fn convergence_event_preserves_the_current_receipt() {
        let expected = receipt();
        let wire = encode_participation_convergence_event(expected);
        let event =
            decode_revision_status_event(&wire, FieldPath::root("task_status_event")).unwrap();
        assert_eq!(
            event.fact,
            CoveredStatusStreamFact::ParticipationConvergence(expected)
        );
        assert_eq!(event.source_revision, None);
    }
}
