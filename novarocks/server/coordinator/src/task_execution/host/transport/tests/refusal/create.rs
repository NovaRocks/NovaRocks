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

//! The unknown header and the exact refusal share a single original send.

use super::*;

#[tokio::test]
async fn shared_create_refusal_settles_original_unknown_before_terminal() {
    let (mut cut, send, operations, p) = Cut::new(false).await;
    cut.clock.set_seconds(3);
    let header = operations[0].operation_id();
    assert_ne!(header, operations[1].operation_id());
    let unknown =
        OperationAcknowledgement::transport_unknown(header, OperationKind::CreationHeader)
            .attempt_observation(header, send, false, None)
            .unwrap();
    let step = cut.step(
        cut.sources.backend_source,
        AttemptInput::Executor(ExecutorFact::Operation(unknown)),
    );
    let effects = cut.advance(step).await;
    assert!(!effects.iter().any(|effect| matches!(&effect.body,EffectBody::Port(port) if matches!(port.body,AttemptToLogicalBody::AttemptTerminal(_)))));
    cut.assert_record(1, p, header, send, AttemptIssueSettlement::TransportUnknown);
    cut.original_refusal(&operations[1], send, p).await;
    cut.owner.finish().await;
}
