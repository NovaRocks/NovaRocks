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

use novarocks_execution_types::NodeExecutionState;

/// An event in the coordinator's view of a remote query context.
///
/// This state machine governs what the coordinator may send or conclude. It does
/// not authorize a Worker-side lifecycle mutation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionEvent {
    Establish,
    EstablishCompleted,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionTransition {
    Apply(NodeExecutionState),
    Idempotent,
    AlreadyTerminal,
    Illegal,
}

pub fn classify_node_execution_transition(
    state: NodeExecutionState,
    event: NodeExecutionEvent,
) -> NodeExecutionTransition {
    use NodeExecutionEvent as Event;
    use NodeExecutionState as State;

    match (state, event) {
        (State::Absent, Event::Establish) => NodeExecutionTransition::Apply(State::Establishing),
        (State::Establishing, Event::EstablishCompleted) => {
            NodeExecutionTransition::Apply(State::Active)
        }
        (State::Establishing, Event::Establish) => NodeExecutionTransition::Idempotent,
        (State::Active, Event::Establish | Event::EstablishCompleted) => {
            NodeExecutionTransition::Idempotent
        }
        (State::TerminalRetained | State::Gone, _) => NodeExecutionTransition::AlreadyTerminal,
        _ => NodeExecutionTransition::Illegal,
    }
}

pub const fn node_execution_state_is_closed(state: NodeExecutionState) -> bool {
    matches!(
        state,
        NodeExecutionState::Releasing
            | NodeExecutionState::Aborting
            | NodeExecutionState::TerminalRetained
            | NodeExecutionState::Gone
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn releasing_node_execution_is_closed() {
        assert!(node_execution_state_is_closed(
            NodeExecutionState::Releasing
        ));
    }
}
