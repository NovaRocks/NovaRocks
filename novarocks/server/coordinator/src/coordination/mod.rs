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

//! Bind the execution host to this coordinator's services.
mod bindings;
pub(crate) use bindings::Coordinator;
#[cfg(test)]
pub(crate) mod running;
#[cfg(test)]
pub(crate) mod writer;
pub(crate) mod install {
    use super::Coordinator;
    pub(crate) type Process = novarocks_coordination::runtime::install::Process<Coordinator>;
    #[cfg(test)]
    pub(crate) type Binding = novarocks_coordination::runtime::install::Binding<Coordinator>;
    #[cfg(test)]
    pub(crate) type Installer = novarocks_coordination::runtime::install::Installer<Coordinator>;
    #[cfg(test)]
    use super::handle::Handle;
    #[cfg(test)]
    mod tests;
}
#[cfg(test)]
pub(crate) mod supervision {
    pub(crate) use novarocks_coordination::runtime::testing::probe;
    pub(crate) mod tests;
}
#[cfg(test)]
mod handle {
    pub(super) type Handle = novarocks_coordination::runtime::testing::Handle<super::Coordinator>;
}
#[cfg(test)]
mod message {
    use super::Coordinator;
    use novarocks_coordination::runtime::testing;
    pub(super) type Inbox = testing::Inbox<Coordinator>;
    pub(super) type Message = testing::Message<Coordinator>;
    pub(super) use testing::Received;
}
#[cfg(test)]
pub(crate) mod jobs {
    pub(crate) use novarocks_coordination::runtime::testing::{SplitJob, SplitJobKind};
}

pub(crate) type LogicalAttemptBindingCell =
    novarocks_query::coordination::binding::LogicalAttemptBindingCell<Coordinator>;
