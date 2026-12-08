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

//! Closed manifest of coordinator-local state families.
//!
//! Every remaining Coordinator-local state belongs to exactly one family and has
//! one classification, one authority or rebuild source, and one
//! retain/clone/wipe policy. Durable product state is deliberately absent:
//! each product exposes its own descriptor and the composition root validates
//! their complete set before opening a StateStore.
//!
//! The closed classification and private prefix carrier keep durable
//! ownership out of this Coordinator-local manifest:
//!
//! - **A `ProcessRuntime` family cannot have a persistent prefix.**
//!   [`ProcessRuntimeContract`] has no prefix field or accessor.
//! - **Coordinator cannot mint a durable prefix.** [`PersistentKeyPrefix`] has no
//!   public constructor, and accelerators in this manifest are in-process.
//!   Product descriptors are the sole definition point for their deployed
//!   prefix and record version.
//!
//! The manifest is a coordinator application fact, not an SPI contract: the
//! StateStore boundary knows about keys and values, and has no opinion about
//! which coordinator family owns them.

#[cfg(test)]
mod classification;
#[cfg(test)]
mod manifest;

#[cfg(test)]
mod tests;
