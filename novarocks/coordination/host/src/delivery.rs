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

//! Deliveries are issued only by the original relay and consumer.
mod capacity;
mod computation;
mod health;
pub use capacity::{ConsumerActivity, ResultCapacity, StreamedProducer};
pub use computation::{InternalComputationConsumer, InternalConsumerFuture};
pub use health::StatementBackendHealthFailure;
mod result;
mod root_delivery;
mod root_relay;
pub use result::*;
pub use root_delivery::*;
pub use root_relay::*;

mod consumer;
mod internal_result;
mod start;
pub use consumer::{ClientFailure, ConsumerExecutor, ConsumerObservationPort};
pub use internal_result::*;
pub use start::*;

mod relay;
pub use relay::{
    RelayBackend, RelayExecutor, RootAckFuture, SealProducer, StreamedRowsComputedCut,
};
