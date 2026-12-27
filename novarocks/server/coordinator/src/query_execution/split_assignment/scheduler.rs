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

//! Scheduling against actual encoded connector messages.
use novarocks_attempt::split_delivery::{SplitDeliverySettlement, TaskSplitSnapshot};
use novarocks_cluster_types::UniqueId;
use novarocks_coordination::{manifest::FragmentId, split::*};
use novarocks_execution_types::{QueryExecutionId, QueryId};
use novarocks_rpc_codec::connector_read::quote_target;
use std::collections::BTreeMap;
mod tests;
