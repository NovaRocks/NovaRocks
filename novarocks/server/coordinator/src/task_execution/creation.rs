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

//! Supply the FE accounting hooks for deployments frozen at send admission.
use novarocks_coordination::creation::CreationServices;
use novarocks_execution_types::FrozenBytes;

pub(crate) static CREATION: CreationServices = CreationServices {
    codec: novarocks_coordination::creation::CreationCodec {
        deployment: |seed| {
            #[cfg(all(test, novarocks_dev_controls))]
            tests::pricing_started();
            (novarocks_coordinator_rpc::pricing::CREATION_CODEC.deployment)(seed)
        },
        ..novarocks_coordinator_rpc::pricing::CREATION_CODEC
    },
    priced: crate::metrics::task_creation::create_priced,
    retain: |bytes| {
        #[cfg(test)]
        tests::record_deployment_freeze();
        let retained = crate::metrics::task_creation::create_frozen(bytes.len());
        FrozenBytes::freeze_encoded_with_custody(bytes, retained)
    },
};

#[cfg(test)]
pub(crate) mod tests;
