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

//! Logical identity shared by refresh and rewrite. A public name may change
//! independently of the view UUID, definition version and storage binding.

use novarocks_connector_types::ConnectorInstanceId;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MvIdentity {
    pub catalog: ConnectorInstanceId,
    pub view_uuid: [u8; 16],
}

impl MvIdentity {
    pub fn new(catalog: ConnectorInstanceId, view_uuid: [u8; 16]) -> Self {
        Self { catalog, view_uuid }
    }
}
