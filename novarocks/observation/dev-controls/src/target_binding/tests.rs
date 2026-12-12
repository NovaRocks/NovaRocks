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

//! Exercise the receipt decoder just beyond its private byte bound.
use super::{MAX_BINDING_BYTES, RoleProcessReceipt};
use crate::session::SessionRole;
use crate::testkit::PrivateRoot;
use std::os::unix::fs::{PermissionsExt, symlink};

#[test]
fn ordinary_runner_decodes_only_a_bounded_private_regular_receipt() {
    let root = PrivateRoot::create();
    let receipt = RoleProcessReceipt {
        schema_version: 1,
        session_id: "ordinary-runner-session".into(),
        launch_id: "original-backend-launch".into(),
        role: SessionRole::Worker,
        process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
    };
    let path = root.path().join("process.json");
    receipt.write_private(&path).unwrap();
    assert_eq!(RoleProcessReceipt::read_private(&path).unwrap(), receipt);

    let link = root.path().join("linked.json");
    symlink(&path, &link).unwrap();
    assert!(RoleProcessReceipt::read_private(&link).is_err());
    assert!(RoleProcessReceipt::read_private(root.path()).is_err());

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(RoleProcessReceipt::read_private(&path).is_err());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(&path, vec![b' '; MAX_BINDING_BYTES + 1]).unwrap();
    assert!(RoleProcessReceipt::read_private(&path).is_err());
}
