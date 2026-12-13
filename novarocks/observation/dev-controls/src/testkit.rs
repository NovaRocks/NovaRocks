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

//! Private launch directories shared by scope, transport and public session tests.
use crate::session::{DECLARATION_VERSION, DomainGrant, SessionDeclaration, SessionRole};

pub struct PrivateRoot(std::path::PathBuf);
impl PrivateRoot {
    pub fn create() -> Self {
        use std::os::unix::fs::DirBuilderExt;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("g2-{}-{n}", std::process::id()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        Self(path)
    }
    pub fn path(&self) -> &std::path::Path {
        &self.0
    }

    pub fn declaration(&self, millis: u64) -> SessionDeclaration {
        SessionDeclaration {
            schema_version: DECLARATION_VERSION,
            session_id: "test-session".into(),
            launch_id: "launch-one".into(),
            role: SessionRole::Worker,
            lifetime_millis: millis,
            liveness_socket: self.0.join("live.sock"),
            handshake_secret: "abcdefghijklmnopqrstuvwxyz0123456789".into(),
            domain_grants: vec![DomainGrant {
                domain: "test-domain".into(),
                grant_id: "only-once".into(),
                parameters: serde_json::json!({"request":"exact"}),
            }],
        }
    }
}
impl Drop for PrivateRoot {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
