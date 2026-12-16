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

// Inspect private cache occupancy and prove a hit needs no available worker.
use super::*;
use std::{fs::write, time::Duration};
#[tokio::test]
async fn positive_and_negative_entries_expire_with_their_password_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut file = PasswordFile {
        path: dir.path().join("users"),
        refresh: Duration::from_secs(5),
        cache_size: 2,
    };
    write(
        &file.path,
        "alice:1000:73616c74:6e88be8bad7eae9d9e10aa061224034fed48d03f",
    )
    .unwrap();
    let store = PasswordStore::load(&file).unwrap();
    let pool = ComputePool::new(1).unwrap();
    let key = hmac::Key::new(hmac::HMAC_SHA256, &[0; 32]);
    let valid = SecretValue::new("password");
    let wrong = SecretValue::new("different");
    for _ in 0..2 {
        assert!(store.verify("alice", &valid, &key, &pool).await.unwrap());
        assert!(!store.verify("alice", &wrong, &key, &pool).await.unwrap());
        assert_eq!(store.cache.as_ref().unwrap().lock().unwrap().len(), 2);
        pool.shutdown().await;
    }
    let next = PasswordStore::load(&file).unwrap();
    assert_eq!(
        next.verify("alice", &valid, &key, &pool).await,
        Err(Unavailable)
    );
    file.cache_size = 0;
    assert!(PasswordStore::load(&file).unwrap().cache.is_none());
}
