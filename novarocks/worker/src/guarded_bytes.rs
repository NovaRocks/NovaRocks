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

//! `Bytes` whose last alias returns a NovaRocks-owned grant.
//!
//! Built only on the upstream `Bytes::from_owner` API. The owner and its
//! guard drop together when the final clone or slice of the returned `Bytes`
//! drops, including aliases still held by Tonic/Hyper/H2 while a frame is
//! being written. The owner (the actual backing) drops before the guard, so a
//! credit carried by the guard is never returned while its backing is live.
//!
//! Callers account for the owner record once per position. The allocation
//! scope covers any private overhead of `Bytes::from_owner`.
//!
//! Design: ADR-0170 (docs/adr/ADR-0170-third-party-crates-are-bounded-by-public-configuration-not-forked.md)

use bytes::Bytes;

/// Field order is the drop order: the backing exits before its guard.
struct GuardedOwner<T, G> {
    owner: T,
    _guard: G,
}

impl<T: AsRef<[u8]>, G> AsRef<[u8]> for GuardedOwner<T, G> {
    fn as_ref(&self) -> &[u8] {
        self.owner.as_ref()
    }
}

/// Wrap `owner` so that `guard` drops right after the backing it covers,
/// when the last alias of the returned `Bytes` drops.
pub fn bytes_with_exit_guard<T, G>(owner: T, guard: G) -> Bytes
where
    T: AsRef<[u8]> + Send + 'static,
    G: Send + 'static,
{
    Bytes::from_owner(GuardedOwner {
        owner,
        _guard: guard,
    })
}

/// Size of the record passed to [`Bytes::from_owner`] by [`bytes_with_exit_guard`].
/// Account for separately stored backing and callbacks at their owners.
pub const fn guarded_owner_bytes<T, G>() -> usize {
    std::mem::size_of::<GuardedOwner<T, G>>()
}
