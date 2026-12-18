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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Immutable static order keys retain their actual construction lifetime.

use super::FilterOrderKey;
use novarocks_scalar_types::{
    ValueTypeStorageLifetime,
    owned_resources::layout::{LayoutResourceError, arc_layout},
};
use std::{alloc::Layout, fmt, ops::Deref, sync::Arc};

struct CreatedOrderKeys {
    keys: Box<[FilterOrderKey]>,
}

#[derive(Clone)]
enum KeyStorage {
    Legacy(Arc<[FilterOrderKey]>),
    Created(Arc<CreatedOrderKeys>),
}

/// Whole immutable key inventory. Sharing does not copy member declarations or
/// detach the creator of a newly constructed collection.
#[derive(Clone)]
pub struct FilterOrderKeys {
    keys: KeyStorage,
    // Drop the complete Arc, including its allocation, before creator release.
    _storage: ValueTypeStorageLifetime,
}

impl FilterOrderKeys {
    /// Preserve the original ordinary-reference adapter and its exact sharing.
    pub fn from_legacy(keys: Arc<[FilterOrderKey]>) -> Self {
        Self {
            keys: KeyStorage::Legacy(keys),
            _storage: ValueTypeStorageLifetime::pure(),
        }
    }

    /// Admit the actual one-key Box and private Arc holder before each request.
    /// The supplied lifetime comes from the caller's original creation scope;
    /// this constructor creates no capacity or source authority.
    pub fn try_single_observed<E: From<LayoutResourceError>>(
        declared_key: FilterOrderKey,
        storage: ValueTypeStorageLifetime,
        mut request: impl FnMut(Layout) -> Result<(), E>,
    ) -> Result<Self, E> {
        // Locals also keep a rejected prefix ahead of its creator's release.
        let lifetime = storage;
        let key = declared_key;
        let holder = arc_layout(Layout::new::<CreatedOrderKeys>())?;
        request(Layout::new::<[FilterOrderKey; 1]>())?;
        let keys: Box<[FilterOrderKey]> = Box::new([key]);
        request(holder)?;
        Ok(Self {
            keys: KeyStorage::Created(Arc::new(CreatedOrderKeys { keys })),
            _storage: lifetime,
        })
    }

    pub fn as_slice(&self) -> &[FilterOrderKey] {
        match &self.keys {
            KeyStorage::Legacy(keys) => keys,
            KeyStorage::Created(owner) => &owner.keys,
        }
    }
}

impl Deref for FilterOrderKeys {
    type Target = [FilterOrderKey];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}
impl AsRef<[FilterOrderKey]> for FilterOrderKeys {
    fn as_ref(&self) -> &[FilterOrderKey] {
        self.as_slice()
    }
}
impl fmt::Debug for FilterOrderKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_slice().fmt(f)
    }
}
impl PartialEq for FilterOrderKeys {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl Eq for FilterOrderKeys {}

impl From<Arc<[FilterOrderKey]>> for FilterOrderKeys {
    fn from(keys: Arc<[FilterOrderKey]>) -> Self {
        Self::from_legacy(keys)
    }
}
impl From<Vec<FilterOrderKey>> for FilterOrderKeys {
    fn from(keys: Vec<FilterOrderKey>) -> Self {
        Self::from_legacy(keys.into())
    }
}
