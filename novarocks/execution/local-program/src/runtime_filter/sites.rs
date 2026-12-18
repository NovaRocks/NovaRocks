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

//! Immutable runtime-filter sites keep their actual collection creator.

use crate::program::{AggregateTopNFilter, FilterConsumerAtExpr};
use novarocks_scalar_types::{
    ValueTypeStorageLifetime,
    owned_resources::layout::{LayoutResourceError, arc_layout},
};
use std::{alloc::Layout, fmt, ops::Deref, sync::Arc};

struct CreatedSites<T> {
    entries: Vec<T>,
}

#[derive(Clone)]
enum SiteStorage<T> {
    Legacy(Vec<T>),
    Created(Arc<CreatedSites<T>>),
}

#[derive(Clone)]
struct SiteCollection<T> {
    storage: SiteStorage<T>,
    // The full private Arc, including its backing, drops before this marker.
    _creator: ValueTypeStorageLifetime,
}

impl<T> SiteCollection<T> {
    fn legacy(entries: Vec<T>) -> Self {
        Self {
            storage: SiteStorage::Legacy(entries),
            _creator: ValueTypeStorageLifetime::pure(),
        }
    }

    fn try_from_vec_observed<E: From<LayoutResourceError>>(
        entries: Vec<T>,
        storage: ValueTypeStorageLifetime,
        mut request: impl FnMut(Layout) -> Result<(), E>,
    ) -> Result<Self, E> {
        if entries.capacity() == 0 {
            return Ok(Self::legacy(entries));
        }
        // Keep the moved, already-paid Vec ahead of its creator on rejection.
        let creator = storage;
        let entries = entries;
        request(arc_layout(Layout::new::<CreatedSites<T>>())?)?;
        Ok(Self {
            storage: SiteStorage::Created(Arc::new(CreatedSites { entries })),
            _creator: creator,
        })
    }

    fn as_slice(&self) -> &[T] {
        match &self.storage {
            SiteStorage::Legacy(entries) => entries,
            SiteStorage::Created(owner) => &owner.entries,
        }
    }
}

macro_rules! site_collection {
    ($name:ident, $element:ty) => {
        /// Whole immutable sites. Legacy clones retain the original Vec clone
        /// behavior; created collections share their complete original owner.
        #[derive(Clone)]
        pub struct $name(SiteCollection<$element>);

        impl $name {
            /// Move the original Vec without shrinking or reallocating it.
            /// The caller must have admitted its actual backing before Vec
            /// allocation on the scope represented by `storage`. This method
            /// requests only the new private Arc holder; zero-capacity input
            /// needs no holder. Empty input with spare capacity still retains
            /// its actual stock. No backing is charged twice or authorized here.
            pub fn try_from_vec_observed<E: From<LayoutResourceError>>(
                entries: Vec<$element>,
                storage: ValueTypeStorageLifetime,
                request: impl FnMut(Layout) -> Result<(), E>,
            ) -> Result<Self, E> {
                SiteCollection::try_from_vec_observed(entries, storage, request).map(Self)
            }

            pub fn as_slice(&self) -> &[$element] {
                self.0.as_slice()
            }
        }

        impl From<Vec<$element>> for $name {
            fn from(entries: Vec<$element>) -> Self {
                Self(SiteCollection::legacy(entries))
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Vec::new().into()
            }
        }
        impl Deref for $name {
            type Target = [$element];
            fn deref(&self) -> &Self::Target {
                self.as_slice()
            }
        }
        impl AsRef<[$element]> for $name {
            fn as_ref(&self) -> &[$element] {
                self.as_slice()
            }
        }
        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.as_slice().fmt(formatter)
            }
        }
        impl<'a> IntoIterator for &'a $name {
            type Item = &'a $element;
            type IntoIter = std::slice::Iter<'a, $element>;
            fn into_iter(self) -> Self::IntoIter {
                self.as_slice().iter()
            }
        }
    };
}

site_collection!(AggregateTopNFilters, AggregateTopNFilter);
site_collection!(ScanFilterConsumers, FilterConsumerAtExpr);
