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

//! Coordinates retained by the cursor while each shared Variant borrow is short-lived.

use std::ops::Range;

use novarocks_value_arrays::variant::{Dictionary, VariantRef};

use crate::{RenderError, RenderErrorKind};

pub(super) fn invalid() -> RenderError {
    RenderError {
        kind: RenderErrorKind::InvalidVariant,
        output_ordinal: None,
        required: None,
    }
}

#[derive(Clone, Copy)]
pub(super) struct VariantView {
    metadata_end: usize,
}

impl VariantView {
    pub(super) fn parse(data: &[u8]) -> Result<Self, RenderError> {
        let root = VariantRef::from_serialized(data).map_err(|_| invalid())?;
        Ok(Self {
            metadata_end: size_of::<u32>() + root.dictionary().bytes().len(),
        })
    }

    pub(super) fn metadata(self) -> Range<usize> {
        size_of::<u32>()..self.metadata_end
    }

    pub(super) fn value(self, data: &[u8]) -> Range<usize> {
        self.metadata_end..data.len()
    }

    pub(super) fn dictionary(self, data: &[u8]) -> Result<Dictionary<'_>, RenderError> {
        Dictionary::parse(data.get(self.metadata()).ok_or_else(invalid)?).map_err(|_| invalid())
    }
}

/// Project a slice returned by the shared reader back into the Arrow cell.
pub(super) fn range(data: &[u8], slice: &[u8]) -> Result<Range<usize>, RenderError> {
    let start = (slice.as_ptr() as usize)
        .checked_sub(data.as_ptr() as usize)
        .ok_or_else(invalid)?;
    let end = start.checked_add(slice.len()).ok_or_else(invalid)?;
    if end > data.len() {
        return Err(invalid());
    }
    Ok(start..end)
}
