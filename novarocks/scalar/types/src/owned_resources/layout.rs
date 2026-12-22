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

//! Layouts of publicly observable shared payloads.

use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LayoutResourceError {
    SourceModel,
    ArcHeader,
    ArcBacking,
    Arithmetic,
}

impl std::fmt::Display for LayoutResourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::SourceModel => "allocation layout source model is unsupported",
            Self::ArcHeader => "Arc header layout cannot be represented",
            Self::ArcBacking => "Arc backing layout cannot be represented",
            Self::Arithmetic => "allocation request layout arithmetic overflow",
        })
    }
}
impl std::error::Error for LayoutResourceError {}

/// A shared value contributes its public payload once. Its users already
/// account for their own Arc fields. The owning scope tracks private storage.
/// Keep the fallible port shared with other request authors.
pub fn arc_layout(payload: Layout) -> Result<Layout, LayoutResourceError> {
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sharing_preserves_the_public_payload_even_for_empty_and_overaligned_slices() {
        for (size, alignment) in [(0, 1), (0, 64), (1, 1), (3, 32), (32, 32)] {
            let payload = Layout::from_size_align(size, alignment).unwrap();
            assert_eq!(arc_layout(payload), Ok(payload));
        }
        assert!(Layout::array::<u32>(usize::MAX).is_err());
    }
}
