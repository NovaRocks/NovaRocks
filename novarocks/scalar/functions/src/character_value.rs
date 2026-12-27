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
//! Value semantics of fixed-width SQL CHAR.

use crate::{KernelFailure, kernel_control::internal};
use novarocks_scalar_types::{CharacterKind, ValueKind};

/// The selected declaration carries CHAR width independently of its Utf8 storage.
pub fn fixed_char_width(ty: &crate::FunctionValueType) -> Option<usize> {
    match ty.value_type().kind() {
        ValueKind::BoundedCharacter(character) if character.kind() == CharacterKind::Char => {
            Some(character.length() as usize)
        }
        _ => None,
    }
}

pub fn fixed_char_padding(width: usize, stored_codepoints: usize) -> Result<usize, KernelFailure> {
    width
        .checked_sub(stored_codepoints)
        .ok_or_else(|| internal("CHAR value exceeds its selected width"))
}

/// Return the stored prefix and the input beyond the declared codepoint
/// width. Only CHAR discards trailing ASCII spaces within that width.
/// Assignment casts still have to validate the part beyond the width.
pub(crate) fn character_prefix(
    text: &str,
    width: usize,
    fixed: bool,
    mut step: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<(&str, &str), KernelFailure> {
    let mut end = 0;
    let mut stored = 0;
    for ch in text.chars().take(width) {
        step()?;
        end += ch.len_utf8();
        if !fixed || ch != ' ' {
            stored = end;
        }
    }
    Ok((&text[..stored], &text[end..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FunctionValueType;
    use arrow_schema::DataType;

    #[test]
    fn string_measure_fixed_width_is_selected_by_character_kind() {
        use novarocks_scalar_types::{
            CharacterType, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
        };
        let make_character = |kind, length| {
            let storage = ValueTypeStorageLifetime::pure();
            let kind = ValueKind::BoundedCharacter(CharacterType::new(kind, length).unwrap());
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
                ValueLayout::try_new(&DataType::Utf8, storage).unwrap(),
            )
            .unwrap()
        };
        assert_eq!(
            fixed_char_width(&make_character(CharacterKind::Char, 0)),
            Some(0)
        );
        assert_eq!(
            fixed_char_width(&make_character(CharacterKind::Char, 9)),
            Some(9)
        );
        assert_eq!(
            fixed_char_width(&make_character(CharacterKind::Varchar, 9)),
            None
        );
        assert_eq!(
            fixed_char_width(&FunctionValueType::new(DataType::Utf8, false)),
            None
        );
    }
}
