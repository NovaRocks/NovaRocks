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

use std::collections::BTreeMap;

use super::properties::{
    PropertyError, PropertyErrorKind, RawProperty, Unit, read_properties, split_fields, unescape,
};

pub(super) fn read(input: &[u8]) -> Result<BTreeMap<String, RawProperty>, PropertyError> {
    read_properties(
        input,
        |line| {
            // Launcher 321 counts Go runes during the key scan, then slices by
            // byte offsets. Go range consumes one byte for each invalid rune.
            let characters = line.utf8_chunks().flat_map(|chunk| {
                chunk.valid().chars().chain(std::iter::repeat_n(
                    char::REPLACEMENT_CHARACTER,
                    chunk.invalid().len(),
                ))
            });
            split_fields(line, characters)
        },
        |key| String::from_utf8(decode_node(key)?).map_err(|_| PropertyErrorKind::NonUtf8Key),
        decode_node,
    )
}

fn decode_node(input: &[u8]) -> Result<Vec<u8>, PropertyErrorKind> {
    let mut decoded = Vec::with_capacity(input.len());
    for part in unescape(input) {
        match part? {
            Unit::Byte(byte) => decoded.push(byte),
            Unit::Unicode(code_point) => {
                // Go utf8.AppendRune replaces invalid scalar values, including
                // individual UTF-16 surrogates, without pairing them.
                let character =
                    char::from_u32(u32::from(code_point)).unwrap_or(char::REPLACEMENT_CHARACTER);
                let mut buffer = [0; 4];
                decoded.extend_from_slice(character.encode_utf8(&mut buffer).as_bytes());
            }
        }
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests;
