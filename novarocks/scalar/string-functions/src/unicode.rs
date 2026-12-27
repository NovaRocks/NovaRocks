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

use icu_casemap::CaseMapper;
use regex_syntax::{
    Parser,
    hir::{Class, ClassUnicode, HirKind},
};
use std::{cmp::Ordering, sync::LazyLock};

/// Trino 484's JDK 25 uses Unicode 16.0, while ICU4X 2.1 uses Unicode 17.
/// The locked regex-syntax tables supply the Unicode 16.0 assigned ranges.
static UNICODE_16_AGE: LazyLock<ClassUnicode> = LazyLock::new(|| unicode_class(r"\p{Age=16.0}"));
static LETTERS: LazyLock<ClassUnicode> = LazyLock::new(|| unicode_class(r"\p{L}"));

fn unicode_class(pattern: &str) -> ClassUnicode {
    let hir = Parser::new()
        .parse(pattern)
        .expect("locked Unicode property");
    match hir.into_kind() {
        HirKind::Class(Class::Unicode(class)) => class,
        _ => unreachable!("expected a Unicode range class"),
    }
}

fn contains(class: &ClassUnicode, character: char) -> bool {
    class
        .ranges()
        .binary_search_by(|range| {
            if character < range.start() {
                Ordering::Greater
            } else if character > range.end() {
                Ordering::Less
            } else {
                Ordering::Equal
            }
        })
        .is_ok()
}

pub(super) fn assigned_in_unicode_16(character: char) -> bool {
    character.is_ascii() || contains(&UNICODE_16_AGE, character)
}

/// Character.isLetter(char) excludes both surrogate halves of supplementary letters.
pub(super) fn is_bmp_letter(character: char) -> bool {
    if character.is_ascii() {
        character.is_ascii_alphabetic()
    } else {
        character.len_utf16() == 1 && contains(&LETTERS, character)
    }
}

fn guard(source: char, mapped: char) -> char {
    if source == mapped || (assigned_in_unicode_16(source) && assigned_in_unicode_16(mapped)) {
        mapped
    } else {
        source
    }
}

pub(super) fn lowercase(character: char) -> char {
    guard(character, CaseMapper::new().simple_lowercase(character))
}

pub(super) fn uppercase(character: char) -> char {
    guard(character, CaseMapper::new().simple_uppercase(character))
}

pub(super) fn titlecase(character: char) -> char {
    guard(character, CaseMapper::new().simple_titlecase(character))
}
