// SPDX-License-Identifier: Apache-2.0

//! Configuration value syntax shared by deployment and Connector maintenance.

mod data_size;
mod duration;
mod heap_size;

pub use data_size::{DataSizeParseFailure, parse_airlift_data_size, parse_data_size};
pub use duration::{DurationValue, parse_duration};
pub use heap_size::{HeapPercent, HeapSize, HeapSizeParseFailure, parse_heap_size};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValueParseFailure {
    Boolean,
    Enum,
    AmbiguousEnum,
    Duration,
}

/// Parse Airlift's strict Boolean spelling after the caller's file decoding.
pub fn parse_boolean(text: &str) -> Result<bool, ValueParseFailure> {
    if eq_ignore_case(text, "true") {
        Ok(true)
    } else if eq_ignore_case(text, "false") {
        Ok(false)
    } else {
        Err(ValueParseFailure::Boolean)
    }
}

/// Return the declared enum name using Airlift's ordinary enum conversion.
pub fn parse_enum<'a>(text: &str, allowed: &[&'a str]) -> Result<&'a str, ValueParseFailure> {
    let uppercase = text.to_uppercase();
    if let Some(name) = allowed.iter().copied().find(|&name| name == uppercase) {
        return Ok(name);
    }
    let normalized = text.replace('-', "_");
    let mut names = allowed
        .iter()
        .copied()
        .filter(|name| eq_ignore_case(name, &normalized));
    let name = names.next().ok_or(ValueParseFailure::Enum)?;
    if names.next().is_some() {
        return Err(ValueParseFailure::AmbiguousEnum);
    }
    Ok(name)
}

/// Split a comma list with the Unicode whitespace used by Airlift's Guava splitter.
pub fn parse_list(text: &str) -> Vec<&str> {
    text.split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .collect()
}

fn eq_ignore_case(left: &str, right: &str) -> bool {
    left == right
        || left
            .chars()
            .map(simple_case_fold)
            .eq(right.chars().map(simple_case_fold))
}

fn simple_case_fold(ch: char) -> char {
    // Java's equalsIgnoreCase uses one code point at a time. For multi-code-point
    // uppercase mappings, keep the source character (e.g. sharp S versus SS).
    let mut uppercase = ch.to_uppercase();
    let first = uppercase
        .next()
        .expect("every character has an uppercase mapping");
    let simple_uppercase = if uppercase.next().is_some() {
        ch
    } else {
        first
    };
    simple_uppercase
        .to_lowercase()
        .next()
        .expect("every character has a lowercase mapping")
}
