// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) fn escape(text: &str) -> String {
    if text.is_empty() {
        return "__HIVE_DEFAULT_PARTITION__".into();
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        // The Hive character set is intentionally different from URL encoding.
        if c < ' ' || "\"#%'*/:=?\\\x7f{[]^".contains(c) {
            use std::fmt::Write;
            write!(out, "%{:02X}", c as u32).expect("writing to a string");
        } else {
            out.push(c);
        }
    }
    out
}

enum Piece {
    Text(String),
    Column(usize),
}

pub(super) struct Template {
    pieces: Vec<Piece>,
    escape_values: bool,
}

impl Template {
    pub(super) fn bind(
        keys: &[FieldRead],
        base: Option<&str>,
        custom: Option<&String>,
    ) -> Result<Self, Error> {
        let names = keys
            .iter()
            .map(|key| format!("${{{}}}", key.name))
            .collect::<Vec<_>>();
        let suffix = keys
            .iter()
            .zip(&names)
            .map(|(key, slot)| format!("{}={slot}", key.name))
            .collect::<Vec<_>>()
            .join("/");
        let (text, escape_values) = if let Some(t) = custom {
            for (key, slot) in keys.iter().zip(&names) {
                if !t.contains(slot) {
                    return Err(column_error(
                        &key.name,
                        "Partition projection location template is missing a partition column placeholder",
                    ));
                }
            }
            let escape = t
                .strip_suffix('/')
                .unwrap_or(t)
                .strip_suffix(&suffix)
                .is_some_and(|prefix| !names.iter().any(|slot| prefix.contains(slot)));
            (t.clone(), escape)
        } else {
            let path = base
                .filter(|s| !s.is_empty())
                .ok_or_else(|| bad_metadata("Missing Hive table location"))?;
            let separator = if path.ends_with('/') { "" } else { "/" };
            (format!("{path}{separator}{suffix}/"), true)
        };
        let mut rest = text.as_str();
        let mut pieces = Vec::new();
        while let Some((before, after)) = rest.split_once("${") {
            let (name, tail) = after.split_once('}').ok_or_else(|| {
                Error::invalid_column_property("Invalid projection location template".into())
            })?;
            let index = keys.iter().position(|k| k.name == name).ok_or_else(|| {
                Error::invalid_column_property("Unknown projection location column".into())
            })?;
            pieces.push(Piece::Text(before.to_owned()));
            pieces.push(Piece::Column(index));
            rest = tail;
        }
        pieces.push(Piece::Text(rest.to_owned()));
        Ok(Self {
            pieces,
            escape_values,
        })
    }

    pub(super) fn render(&self, columns: &[Axis], values: &[String]) -> Result<String, Error> {
        let mut output = String::new();
        for piece in &self.pieces {
            match piece {
                Piece::Text(text) => output.push_str(text),
                Piece::Column(i) => {
                    let value = columns[*i].values.location(&values[*i])?;
                    if self.escape_values {
                        output.push_str(&escape(&value));
                    } else {
                        output.push_str(&value);
                    }
                }
            }
        }
        Ok(output)
    }
}
