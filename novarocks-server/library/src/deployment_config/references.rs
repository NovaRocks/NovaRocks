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

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    ops::Range,
};

pub(super) struct EnvNamespaces(BTreeSet<String>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct NamespaceError {
    pub(super) kind: NamespaceErrorKind,
    pub(super) line: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NamespaceErrorKind {
    InvalidToml,
    InvalidDeclaration,
    InvalidNamespace,
    DuplicateNamespace,
    UnsupportedConnector,
}

impl EnvNamespaces {
    pub(super) fn parse(input: Option<&[u8]>) -> Result<Self, NamespaceError> {
        let Some(input) = input else {
            return Ok(Self(BTreeSet::from(["env".to_owned()])));
        };
        let text = std::str::from_utf8(input).map_err(|error| NamespaceError {
            kind: NamespaceErrorKind::InvalidToml,
            line: line_at(input, error.valid_up_to()),
        })?;
        // Keep TOML errors local: their diagnostic source may contain an input literal.
        let declarations: BTreeMap<String, toml::Spanned<toml::Value>> = toml::from_str(text)
            .map_err(|error| NamespaceError {
                kind: NamespaceErrorKind::InvalidToml,
                line: line_at(input, error.span().map_or(0, |span| span.start)),
            })?;
        let mut declarations: Vec<_> = declarations.into_iter().collect();
        declarations.sort_unstable_by_key(|(_, declaration)| declaration.span().start);
        let mut namespaces = BTreeSet::new();
        for (name, declaration) in declarations {
            let at_declaration = |kind| NamespaceError {
                kind,
                line: line_at(input, declaration.span().start),
            };
            if namespace_length(&name) != Some(name.len()) {
                return Err(at_declaration(NamespaceErrorKind::InvalidNamespace));
            }
            if !namespaces.insert(name.to_ascii_lowercase()) {
                return Err(at_declaration(NamespaceErrorKind::DuplicateNamespace));
            }
            validate_connector(declaration.get_ref()).map_err(at_declaration)?;
        }
        Ok(Self(namespaces))
    }

    pub(super) fn identity_for_binding(&self, binding: &str) -> Option<WholeReferenceIdentity> {
        let (namespace, key) = binding.split_once(':')?;
        let namespace = namespace.to_ascii_lowercase();
        if !self.0.contains(&namespace) || key.is_empty() {
            return None;
        }
        Some(WholeReferenceIdentity {
            namespace,
            key: key.to_owned(),
        })
    }
}

fn line_at(input: &[u8], offset: usize) -> usize {
    input[..offset]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count()
        + 1
}

fn validate_connector(declaration: &toml::Value) -> Result<(), NamespaceErrorKind> {
    let invalid = NamespaceErrorKind::InvalidDeclaration;
    let table = declaration.as_table().ok_or(invalid)?;
    // TOML's dotted key is a nested table. A quoted dotted key is a single key.
    let (connector, connector_keys) = if let Some(connector) = table.get("secrets-connector.name") {
        (connector, 1)
    } else {
        let connector = table
            .get("secrets-connector")
            .and_then(toml::Value::as_table)
            .ok_or(invalid)?;
        (connector.get("name").ok_or(invalid)?, connector.len())
    };
    let name = connector
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or(invalid)?;
    if name != "env" {
        return Err(NamespaceErrorKind::UnsupportedConnector);
    }
    if table.len() != 1 || connector_keys != 1 {
        return Err(invalid);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReferenceShape {
    Literal,
    Whole,
    Mixed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ResolveError {
    UndeclaredNamespace,
    MissingEnvironment,
    NonUtf8Environment,
}

/// Equality evidence for a whole reference as written in the role file.
#[derive(Clone, Eq, PartialEq)]
pub struct WholeReferenceIdentity {
    namespace: String,
    key: String,
}

impl std::fmt::Debug for WholeReferenceIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("WholeReferenceIdentity(REDACTED)")
    }
}

struct MatchedReference<'a> {
    span: Range<usize>,
    namespace: &'a str,
    key: &'a str,
}

pub(super) enum ReferenceSegment<'a> {
    Literal(&'a str),
    Reference { namespace: &'a str, key: &'a str },
}

/// The value and every matched name are private, including when resolution fails.
pub(super) struct References<'a> {
    value: &'a str,
    matches: Vec<MatchedReference<'a>>,
}

impl<'a> References<'a> {
    pub(super) fn scan(value: &'a str) -> Self {
        let mut matches = Vec::new();
        let mut used_through = 0;
        for (start, _) in value.match_indices("${") {
            if start < used_through {
                continue;
            }
            let candidate = &value[start + 2..];
            let Some(boundary) = namespace_length(candidate) else {
                continue;
            };
            let Some(key_with_end) = candidate[boundary..].strip_prefix(':') else {
                continue;
            };
            let Some(end) = key_with_end.find('}') else {
                // No subsequent candidate can close either.
                break;
            };
            if end == 0 {
                continue;
            }
            used_through = start + 2 + boundary + 1 + end + 1;
            matches.push(MatchedReference {
                span: start..used_through,
                namespace: &candidate[..boundary],
                key: &key_with_end[..end],
            });
        }
        Self { value, matches }
    }

    pub(super) fn shape(&self) -> ReferenceShape {
        match self.matches.as_slice() {
            [] => ReferenceShape::Literal,
            [reference] if reference.span == (0..self.value.len()) => ReferenceShape::Whole,
            _ => ReferenceShape::Mixed,
        }
    }

    pub(super) fn whole_identity(&self) -> Option<WholeReferenceIdentity> {
        match self.matches.as_slice() {
            [reference] if reference.span == (0..self.value.len()) => {
                Some(WholeReferenceIdentity {
                    namespace: reference.namespace.to_ascii_lowercase(),
                    key: reference.key.to_owned(),
                })
            }
            _ => None,
        }
    }

    /// Reuse the exact spans consumed by resolution when encoding the declaration.
    pub(super) fn segments(&self) -> impl Iterator<Item = ReferenceSegment<'a>> + '_ {
        let mut copied_through = 0;
        let trailing_start = self
            .matches
            .last()
            .map_or(0, |reference| reference.span.end);
        self.matches
            .iter()
            .flat_map(move |reference| {
                let literal = &self.value[copied_through..reference.span.start];
                copied_through = reference.span.end;
                [
                    (!literal.is_empty()).then_some(ReferenceSegment::Literal(literal)),
                    Some(ReferenceSegment::Reference {
                        namespace: reference.namespace,
                        key: reference.key,
                    }),
                ]
                .into_iter()
                .flatten()
            })
            .chain(
                (trailing_start < self.value.len())
                    .then(|| ReferenceSegment::Literal(&self.value[trailing_start..])),
            )
    }

    pub(super) fn resolve(
        &self,
        namespaces: &EnvNamespaces,
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Cow<'a, str>, ResolveError> {
        self.resolve_with_substitutions(namespaces, lookup, |_| {})
    }

    pub(super) fn resolve_with_substitutions(
        &self,
        namespaces: &EnvNamespaces,
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
        mut record: impl FnMut(Range<usize>),
    ) -> Result<Cow<'a, str>, ResolveError> {
        if self.matches.is_empty() {
            return Ok(Cow::Borrowed(self.value));
        }
        let mut resolved = String::new();
        for segment in self.segments() {
            match segment {
                ReferenceSegment::Literal(text) => resolved.push_str(text),
                ReferenceSegment::Reference { namespace, key } => {
                    if !namespaces.0.contains(&namespace.to_ascii_lowercase()) {
                        return Err(ResolveError::UndeclaredNamespace);
                    }
                    let replacement = lookup(key).ok_or(ResolveError::MissingEnvironment)?;
                    let start = resolved.len();
                    resolved.push_str(
                        replacement
                            .to_str()
                            .ok_or(ResolveError::NonUtf8Environment)?,
                    );
                    record(start..resolved.len());
                }
            }
        }
        Ok(Cow::Owned(resolved))
    }
}

fn namespace_length(input: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    bytes.first()?.is_ascii_alphabetic().then(|| {
        bytes
            .iter()
            .take_while(|&&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            .count()
    })
}

#[cfg(test)]
mod tests;
