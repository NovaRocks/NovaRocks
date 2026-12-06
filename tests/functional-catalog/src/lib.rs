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

// Design: ADR-0300 (docs/adr/ADR-0300-declare-functional-test-membership-at-native-owners.md)
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Feature {
    pub id: String,
    pub description: String,
    pub boundary: Option<String>,
}

#[derive(Debug)]
pub struct Catalog(BTreeMap<String, Feature>);

impl Catalog {
    fn parse(input: &str) -> Result<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            feature: Vec<Feature>,
        }

        let document: Document = toml::from_str(input)?;
        let mut features = BTreeMap::new();
        for feature in document.feature {
            let id = &feature.id;
            ensure!(valid_id(id), "invalid feature ID {id:?}");
            ensure!(
                !feature.description.trim().is_empty()
                    && !feature.description.contains(['\r', '\n']),
                "feature {id} requires a single-line description"
            );
            ensure!(!features.contains_key(id), "duplicate feature ID {id}");
            features.insert(id.clone(), feature);
        }
        Ok(Self(features))
    }

    pub fn get(&self, id: &str) -> Option<&Feature> {
        self.0.get(id)
    }

    pub fn features(&self) -> impl Iterator<Item = &Feature> {
        self.0.values()
    }

    pub fn member_violations<'a>(
        &self,
        primary: Option<&'a str>,
        secondary: impl IntoIterator<Item = &'a str>,
    ) -> Vec<String> {
        let mut violations = Vec::new();
        let primary = primary.filter(|id| !id.is_empty());
        if primary.is_none() {
            violations.push("missing primary feature".into());
        }
        let mut seen = BTreeSet::new();
        for id in primary.into_iter().chain(secondary) {
            if self.get(id).is_none() {
                violations.push(format!("unknown feature {id:?}"));
            }
            if !seen.insert(id) {
                violations.push(format!("duplicate feature {id:?}"));
            }
        }
        violations
    }
}

fn valid_id(id: &str) -> bool {
    id.split('.').all(|segment| {
        let mut bytes = segment.bytes();
        bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
            && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    })
}

pub fn catalog() -> &'static Catalog {
    static CATALOG: OnceLock<Catalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        Catalog::parse(include_str!("../catalog.toml")).expect("invalid functional catalog")
    })
}

#[derive(Debug, Serialize)]
pub struct Selection {
    pub features: Vec<String>,
    pub explicit_members: Vec<String>,
    pub members: Vec<SelectedMember>,
    pub paused: Vec<PausedMember>,
    pub empty: Vec<EmptyFeature>,
}

#[derive(Debug, Serialize)]
pub struct SelectedMember {
    pub id: String,
    pub reasons: Vec<MatchReason>,
    pub explicit: bool,
}

#[derive(Debug, Serialize)]
pub struct MatchReason {
    pub feature: String,
    pub role: MatchRole,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MatchRole {
    Primary,
    Secondary,
}

#[derive(Debug, Serialize)]
pub struct PausedMember {
    pub id: String,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct EmptyFeature {
    pub feature: String,
    pub reason: &'static str,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InputKind {
    Member,
    Container,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnedInput {
    pub path: String,
    pub kind: InputKind,
}

impl Selection {
    pub fn expand<'a>(
        requested: &[String],
        explicit_members: &[String],
        members: impl IntoIterator<Item = Member<'a>>,
    ) -> Result<Self> {
        let requested = requested
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        for &id in &requested {
            ensure!(
                catalog().get(id).is_some(),
                "unknown requested feature {id:?}"
            );
        }
        let explicit_members = explicit_members
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        let mut selection = Self {
            features: requested.iter().map(|id| (*id).to_owned()).collect(),
            explicit_members: explicit_members.iter().map(|id| (*id).to_owned()).collect(),
            members: Vec::new(),
            paused: Vec::new(),
            empty: Vec::new(),
        };
        let mut matched = BTreeSet::new();
        let mut runnable = BTreeSet::new();
        let mut seen = BTreeSet::new();
        for member in members {
            ensure!(
                seen.insert(member.id.clone()),
                "duplicate declared member {:?}",
                member.id
            );
            let explicit = explicit_members.contains(member.id.as_str());
            let reasons: Vec<_> = std::iter::once((member.primary, MatchRole::Primary))
                .chain(
                    member
                        .secondary
                        .into_iter()
                        .map(|id| (id, MatchRole::Secondary)),
                )
                .filter(|(id, _)| requested.contains(id))
                .map(|(id, role)| {
                    matched.insert(id);
                    if member.paused_reason.is_none() {
                        runnable.insert(id);
                    }
                    MatchReason {
                        feature: id.to_owned(),
                        role,
                    }
                })
                .collect();
            if reasons.is_empty() && !explicit {
                continue;
            }
            if let Some(reason) = member.paused_reason {
                selection.paused.push(PausedMember {
                    id: member.id.clone(),
                    reason: reason.to_owned(),
                });
            }
            selection.members.push(SelectedMember {
                id: member.id,
                reasons,
                explicit,
            });
        }
        for id in explicit_members {
            ensure!(seen.contains(id), "unknown requested member {id:?}");
        }
        selection.empty = requested
            .difference(&runnable)
            .map(|id| EmptyFeature {
                feature: (*id).to_owned(),
                reason: if matched.contains(id) {
                    "all members paused"
                } else {
                    "no members on this side"
                },
            })
            .collect();
        Ok(selection)
    }
}

pub struct Member<'a> {
    pub id: String,
    pub primary: &'a str,
    pub secondary: Vec<&'a str>,
    pub paused_reason: Option<&'a str>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_catalog_and_lists_by_id() {
        let parsed = Catalog::parse(
            "[[feature]]\nid = 'limit'\ndescription = 'Row limits'\n\
             [[feature]]\nid = 'exchange.gather'\ndescription = 'Gather delivery'",
        )
        .unwrap();
        assert!(parsed.get("exchange").is_none());
        assert_eq!(
            parsed
                .features()
                .map(|feature| feature.id.as_str())
                .collect::<Vec<_>>(),
            ["exchange.gather", "limit"]
        );
    }

    #[test]
    fn rejects_duplicates_invalid_ids_and_invalid_descriptions() {
        let valid = "[[feature]]\nid = 'limit'\ndescription = 'Row limits'\n";
        assert!(Catalog::parse(&format!("{valid}{valid}")).is_err());
        for id in [
            "",
            "Limit",
            "1limit",
            "limit_more",
            "limit..offset",
            "limit.1more",
        ] {
            assert!(
                Catalog::parse(&format!("[[feature]]\nid = '{id}'\ndescription = 'Rows'")).is_err()
            );
        }
        for description in ["", "  ", "line 1\\nline 2"] {
            assert!(
                Catalog::parse(&format!(
                    "[[feature]]\nid = 'limit'\ndescription = \"{description}\""
                ))
                .is_err()
            );
        }
    }

    #[test]
    fn selects_the_union_and_retains_separate_reasons() {
        let members = [
            Member {
                id: "sql-case:a/both".into(),
                primary: "limit",
                secondary: vec!["exchange.gather"],
                paused_reason: None,
            },
            Member {
                id: "sql-case:b/both".into(),
                primary: "limit",
                secondary: vec![],
                paused_reason: Some("input unavailable"),
            },
            Member {
                id: "sql-case:b/exact".into(),
                primary: "query.recovery",
                secondary: vec![],
                paused_reason: None,
            },
        ];
        let result = Selection::expand(
            &[
                "limit".into(),
                "exchange.gather".into(),
                "trino.interop".into(),
            ],
            &[
                "sql-case:a/both".into(),
                "sql-case:b/exact".into(),
                "sql-case:b/exact".into(),
            ],
            members,
        )
        .unwrap();
        assert_eq!(
            result
                .members
                .iter()
                .map(|member| (
                    member.id.as_str(),
                    member.explicit,
                    member
                        .reasons
                        .iter()
                        .map(|reason| (reason.feature.as_str(), reason.role))
                        .collect::<Vec<_>>(),
                ))
                .collect::<Vec<_>>(),
            [
                (
                    "sql-case:a/both",
                    true,
                    vec![
                        ("limit", MatchRole::Primary),
                        ("exchange.gather", MatchRole::Secondary)
                    ]
                ),
                (
                    "sql-case:b/both",
                    false,
                    vec![("limit", MatchRole::Primary)]
                ),
                ("sql-case:b/exact", true, vec![]),
            ]
        );
        assert_eq!(result.paused.len(), 1);
        assert_eq!(result.paused[0].id, "sql-case:b/both");
        assert_eq!(result.paused[0].reason, "input unavailable");
        assert_eq!(result.empty.len(), 1);
        assert_eq!(result.empty[0].feature, "trino.interop");
        assert_eq!(result.empty[0].reason, "no members on this side");
        assert_eq!(
            result.explicit_members,
            ["sql-case:a/both", "sql-case:b/exact"]
        );
    }

    #[test]
    fn rejects_unknown_selectors() {
        assert!(
            Selection::expand(&["unknown".into()], &[], [])
                .unwrap_err()
                .to_string()
                .contains("unknown requested feature")
        );
        assert!(
            Selection::expand(&[], &["sql-case:missing/case".into()], [])
                .unwrap_err()
                .to_string()
                .contains("unknown requested member")
        );
    }
}
