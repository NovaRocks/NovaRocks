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

//! Typed local settings. Only the deployment layer sees unresolved references.
mod pushdown;
pub use pushdown::{MAX_SIZE, Pushdown, RATIO, STRATEGIES};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use novarocks_config_declaration::{
    CatalogDeclarationSet, CatalogPropertyDeclaration, Component, DefaultPolicy, Policy,
    ValueSyntax,
};
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorValue, CredentialNames, LoginOverride,
};
use rustls::pki_types::{CertificateDer, pem::PemObject};

use crate::{Endpoint, SecretValue, SessionOffset, Tls};

const OWNER: Component = Component {
    name: env!("CARGO_PKG_NAME"),
    issue: None,
};
const fn property(
    key: &'static str,
    default: DefaultPolicy,
    sensitive: bool,
    description: &'static str,
) -> CatalogPropertyDeclaration {
    CatalogPropertyDeclaration {
        key,
        catalog_kinds: &["mysql"],
        policy: Policy::Supported(ValueSyntax::Text),
        default,
        sensitive,
        owner: OWNER,
        recovery: None,
        description,
    }
}
use DefaultPolicy::{Required, Trino, Unavailable};
pub const DECLARATIONS: CatalogDeclarationSet = CatalogDeclarationSet {
    connector: crate::CONNECTOR_NAME,
    owner: OWNER,
    properties: &[
        property(
            "insert.non-transactional-insert.enabled",
            Trino("false"),
            false,
            "Write INSERT batches directly to the target",
        ),
        property(
            "merge.non-transactional-merge.enabled",
            Trino("false"),
            false,
            "Allow non-transactional primary-key mutations",
        ),
        property(
            "write.batch-size",
            Trino("1000"),
            false,
            "Maximum number of rows in a write batch",
        ),
        property(
            "write.parallelism",
            Trino("8"),
            false,
            "Maximum number of parallel write tasks",
        ),
        property(
            "complex-expression-pushdown.enabled",
            Trino("true"),
            false,
            "Allow complex predicate pushdown",
        ),
        property(
            "aggregation-pushdown.enabled",
            Trino("true"),
            false,
            "Allow full aggregation pushdown",
        ),
        property(
            "topn-pushdown.enabled",
            Trino("true"),
            false,
            "Allow TopN pushdown",
        ),
        property(
            "join-pushdown.enabled",
            Trino("true"),
            false,
            "Allow joins in this catalog",
        ),
        property(
            "join-pushdown.strategy",
            Trino("AUTOMATIC"),
            false,
            "Choose cost-based or eager join pushdown",
        ),
        property(
            MAX_SIZE,
            Unavailable,
            false,
            "Maximum automatic join input size",
        ),
        property(
            RATIO,
            Trino("1.25"),
            false,
            "Exclusive automatic join size ratio",
        ),
        property(
            "domain-compaction-threshold",
            Trino("256"),
            false,
            "Compact larger value sets",
        ),
        property(
            "statistics.enabled",
            Trino("true"),
            false,
            "Read current table estimates",
        ),
        property(
            "dynamic-filtering.enabled",
            Trino("true"),
            false,
            "Apply dynamic filters to reads",
        ),
        property(
            "dynamic-filtering.wait-timeout",
            Trino("20s"),
            false,
            "Wait for the first dynamic filter",
        ),
        property(
            "connection-url",
            Required,
            true,
            "Single MySQL instance URL",
        ),
        property("connection-user", Unavailable, true, "Static MySQL login"),
        property(
            "connection-password",
            Unavailable,
            true,
            "Static MySQL password",
        ),
        property(
            "user-credential-name",
            Unavailable,
            false,
            "Extra credential key for the MySQL login",
        ),
        property(
            "password-credential-name",
            Unavailable,
            false,
            "Extra credential key for the MySQL password",
        ),
        property(
            "credential-provider.type",
            Trino("INLINE"),
            false,
            "Role-local credential source",
        ),
        property(
            "connection-credential-file",
            Unavailable,
            true,
            "Role-local credential properties",
        ),
        property(
            "mysql.connection-timeout",
            Trino("10s"),
            false,
            "Connection establishment timeout",
        ),
        property(
            "mysql.auto-reconnect",
            DefaultPolicy::Fixed("false"),
            false,
            "No automatic retry",
        ),
        property(
            "mysql.jdbc.use-information-schema",
            Trino("true"),
            false,
            "Read information schema",
        ),
        property(
            "decimal-mapping",
            Trino("MAP_TO_NUMBER"),
            false,
            "Oversized decimal mapping",
        ),
        property(
            "decimal-default-scale",
            Trino("0"),
            false,
            "Scale for oversized decimals",
        ),
        property(
            "decimal-rounding-mode",
            Trino("UNNECESSARY"),
            false,
            "Decimal rounding",
        ),
        property(
            "unsupported-type-handling",
            Trino("IGNORE"),
            false,
            "Unsupported column policy",
        ),
        property(
            "jdbc-types-mapped-to-varchar",
            Trino(""),
            false,
            "Read specific types as text",
        ),
        property(
            "metadata.cache-ttl",
            Trino("0s"),
            false,
            "Table definition lifetime",
        ),
        property(
            "metadata.schemas.cache-ttl",
            DefaultPolicy::DerivedByOwner("metadata.cache-ttl"),
            false,
            "Database list lifetime",
        ),
        property(
            "metadata.tables.cache-ttl",
            DefaultPolicy::DerivedByOwner("metadata.cache-ttl"),
            false,
            "Table list lifetime",
        ),
        property(
            "metadata.cache-missing",
            Trino("false"),
            false,
            "Remember confirmed negative lookups",
        ),
        property(
            "metadata.cache-maximum-size",
            Trino("10000"),
            false,
            "Maximum metadata entries",
        ),
        property(
            "case-insensitive-name-matching",
            Trino("false"),
            false,
            "Resolve mixed-case names",
        ),
        property(
            "case-insensitive-name-matching.cache-ttl",
            Trino("1m"),
            false,
            "Identifier cache lifetime",
        ),
        property(
            "case-insensitive-name-matching.config-file",
            Unavailable,
            true,
            "Identifier mapping rules",
        ),
        property(
            "case-insensitive-name-matching.config-file.refresh-period",
            Unavailable,
            false,
            "Identifier mapping refresh period",
        ),
        property(
            "query.comment-format",
            Unavailable,
            false,
            "Remote query comment template",
        ),
    ],
};

pub const DECIMALS: &[&str] = &["MAP_TO_NUMBER", "STRICT", "ALLOW_OVERFLOW"];
pub const ROUNDING: &[&str] = &[
    "UNNECESSARY",
    "HALF_UP",
    "HALF_DOWN",
    "HALF_EVEN",
    "UP",
    "DOWN",
    "CEILING",
    "FLOOR",
];
pub const UNSUPPORTED: &[&str] = &["IGNORE", "CONVERT_TO_VARCHAR"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypeOptions {
    pub decimals: &'static str,
    pub scale: u8,
    pub rounding: &'static str,
    pub unsupported: &'static str,
}
pub fn enum_value(options: &'static [&'static str], value: &str) -> Option<&'static str> {
    options
        .iter()
        .copied()
        .find(|s| s.eq_ignore_ascii_case(value))
}

#[derive(Clone, Copy)]
pub struct CachePolicy {
    pub definitions: Duration,
    pub schemas: Duration,
    pub tables: Duration,
    pub missing: bool,
    pub capacity: usize,
}
#[derive(Clone)]
pub struct Config {
    pub credential_names: CredentialNames,
    endpoint: Endpoint,
    local_offset: bool,
    pub timeout: Duration,
    pub zero_to_null: bool,
    pub types: TypeOptions,
    pub pushdown: Pushdown,
    pub(crate) non_transactional_insert: bool,
    pub(crate) non_transactional_merge: bool,
    pub batch_size: i32,
    pub parallelism: i32,
    pub forced: BTreeSet<String>,
    pub cache: CachePolicy,
    pub case_insensitive: bool,
    pub names_ttl: Duration,
    pub rules: Arc<crate::names::Rules>,
    comment: Option<Comment>,
}

fn write_switch(
    session: Option<&ConnectorSession>,
    name: &str,
    default: bool,
) -> Result<bool, ConnectorError> {
    match session.and_then(|session| session.property(name)) {
        Some(ConnectorValue::Boolean(value)) => Ok(*value),
        None => Ok(default),
        Some(_) => Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!("Expected a boolean for {name}"),
        )),
    }
}

struct Properties<'a>(&'a BTreeMap<String, String>);
impl<'a> Properties<'a> {
    fn value(&self, key: &str, default: &'a str) -> &'a str {
        self.0.get(key).map_or(default, String::as_str)
    }
    fn boolean(&self, key: &str, default: bool) -> Result<bool> {
        self.0.get(key).map_or(Ok(default), |s| {
            s.to_ascii_lowercase()
                .parse()
                .with_context(|| format!("Invalid boolean for {key}"))
        })
    }
    fn duration(&self, key: &str, default: Duration) -> Result<Duration> {
        let Some(text) = self.0.get(key) else {
            return Ok(default);
        };
        let value = novarocks_config_value::parse_duration(text)
            .map_err(|_| anyhow::anyhow!("Invalid duration for {key}"))?;
        Duration::try_from_secs_f64(value.millis() / 1000.)
            .with_context(|| format!("Invalid duration for {key}"))
    }
    fn choice(&self, key: &str, options: &'static [&'static str]) -> Result<&'static str> {
        enum_value(options, self.value(key, options[0]))
            .with_context(|| format!("Invalid value for {key}"))
    }
}

impl Config {
    /// The role reads FILE credentials with the same properties parser as INLINE.
    pub fn parse(
        values: &BTreeMap<String, String>,
        credential_file: impl FnOnce(&str) -> Result<(String, SecretValue)>,
    ) -> Result<Self> {
        for key in values.keys() {
            ensure!(
                DECLARATIONS.properties.iter().any(|p| p.key == key),
                "Unknown MySQL property {key}"
            );
        }
        let p = Properties(values);
        ensure!(
            !p.boolean("mysql.auto-reconnect", false)?,
            "mysql.auto-reconnect=true is unsupported"
        );
        ensure!(
            p.boolean("mysql.jdbc.use-information-schema", true)?,
            "mysql.jdbc.use-information-schema=false is unsupported"
        );
        let (user, password) = match p
            .value("credential-provider.type", "INLINE")
            .to_ascii_uppercase()
            .as_str()
        {
            "INLINE" => {
                ensure!(
                    !values.contains_key("connection-credential-file"),
                    "INLINE conflicts with connection-credential-file"
                );
                (
                    values
                        .get("connection-user")
                        .context("Missing connection-user")?
                        .clone(),
                    SecretValue::new(
                        values
                            .get("connection-password")
                            .context("Missing connection-password")?
                            .clone(),
                    ),
                )
            }
            "FILE" => {
                ensure!(
                    !values.contains_key("connection-user")
                        && !values.contains_key("connection-password"),
                    "FILE conflicts with inline credentials"
                );
                credential_file(
                    values
                        .get("connection-credential-file")
                        .context("Missing connection-credential-file")?,
                )?
            }
            _ => bail!("Unsupported credential-provider.type"),
        };
        ensure!(!user.is_empty(), "Empty connection-user");
        let (endpoint, local_offset, zero_to_null) =
            parse_url(p.value("connection-url", ""), user, password)?;
        let ttl = p.duration("metadata.cache-ttl", Duration::ZERO)?;
        for k in [
            "metadata.schemas.cache-ttl",
            "metadata.tables.cache-ttl",
            "metadata.cache-maximum-size",
        ] {
            ensure!(
                !ttl.is_zero() || !values.contains_key(k),
                "{k} requires nonzero metadata.cache-ttl"
            );
        }
        let capacity = p
            .value("metadata.cache-maximum-size", "10000")
            .parse()
            .context("Invalid metadata.cache-maximum-size")?;
        ensure!(capacity > 0, "metadata.cache-maximum-size must be positive");
        let scale = p
            .value("decimal-default-scale", "0")
            .parse()
            .context("Invalid decimal-default-scale")?;
        ensure!(scale <= 38, "decimal-default-scale must be in 0..=38");
        let case_insensitive = p.boolean("case-insensitive-name-matching", false)?;
        let rules_path = values
            .get("case-insensitive-name-matching.config-file")
            .map(PathBuf::from);
        let period = "case-insensitive-name-matching.config-file.refresh-period";
        ensure!(
            case_insensitive || rules_path.is_none(),
            "Mapping file requires case-insensitive-name-matching"
        );
        ensure!(
            rules_path.is_some() || !values.contains_key(period),
            "Mapping refresh requires a mapping file"
        );
        let refresh = p.duration(period, Duration::ZERO)?;
        ensure!(
            !values.contains_key(period) || !refresh.is_zero(),
            "Mapping refresh period must be positive"
        );
        let batch_size = p
            .value("write.batch-size", "1000")
            .parse()
            .context("Invalid write.batch-size")?;
        ensure!(
            (1..=10_000_000).contains(&batch_size),
            "write.batch-size must be in 1..=10000000"
        );
        let parallelism = p
            .value("write.parallelism", "8")
            .parse()
            .context("Invalid write.parallelism")?;
        ensure!(
            (1..=128).contains(&parallelism),
            "write.parallelism must be in 1..=128"
        );
        let timeout = p.duration("mysql.connection-timeout", Duration::from_secs(10))?;
        Ok(Self {
            credential_names: CredentialNames {
                user: values.get("user-credential-name").cloned(),
                password: values.get("password-credential-name").cloned(),
            },
            endpoint,
            local_offset,
            timeout,
            zero_to_null,
            non_transactional_insert: p
                .boolean("insert.non-transactional-insert.enabled", false)?,
            non_transactional_merge: p.boolean("merge.non-transactional-merge.enabled", false)?,
            batch_size,
            parallelism,
            pushdown: Pushdown::parse(&p)?,
            types: TypeOptions {
                decimals: p.choice("decimal-mapping", DECIMALS)?,
                scale,
                rounding: p.choice("decimal-rounding-mode", ROUNDING)?,
                unsupported: p.choice("unsupported-type-handling", UNSUPPORTED)?,
            },
            forced: p
                .value("jdbc-types-mapped-to-varchar", "")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_ascii_lowercase)
                .collect(),
            cache: CachePolicy {
                definitions: ttl,
                schemas: p.duration("metadata.schemas.cache-ttl", ttl)?,
                tables: p.duration("metadata.tables.cache-ttl", ttl)?,
                missing: p.boolean("metadata.cache-missing", false)?,
                capacity,
            },
            case_insensitive,
            names_ttl: p.duration(
                "case-insensitive-name-matching.cache-ttl",
                Duration::from_secs(60),
            )?,
            rules: Arc::new(crate::names::Rules::open(rules_path, refresh)?),
            comment: values
                .get("query.comment-format")
                .filter(|v| !v.trim().is_empty())
                .map(|s| Comment::parse(s))
                .transpose()?,
        })
    }
    pub(crate) fn non_transactional_insert(
        &self,
        session: Option<&ConnectorSession>,
    ) -> Result<bool, ConnectorError> {
        write_switch(
            session,
            "non_transactional_insert",
            self.non_transactional_insert,
        )
    }
    pub(crate) fn non_transactional_merge(
        &self,
        session: Option<&ConnectorSession>,
    ) -> Result<bool, ConnectorError> {
        write_switch(
            session,
            "non_transactional_merge",
            self.non_transactional_merge,
        )
    }

    pub fn endpoint(&self) -> Result<Endpoint> {
        self.endpoint_for(None)
    }

    /// Missing fields keep this role's credentials. Even an empty supplied
    /// field must reach the server unchanged, with no retry as the local user.
    pub(crate) fn endpoint_for(&self, login: Option<&LoginOverride>) -> Result<Endpoint> {
        let mut endpoint = self.endpoint.clone();
        if let Some(login) = login {
            if let Some(user) = &login.user {
                ensure!(
                    self.credential_names.user.is_some(),
                    "Unexpected MySQL login override"
                );
                endpoint.user = user.to_string();
            }
            if let Some(password) = &login.password {
                ensure!(
                    self.credential_names.password.is_some(),
                    "Unexpected MySQL password override"
                );
                endpoint.password = SecretValue::new(password.as_ref());
            }
        }
        if self.local_offset {
            let seconds = chrono::Local::now().offset().local_minus_utc();
            ensure!(
                seconds % 60 == 0,
                "MySQL requires an offset in whole minutes"
            );
            endpoint.offset = SessionOffset((seconds / 60).try_into()?);
        }
        Ok(endpoint)
    }
    pub(crate) async fn open_read(
        &self,
        login: Option<&LoginOverride>,
    ) -> Result<(crate::Read, SessionOffset), novarocks_connector_types::ConnectorError> {
        use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
        let endpoint = self
            .endpoint_for(login)
            .map_err(|e| Error::new(Kind::InvalidRequest, e.to_string()))?;
        let read = if self.timeout.is_zero() {
            endpoint.read().await
        } else {
            tokio::time::timeout(self.timeout, endpoint.read())
                .await
                .map_err(|_| Error::new(Kind::DeadlineExceeded, "MySQL connection timed out"))?
        }
        .map_err(crate::metadata::remote)?;
        Ok((read, endpoint.offset))
    }

    pub fn annotate(&self, sql: &str, session: Option<&ConnectorSession>) -> Result<String> {
        match &self.comment {
            None => Ok(sql.to_owned()),
            Some(c) => c.render(
                sql,
                session.context("Missing original query for MySQL comment")?,
            ),
        }
    }
}

fn parse_url(raw: &str, user: String, password: SecretValue) -> Result<(Endpoint, bool, bool)> {
    let address = raw
        .strip_prefix("jdbc:mysql://")
        .context("Invalid connection-url scheme")?;
    let (authority, query) = address.split_once('?').unwrap_or((address, ""));
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    ensure!(
        !authority.is_empty()
            && !authority.contains(['/', ',', '@', '#', '%', '\\'])
            && !authority.ends_with(':')
            && !raw.contains('#')
            && !raw.chars().any(char::is_whitespace),
        "Invalid MySQL host or database in connection-url"
    );
    let url = url::Url::parse(&format!("mysql://{authority}"))
        .map_err(|_| anyhow::anyhow!("Invalid connection-url"))?;
    let host = url
        .host_str()
        .context("Missing MySQL host")?
        .trim_matches(['[', ']'])
        .to_owned();
    let port = url.port().unwrap_or(3306);
    ensure!(port != 0, "Invalid connection-url port");
    let mut options = BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        ensure!(
            options
                .insert(key.to_ascii_lowercase(), value.into_owned())
                .is_none(),
            "Duplicate connection-url parameter"
        );
    }
    let tz = options
        .remove("connectiontimezone")
        .unwrap_or_else(|| "LOCAL".into());
    let local = tz.eq_ignore_ascii_case("LOCAL");
    let offset = if local || tz.eq_ignore_ascii_case("UTC") {
        0
    } else {
        ensure!(
            tz.len() == 6
                && tz.is_ascii()
                && matches!(tz.as_bytes()[0], b'+' | b'-')
                && tz.as_bytes()[3] == b':',
            "Unsupported MySQL connectionTimeZone"
        );
        let hours = tz[1..3].parse::<u16>().context("Invalid MySQL time zone")?;
        let minutes = tz[4..].parse::<u16>().context("Invalid MySQL time zone")?;
        ensure!(hours <= 14 && minutes < 60, "Invalid MySQL time zone");
        let total = (hours * 60 + minutes) as i16 * if tz.starts_with('-') { -1 } else { 1 };
        ensure!(
            (-839..=840).contains(&total),
            "MySQL offset outside -13:59..+14:00"
        );
        total
    };
    let zero_to_null = match options
        .remove("zerodatetimebehavior")
        .unwrap_or_else(|| "EXCEPTION".into())
        .to_ascii_uppercase()
        .as_str()
    {
        "EXCEPTION" => false,
        "CONVERTTONULL" | "CONVERT_TO_NULL" => true,
        _ => bail!("Unsupported zeroDateTimeBehavior"),
    };
    let mode = options
        .remove("sslmode")
        .unwrap_or_else(|| "REQUIRED".into())
        .to_ascii_uppercase();
    let retrieval = options.remove("allowpublickeyretrieval");
    let tls = match mode.as_str() {
        "DISABLED" => {
            ensure!(
                retrieval
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("true")),
                "Unencrypted MySQL authentication requires explicit allowPublicKeyRetrieval=true"
            );
            Tls::Disabled
        }
        "REQUIRED" => Tls::Required,
        "VERIFY_CA" | "VERIFY_IDENTITY" => {
            let path = options
                .remove("trustcertificatekeystoreurl")
                .context("Missing trustCertificateKeyStoreUrl")?;
            let path = url::Url::parse(&path)
                .ok()
                .and_then(|u| u.to_file_path().ok())
                .context("Expected a file URL for MySQL certificate trust")?;
            ensure!(
                options
                    .remove("trustcertificatekeystoretype")
                    .is_some_and(|t| t.eq_ignore_ascii_case("PEM")),
                "Only PEM certificate trust is supported"
            );
            let ca_pem = std::fs::read(path).context("Cannot read MySQL trust certificate")?;
            let mut store = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_slice_iter(&ca_pem) {
                store
                    .add(cert.context("Malformed MySQL trust certificate")?)
                    .context("Invalid MySQL trust certificate")?;
            }
            ensure!(!store.is_empty(), "Missing MySQL trust certificate");
            if mode == "VERIFY_CA" {
                Tls::VerifyCa { ca_pem }
            } else {
                Tls::VerifyIdentity { ca_pem }
            }
        }
        _ => bail!("Unsupported MySQL sslMode"),
    };
    ensure!(
        retrieval.is_none() || mode == "DISABLED",
        "Unexpected allowPublicKeyRetrieval for TLS"
    );
    ensure!(options.is_empty(), "Unsupported connection-url parameter");
    Ok((
        Endpoint {
            host,
            port,
            user,
            password,
            tls,
            offset: SessionOffset(offset),
        },
        local,
        zero_to_null,
    ))
}

#[derive(Clone)]
struct Comment(Vec<String>);
impl Comment {
    fn parse(text: &str) -> Result<Self> {
        let mut segments = Vec::new();
        let mut input = text;
        while !input.is_empty() {
            let n = if input.starts_with('$') {
                ["$QUERY_ID", "$SOURCE", "$USER", "$TRACE_TOKEN"]
                    .into_iter()
                    .find(|name| input.starts_with(name))
                    .context("Invalid query.comment-format variable")?
                    .len()
            } else {
                let n = input.find('$').unwrap_or(input.len());
                ensure!(
                    input[..n]
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || " ,_-=".contains(c)),
                    "Invalid query.comment-format character"
                );
                n
            };
            segments.push(input[..n].to_owned());
            input = &input[n..];
        }
        Ok(Self(segments))
    }
    fn render(&self, query: &str, s: &ConnectorSession) -> Result<String> {
        let mut text = String::new();
        for segment in &self.0 {
            text.push_str(match segment.as_str() {
                "$QUERY_ID" => s.query_id(),
                "$USER" => s.user(),
                "$TRACE_TOKEN" => s.trace_token().unwrap_or(""),
                "$SOURCE" => s.source().unwrap_or(""),
                literal => literal,
            })
        }
        ensure!(!text.contains("*/"), "Invalid rendered MySQL query comment");
        Ok(format!("{query} /*{text}*/"))
    }
}

#[cfg(test)]
pub(crate) mod tests;
