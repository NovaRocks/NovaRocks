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

//! One loopback issuer per catalog. Its grants never leave the proxy's trust
//! boundary. Only the real downstream catalog can publish tables or views.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use http::{HeaderMap, Method, StatusCode, Uri, header::AUTHORIZATION};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::vended_rest_catalog::{
    CatalogDecision, CatalogForward, CredentialDelivery, RestCatalogPolicy, TableStorage,
    VendedRestCatalogConfig, VendedRestCatalogFixture,
};
use novarocks_secret::SecretValue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod storage;

const ACCESS: &str = "urn:ietf:params:oauth:token-type:access_token";
const ID: &str = "urn:ietf:params:oauth:token-type:id_token";
const JWT: &str = "urn:ietf:params:oauth:token-type:jwt";
const EXCHANGE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
type Fingerprint = [u8; 32];

#[derive(Clone)]
pub(in crate::scenarios) struct RestOptions {
    pub user: bool,
    pub anonymous: bool,
    pub vended: bool,
    pub dual: bool,
    pub jwt_parent: bool,
    pub expires_in: u64,
    pub defaults: Value,
    pub overrides: Value,
    pub users: Vec<String>,
}

impl Default for RestOptions {
    fn default() -> Self {
        Self {
            user: true,
            anonymous: false,
            vended: false,
            dual: false,
            jwt_parent: false,
            expires_in: 3600,
            defaults: json!({}),
            overrides: json!({}),
            users: [
                "alice", "bob", "carol", "etl", "reporter", "monitor", "admin",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum ObjectGrant {
    #[default]
    Inherit,
    Direct,
    Exchange,
    /// A subsequent refresh returns a different token but must not replace
    /// the one chosen when the operation began.
    Rotate,
}

/// This is the entire exportable observation. No raw form, path, credential
/// or response content is retained. A role is attributed only after matching
/// its own credential or a token actually issued to it.
#[derive(Clone, Debug, serde::Serialize)]
pub(super) struct Event {
    pub catalog: String,
    pub role: Option<usize>,
    pub user: Option<String>,
    pub operation: &'static str,
    pub object: Option<String>,
    pub phase: &'static str,
    pub delegation_ok: bool,
    pub status: u16,
    // Categories attest to the configured test inputs without exposing
    // arbitrary OAuth parameters supplied by clients.
    pub scope: Option<&'static str>,
    pub audience: Option<&'static str>,
    pub resource: Option<&'static str>,
}

pub(in crate::scenarios) struct RestFixture {
    pub proxy: VendedRestCatalogFixture,
    authority: Arc<Authority>,
}

struct Account {
    token: SecretValue,
    credential: SecretValue,
}

struct Authority {
    catalog: String,
    options: RestOptions,
    accounts: Vec<Account>,
    state: Arc<Mutex<State>>,
    storage: Option<Arc<TableStorage>>,
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Object {
    namespace: String,
    name: String,
    kind: &'static str,
}

#[derive(Clone)]
struct Identity {
    role: usize,
    user: Option<String>,
    object: Option<Object>,
    phase: &'static str,
    expires: Option<u64>,
    generation: usize,
}

#[derive(Default)]
struct State {
    // Only fingerprints of issued grants and pending synthetic challenges
    // are needed to recognize a subsequent request.
    issued: BTreeMap<Fingerprint, Identity>,
    explicit: BTreeMap<Fingerprint, (&'static str, &'static str)>,
    bootstrapped: BTreeSet<usize>,
    challenges: BTreeMap<Fingerprint, (Fingerprint, Identity)>,
    selected: BTreeMap<(usize, Option<String>, Object), usize>,
    denied: BTreeSet<(String, String)>,
    grants: BTreeMap<String, ObjectGrant>,
    denied_exchanges: BTreeSet<String>,
    denied_commits: BTreeSet<String>,
    omit_refresh: BTreeSet<String>,
    vended: BTreeSet<(usize, Option<String>, Object)>,
    events: Vec<Event>,
    endpoints: storage::Endpoints,
}

impl RestFixture {
    pub(super) fn start(
        config: VendedRestCatalogConfig,
        catalog: &str,
        roles: usize,
        options: RestOptions,
    ) -> Result<Self> {
        Self::launch(config, Authority::new(catalog, roles, options)?)
    }

    pub(in crate::scenarios) fn start_with_storage(
        config: VendedRestCatalogConfig,
        catalog: &str,
        roles: usize,
        options: RestOptions,
        lake: &IsolatedIcebergRestFixture,
    ) -> Result<Self> {
        ensure!(options.vended, "table storage requires delegation");
        let mut authority = Authority::new(catalog, roles, options)?;
        authority.storage = Some(Arc::new(TableStorage::start(
            lake,
            config.scope_prefix.clone(),
        )?));
        Self::launch(config, authority)
    }

    pub(in crate::scenarios) fn storage(&self) -> &TableStorage {
        self.authority
            .storage
            .as_deref()
            .expect("table storage was not configured")
    }

    fn launch(config: VendedRestCatalogConfig, authority: Authority) -> Result<Self> {
        let authority = Arc::new(authority);
        let proxy = VendedRestCatalogFixture::start_with_policy(config, authority.clone())?;
        proxy.observe_callers(
            authority
                .accounts
                .iter()
                .map(|account| account.token.clone())
                .collect(),
        )?;
        let fixture = Self { proxy, authority };
        fixture.state().endpoints.base = fixture.proxy.uri().to_owned();
        Ok(fixture)
    }

    pub(in crate::scenarios) fn shutdown(self) -> Result<()> {
        drop(self.proxy);
        let authority = Arc::try_unwrap(self.authority)
            .map_err(|_| anyhow::anyhow!("catalog issuer remained active"))?;
        if let Some(storage) = authority.storage {
            let mut storage = Arc::try_unwrap(storage)
                .map_err(|_| anyhow::anyhow!("storage issuer remained active"))?;
            storage.shutdown()?;
        }
        Ok(())
    }

    pub(in crate::scenarios) fn pin_refresh(&self, table: &str) {
        self.state().endpoints.target = Some(table.to_owned());
    }

    pub(in crate::scenarios) fn token(&self, role: usize) -> String {
        self.authority.accounts[role]
            .token
            .expose_secret()
            .to_owned()
    }

    pub(super) fn credential(&self, role: usize) -> String {
        self.authority.accounts[role]
            .credential
            .expose_secret()
            .to_owned()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.authority
            .state
            .lock()
            .expect("REST fixture state poisoned")
    }

    pub(super) fn events(&self) -> Vec<Event> {
        self.state().events.clone()
    }

    pub(super) fn register_explicit(&self, kind: &'static str, input: &str, label: &'static str) {
        let mut state = self.state();
        if kind == "token" {
            state.issued.insert(
                fingerprint(input),
                Identity {
                    role: 0,
                    user: Some(label.into()),
                    object: None,
                    phase: "explicit",
                    expires: None,
                    generation: 0,
                },
            );
        } else {
            state.explicit.insert(fingerprint(input), (kind, label));
        }
    }

    pub(super) fn deny_access(&self, user: &str, object: &str, deny: bool) {
        set_flag(
            &mut self.state().denied,
            (user.to_owned(), object.to_owned()),
            deny,
        );
    }

    pub(super) fn object_grant(&self, object: &str, grant: ObjectGrant) {
        self.state().grants.insert(object.to_owned(), grant);
    }

    pub(super) fn deny_exchange(&self, object: &str, deny: bool) {
        set_flag(&mut self.state().denied_exchanges, object.to_owned(), deny);
    }

    pub(super) fn deny_commit(&self, table: &str, deny: bool) {
        set_flag(&mut self.state().denied_commits, table.to_owned(), deny);
    }

    pub(super) fn omit_refresh_endpoint(&self, table: &str, omit: bool) {
        set_flag(&mut self.state().omit_refresh, table.to_owned(), omit);
    }
}

fn set_flag<T: Ord>(set: &mut BTreeSet<T>, value: T, enabled: bool) {
    if enabled {
        set.insert(value);
    } else {
        set.remove(&value);
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs()
}

fn fingerprint(token: &str) -> Fingerprint {
    Sha256::digest(token.as_bytes()).into()
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let mut all = headers.get_all(AUTHORIZATION).iter();
    let token = all.next()?.to_str().ok()?.strip_prefix("Bearer ")?;
    all.next().is_none().then_some(token)
}

fn delegation_matches(headers: &HeaderMap, expected: bool) -> bool {
    let mut values = headers.get_all("x-iceberg-access-delegation").iter();
    match (values.next(), expected) {
        (None, false) => true,
        (Some(value), true) => value == "vended-credentials" && values.next().is_none(),
        _ => false,
    }
}

fn user_subject(token: &str, catalog: &str) -> Option<String> {
    let mut parts = token.split('.');
    let decode = |encoded: &str| {
        serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()
    };
    let header = decode(parts.next()?)?;
    let claims = decode(parts.next()?)?;
    if header["alg"] != "none" || !parts.next()?.is_empty() || parts.next().is_some() {
        return None;
    }
    let user = claims["sub"].as_str()?;
    let version = claims["trinoVersion"].as_str()?;
    (!version.is_empty()
        && claims["iss"] == version
        && claims["user"] == user
        && claims["trinoCatalog"] == catalog
        && claims["source"].is_string()
        && claims["iat"].is_number())
    .then(|| user.to_owned())
}

impl Identity {
    fn active(&self) -> bool {
        self.expires.is_none_or(|until| now() < until)
    }

    fn describe(&self, event: &mut Event) {
        event.role = Some(self.role);
        event.user.clone_from(&self.user);
        event.phase = self.phase;
        if event.object.is_none()
            && let Some(object) = &self.object
        {
            event.object = Some(object.name.clone());
        }
    }

    fn issue(mut self, state: &mut State, options: &RestOptions) -> String {
        let until = now().saturating_add(options.expires_in);
        if self.phase == "parent" {
            state.bootstrapped.insert(self.role);
        }
        self.expires = Some(until);
        let nonce = Uuid::now_v7().to_string();
        let token = if options.jwt_parent && self.phase == "parent" {
            let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
            let payload = URL_SAFE_NO_PAD.encode(json!({"exp": until, "jti": nonce}).to_string());
            format!("{header}.{payload}.")
        } else {
            nonce
        };
        state.issued.insert(fingerprint(&token), self);
        token
    }
}

type Form = BTreeMap<String, String>;

fn decode_form(body: &[u8]) -> Option<Form> {
    let mut url = reqwest::Url::parse("http://localhost").ok()?;
    url.set_query(Some(std::str::from_utf8(body).ok()?));
    let mut form = Form::new();
    for (key, value) in url.query_pairs() {
        if form.insert(key.into_owned(), value.into_owned()).is_some() {
            return None;
        }
    }
    Some(form)
}

impl Authority {
    fn new(catalog: &str, roles: usize, options: RestOptions) -> Result<Self> {
        ensure!(
            roles > 0 && options.expires_in > 0,
            "missing REST fixture role or lifetime"
        );
        ensure!(
            options.defaults.is_object() && options.overrides.is_object(),
            "invalid REST fixture properties"
        );
        let mut state = State::default();
        let accounts = (0..roles)
            .map(|role| {
                let token = SecretValue::new(Uuid::now_v7().to_string());
                let credential = SecretValue::new(format!("client-{role}:{}", Uuid::now_v7()));
                state.issued.insert(
                    fingerprint(token.expose_secret()),
                    Identity {
                        role,
                        user: None,
                        object: None,
                        phase: "deployment",
                        expires: None,
                        generation: 0,
                    },
                );
                Account { token, credential }
            })
            .collect();
        Ok(Self {
            catalog: catalog.into(),
            options,
            accounts,
            state: Arc::new(Mutex::new(state)),
            storage: None,
        })
    }

    fn grant(
        &self,
        state: &mut State,
        event: &mut Event,
        headers: &HeaderMap,
        form: &Form,
    ) -> Option<Identity> {
        let field = |key: &str| form.get(key).map(String::as_str);
        let source = |key: &str| {
            field(key).map(|value| {
                if self.options.overrides[key] == value {
                    "override"
                } else if self.options.defaults[key] == value {
                    "default"
                } else if key == "scope" && value == "catalog" {
                    "catalog"
                } else {
                    "other"
                }
            })
        };
        event.scope = source("scope");
        event.audience = source("audience");
        event.resource = source("resource");
        let caller = bearer(headers).map(fingerprint);
        let parent = caller.and_then(|id| state.issued.get(&id)).cloned();
        // Attribute a synthetic client or typed subject only after checking
        // both the submitted material and the actual authenticating parent.
        let grant = field("grant_type")?;
        let candidate = match grant {
            "client_credentials" => Some((
                "credential",
                fingerprint(&format!(
                    "{}:{}",
                    field("client_id")?,
                    field("client_secret")?
                )),
            )),
            EXCHANGE => Some((
                field("subject_token_type")?,
                fingerprint(field("subject_token")?),
            )),
            _ => None,
        };
        if let Some((kind, key)) = candidate
            && let Some(&(expected, label)) = state.explicit.get(&key)
        {
            let mut actor = parent?;
            if !self.options.user
                || kind != expected
                || actor.phase != "parent"
                || actor.role != 0
                || !actor.active()
                || actor.object.is_some()
                || actor.user.is_some()
                || (grant == EXCHANGE
                    && (Some(fingerprint(field("actor_token")?)) != caller
                        || field("actor_token_type")? != ACCESS))
            {
                return None;
            }
            actor.user = Some(label.to_owned());
            actor.phase = "explicit";
            event.operation = "explicit_grant";
            actor.describe(event);
            return Some(actor);
        }
        match grant {
            "client_credentials" => {
                event.operation = "client_credentials";
                let pair = format!("{}:{}", field("client_id")?, field("client_secret")?);
                let role = self
                    .accounts
                    .iter()
                    .position(|a| a.credential.expose_secret() == pair)?;
                event.role = Some(role);
                event.phase = "credential";
                if let Some(parent) = parent {
                    parent.describe(event);
                    if !parent.active()
                        || parent.role != role
                        || parent.user.is_some()
                        || parent.object.is_some()
                    {
                        return None;
                    }
                } else if (self.options.dual && !state.bootstrapped.contains(&role))
                    || headers.contains_key(AUTHORIZATION)
                {
                    return None;
                }
                Some(Identity {
                    role,
                    user: None,
                    object: None,
                    phase: "parent",
                    expires: None,
                    generation: 0,
                })
            }
            EXCHANGE if field("actor_token").is_some() => {
                let mut parent = parent?;
                parent.describe(event);
                if !parent.active()
                    || Some(fingerprint(field("actor_token")?)) != caller
                    || field("actor_token_type")? != ACCESS
                    || parent.object.is_some()
                {
                    return None;
                }
                match field("subject_token_type")? {
                    JWT => {
                        event.operation = "user_exchange";
                        if !self.options.user
                            || parent.user.is_some()
                            || (self.options.dual && parent.phase != "parent")
                        {
                            return None;
                        }
                        let user = user_subject(field("subject_token")?, &self.catalog)?;
                        if !self.options.users.contains(&user) {
                            return None;
                        }
                        event.user = Some(user.clone());
                        parent.user = Some(user);
                        parent.phase = "user";
                        Some(parent)
                    }
                    ID => {
                        event.operation = "object_exchange";
                        let (expected, identity) = state
                            .challenges
                            .get(&fingerprint(field("subject_token")?))?;
                        let name = &identity.object.as_ref()?.name;
                        event.object = Some(name.clone());
                        // NONE can create another equivalent client session
                        // between staging the table and deriving its grant.
                        let previous = state.issued.get(expected)?;
                        if previous.role != parent.role
                            || previous.phase != parent.phase
                            || previous.user != parent.user
                            || state.denied_exchanges.contains(name)
                        {
                            return None;
                        }
                        Some(identity.clone())
                    }
                    _ => None,
                }
            }
            EXCHANGE => {
                event.operation = "renewal";
                let subject = fingerprint(field("subject_token")?);
                let identity = state.issued.get(&subject)?;
                identity.describe(event);
                if field("subject_token_type")? != ACCESS || field("actor_token_type").is_some() {
                    return None;
                }
                if let Some(object) = &identity.object
                    && state.denied_exchanges.contains(&object.name)
                {
                    return None;
                }
                if !identity.active() {
                    let basic = headers
                        .get(AUTHORIZATION)?
                        .to_str()
                        .ok()?
                        .strip_prefix("Basic ")?;
                    let credential = self.accounts[identity.role].credential.expose_secret();
                    if STANDARD.decode(basic).ok()? != credential.as_bytes() {
                        return None;
                    }
                } else if caller != Some(subject) {
                    return None;
                }
                Some(identity.clone())
            }
            _ => None,
        }
    }

    fn token_response(
        &self,
        state: &mut State,
        mut event: Event,
        headers: &HeaderMap,
        body: &[u8],
    ) -> CatalogDecision {
        let grant =
            decode_form(body).and_then(|form| self.grant(state, &mut event, headers, &form));
        let (status, response) = match grant {
            Some(identity) if event.delegation_ok => {
                let token = identity.issue(state, &self.options);
                (
                    StatusCode::OK,
                    json!({
                        "access_token": token, "token_type": "Bearer",
                        "issued_token_type": ACCESS, "expires_in": self.options.expires_in
                    }),
                )
            }
            _ => (StatusCode::BAD_REQUEST, json!({"error": "invalid_grant"})),
        };
        event.status = status.as_u16();
        state.events.push(event);
        CatalogDecision::Respond(status, response)
    }
}

fn classify(method: &Method, uri: &Uri, body: &[u8]) -> (&'static str, Option<Object>) {
    let path = uri.path();
    if path.ends_with("/v1/config") {
        return ("config", None);
    }
    if path.ends_with("/_fixture/vended-credentials/refresh") {
        return ("credentials", None);
    }
    let Some((_, suffix)) = path.rsplit_once("/namespaces/") else {
        return ("other", None);
    };
    let mut segments = suffix.split('/');
    let namespace = segments.next().unwrap_or_default();
    let kind = match segments.next() {
        Some("tables") => "table",
        Some("views") => "view",
        _ => return ("other", None),
    };
    let name = segments.next();
    let object = |name: &str| Object {
        namespace: namespace.to_owned(),
        name: name.to_owned(),
        kind,
    };
    match (method, name) {
        (&Method::GET, None) if kind == "table" => ("list_tables", None),
        (&Method::GET, None) => ("list_views", None),
        (&Method::POST, None) => {
            let Ok(value) = serde_json::from_slice::<Value>(body) else {
                return ("other", None);
            };
            let op = if kind == "view" {
                "create_view"
            } else if value["stage-create"] == true {
                "stage_table"
            } else {
                "create_table"
            };
            (op, value["name"].as_str().map(object))
        }
        (_, Some(name)) => {
            let op = match (method, kind, segments.next()) {
                (&Method::HEAD, "table", None) => "head_table",
                (&Method::HEAD, "view", None) => "head_view",
                (&Method::GET, "table", None) => "load_table",
                (&Method::GET, "view", None) => "load_view",
                (&Method::POST, "table", None) => "commit_table",
                (&Method::POST, "view", None) => "replace_view",
                (&Method::GET, "table", Some("credentials")) => "credentials",
                _ => "other",
            };
            (op, Some(object(name)))
        }
        _ => ("other", None),
    }
}

impl State {
    fn denied(&self, identity: &Identity, name: &str) -> bool {
        identity
            .user
            .as_ref()
            .is_some_and(|user| self.denied.contains(&(user.clone(), name.to_owned())))
    }

    fn allows(
        &self,
        identity: &Identity,
        operation: &str,
        object: Option<&Object>,
        options: &RestOptions,
    ) -> bool {
        if !identity.active() {
            return false;
        }
        if operation == "config" {
            return identity.role == 0
                && identity.user.is_none()
                && identity.object.is_none()
                && (!options.dual || identity.phase == "parent");
        }
        if options.user != identity.user.is_some() || (!options.vended && identity.role != 0) {
            return false;
        }
        let Some(object) = object else {
            return identity.object.is_none();
        };
        if self.denied(identity, &object.name) {
            return false;
        }
        let commit = matches!(operation, "commit_table" | "replace_view");
        if commit && self.denied_commits.contains(&object.name) {
            return false;
        }
        if let Some(granted) = &identity.object {
            if granted != object || !(commit || operation == "load_table") {
                return false;
            }
            if operation == "replace_view" {
                let key = (identity.role, identity.user.clone(), object.clone());
                return self.selected.get(&key) == Some(&identity.generation);
            }
            return identity.generation != 0;
        }
        !commit
            || self.grants.get(&object.name).copied().unwrap_or_default() == ObjectGrant::Inherit
    }

    fn object_response(
        &mut self,
        identity: &Identity,
        parent: Fingerprint,
        object: Object,
        value: &mut Value,
        options: &RestOptions,
    ) -> Result<()> {
        let grant = self.grants.get(&object.name).copied().unwrap_or_default();
        if grant == ObjectGrant::Inherit
            || (identity.object.is_some() && grant != ObjectGrant::Rotate)
        {
            return Ok(());
        }
        let config = value
            .as_object_mut()
            .context("missing catalog response")?
            .entry("config")
            .or_insert_with(|| json!({}));
        if config.is_null() {
            *config = json!({});
        }
        let config = config.as_object_mut().context("invalid object config")?;
        let mut issued = identity.clone();
        issued.phase = object.kind;
        // Refresh responses carry a distinct token that must never be used
        // to submit this operation. Independent table loads remain valid.
        issued.generation = if identity.object.is_some() {
            0
        } else {
            self.events.len()
        };
        if object.kind == "view" {
            // Trino may pre-read the old definition more than once.
            let slot = self
                .selected
                .entry((identity.role, identity.user.clone(), object.clone()))
                .or_default();
            *slot += 1;
            issued.generation = *slot;
        }
        issued.object = Some(object);
        match grant {
            ObjectGrant::Exchange => {
                let challenge = Uuid::now_v7().to_string();
                self.challenges
                    .insert(fingerprint(&challenge), (parent, issued));
                config.insert(ID.into(), Value::String(challenge));
            }
            ObjectGrant::Direct | ObjectGrant::Rotate => {
                config.insert("token".into(), Value::String(issued.issue(self, options)));
                config.insert(
                    "token-expires-in-ms".into(),
                    json!(options.expires_in.saturating_mul(1000).to_string()),
                );
            }
            ObjectGrant::Inherit => unreachable!(),
        }
        Ok(())
    }
}

impl RestCatalogPolicy for Authority {
    fn decide(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
    ) -> CatalogDecision {
        let mut state = self.state.lock().expect("REST fixture state poisoned");
        let (operation, object) = classify(method, uri, body);
        let mut event = Event {
            catalog: self.catalog.clone(),
            role: None,
            user: None,
            operation,
            object: object.as_ref().map(|o| o.name.clone()),
            phase: "unknown",
            delegation_ok: delegation_matches(headers, self.options.vended),
            status: 0,
            scope: None,
            audience: None,
            resource: None,
        };
        if method == Method::POST
            && (uri.path().ends_with("/v1/oauth/tokens")
                || uri.path().ends_with("/oauth2/token")
                || headers
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.starts_with("application/x-www-form-urlencoded")))
        {
            event.operation = "token";
            return self.token_response(&mut state, event, headers, body);
        }

        let principal = if self.options.anonymous {
            if headers.contains_key(AUTHORIZATION) {
                None
            } else {
                Some((
                    fingerprint("anonymous"),
                    Identity {
                        role: 0,
                        user: None,
                        object: None,
                        phase: "anonymous",
                        expires: None,
                        generation: 0,
                    },
                ))
            }
        } else {
            bearer(headers).map(fingerprint).and_then(|key| {
                state
                    .issued
                    .get(&key)
                    .cloned()
                    .map(|identity| (key, identity))
            })
        };
        if let Some(storage) = &self.storage
            && (uri.path().starts_with(storage::PATH) || uri.path() == storage::TARGET)
        {
            return storage::refresh(
                storage,
                &self.state,
                &mut state,
                method,
                uri,
                event,
                principal,
            );
        }
        let authorized = principal.filter(|(_, identity)| {
            identity.describe(&mut event);
            event.delegation_ok && state.allows(identity, operation, object.as_ref(), &self.options)
        });
        let Some((key, identity)) = authorized else {
            event.status = 403;
            state.events.push(event);
            return CatalogDecision::Respond(
                StatusCode::FORBIDDEN,
                json!({
                    "error": {"code": 403, "type": "ForbiddenException", "message": "catalog access denied"}
                }),
            );
        };
        let storage = self.storage.clone();
        if let Some(storage) = &storage
            && let Some(object) = &object
            && matches!(operation, "load_table" | "stage_table")
            && let Some(status) = storage.refusal(&object.name, identity.role)
        {
            return storage::reject(&mut state, event, status);
        }
        let credentials = match &object {
            _ if storage.is_some() => CredentialDelivery::Policy,
            Some(o)
                if operation == "load_table"
                    && self.options.vended
                    && state.omit_refresh.contains(&o.name) =>
            {
                let key = (identity.role, identity.user.clone(), o.clone());
                if state.vended.contains(&key) {
                    CredentialDelivery::Reload
                } else {
                    CredentialDelivery::Load
                }
            }
            _ => CredentialDelivery::Endpoint,
        };
        let options = self.options.clone();
        let shared = Arc::clone(&self.state);
        let index = state.events.len();
        state.events.push(event);
        CatalogDecision::Forward(CatalogForward {
            caller: identity.role,
            credentials,
            reply: Box::new(move |status, response| {
                let mut state = shared.lock().expect("REST fixture state poisoned");
                state.events[index].status = status.as_u16();
                if !status.is_success() {
                    return Ok(());
                }
                match operation {
                    "config" => {
                        for (name, values) in [
                            ("defaults", options.defaults),
                            ("overrides", options.overrides),
                        ] {
                            if response[name].is_null() {
                                response[name] = json!({});
                            }
                            let props = response[name]
                                .as_object_mut()
                                .context("invalid catalog properties")?;
                            props.extend(
                                values
                                    .as_object()
                                    .context("invalid property values")?
                                    .clone(),
                            );
                        }
                    }
                    "list_tables" | "list_views" => {
                        let entries = response["identifiers"]
                            .as_array_mut()
                            .context("missing object identifiers")?;
                        entries.retain(|entry| {
                            !entry["name"]
                                .as_str()
                                .is_some_and(|name| state.denied(&identity, name))
                        });
                    }
                    "load_table" | "create_table" | "stage_table" | "load_view" | "create_view" => {
                        let object = object.context("missing catalog object")?;
                        if credentials == CredentialDelivery::Load {
                            state.vended.insert((
                                identity.role,
                                identity.user.clone(),
                                object.clone(),
                            ));
                        }
                        state.object_response(
                            &identity,
                            key,
                            object.clone(),
                            response,
                            &options,
                        )?;
                        if let Some(storage) = &storage
                            && matches!(operation, "load_table" | "stage_table")
                        {
                            let result = storage::Response {
                                storage,
                                options: &options,
                                identity: &identity,
                                object,
                                operation,
                            }
                            .install(&mut state, response);
                            if result.is_err() {
                                state.events[index].status =
                                    StatusCode::SERVICE_UNAVAILABLE.as_u16();
                            }
                            result?;
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    // Drive the private authority directly to separate its evidence from
    // network, SQL and storage behavior. Only the proxy tests use a listener.
    use super::*;

    fn request(
        authority: &Authority,
        method: Method,
        path: &str,
        token: &str,
        body: &[u8],
    ) -> CatalogDecision {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, format!("Bearer {token}").parse().unwrap());
        authority.decide(&method, &path.parse().unwrap(), &headers, body)
    }

    fn issue(authority: &Authority, parent: &str, parameters: &[(&str, &str)]) -> Option<String> {
        let mut url = reqwest::Url::parse("http://localhost").unwrap();
        url.query_pairs_mut()
            .extend_pairs(parameters.iter().copied());
        let body = url.query().unwrap().as_bytes();
        let CatalogDecision::Respond(status, data) =
            request(authority, Method::POST, "/v1/oauth/tokens", parent, body)
        else {
            panic!("token request forwarded to the catalog");
        };
        if status.is_success() {
            Some(data["access_token"].as_str().unwrap().to_owned())
        } else {
            assert_eq!(status, StatusCode::BAD_REQUEST);
            None
        }
    }

    fn exchange(authority: &Authority, actor: &str, subject: &str, kind: &str) -> Option<String> {
        issue(
            authority,
            actor,
            &[
                ("grant_type", EXCHANGE),
                ("subject_token", subject),
                ("subject_token_type", kind),
                ("actor_token", actor),
                ("actor_token_type", ACCESS),
                ("scope", "catalog"),
            ],
        )
    }

    fn forward(decision: CatalogDecision, mut data: Value) -> Value {
        let CatalogDecision::Forward(request) = decision else {
            panic!("expected the original catalog to receive the request");
        };
        (request.reply)(StatusCode::OK, &mut data).unwrap();
        data
    }

    fn denied(decision: CatalogDecision) {
        assert!(matches!(
            decision,
            CatalogDecision::Respond(StatusCode::FORBIDDEN, _)
        ));
    }

    #[test]
    fn private_grants_require_the_actual_actor_and_cannot_authorize_a_different_catalog() {
        let options = RestOptions {
            dual: true,
            ..Default::default()
        };
        let catalog = Authority::new("lake", 2, options.clone()).unwrap();
        let other = Authority::new("other", 2, options).unwrap();
        let bootstrap = catalog.accounts[0].token.expose_secret();
        let (id, secret) = catalog.accounts[0]
            .credential
            .expose_secret()
            .split_once(':')
            .unwrap();
        let grant = [
            ("grant_type", "client_credentials"),
            ("client_id", id),
            ("client_secret", secret),
        ];
        assert!(issue(&catalog, catalog.accounts[1].token.expose_secret(), &grant).is_none());
        let parent = issue(&catalog, bootstrap, &grant).unwrap();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
        let payload = URL_SAFE_NO_PAD.encode(
            json!({
                "user":"alice", "sub":"alice", "iat":now(), "iss":"484", "trinoVersion":"484",
                "source":"", "trinoCatalog":"lake"
            })
            .to_string(),
        );
        let jwt = format!("{header}.{payload}.");
        assert!(exchange(&catalog, bootstrap, &jwt, JWT).is_none());
        let user = exchange(&catalog, &parent, &jwt, JWT).unwrap();
        let list = "/v1/namespaces/db/tables";
        denied(request(&catalog, Method::GET, list, &parent, b""));
        denied(request(&other, Method::GET, list, &user, b""));
        catalog
            .state
            .lock()
            .unwrap()
            .denied
            .insert(("alice".into(), "hidden".into()));
        let result = forward(
            request(&catalog, Method::GET, list, &user, b""),
            json!({"identifiers":[{"name":"hidden"},{"name":"orders"}]}),
        );
        assert_eq!(result["identifiers"], json!([{"name":"orders"}]));
        denied(request(
            &catalog,
            Method::GET,
            "/v1/namespaces/db/tables/hidden",
            &user,
            b"",
        ));
        let events = serde_json::to_string(&catalog.state.lock().unwrap().events).unwrap();
        for private in [secret, bootstrap, &parent, &jwt, &user] {
            assert!(!events.contains(private));
        }
    }

    #[test]
    fn view_replacement_requires_the_grant_from_the_actual_old_definition() {
        let catalog = Authority::new(
            "lake",
            1,
            RestOptions {
                user: false,
                ..Default::default()
            },
        )
        .unwrap();
        let token = catalog.accounts[0].token.expose_secret();
        let path = "/v1/namespaces/db/views/report";
        {
            let mut state = catalog.state.lock().unwrap();
            state.grants.insert("report".into(), ObjectGrant::Exchange);
            state.denied_exchanges.insert("report".into());
        }
        let create = request(
            &catalog,
            Method::POST,
            "/v1/namespaces/db/views",
            token,
            br#"{"name":"report"}"#,
        );
        let created = forward(create, json!({"metadata":{}}));
        assert!(exchange(&catalog, token, created["config"][ID].as_str().unwrap(), ID).is_none());
        catalog.state.lock().unwrap().denied_exchanges.clear();
        let read = || {
            let data = forward(
                request(&catalog, Method::GET, path, token, b""),
                json!({"metadata":{}}),
            );
            exchange(&catalog, token, data["config"][ID].as_str().unwrap(), ID).unwrap()
        };
        let earlier = read();
        let current = read();
        denied(request(&catalog, Method::POST, path, &earlier, b""));
        denied(request(&catalog, Method::POST, path, token, b""));
        denied(request(
            &catalog,
            Method::GET,
            "/v1/namespaces/db/tables/report",
            &current,
            b"",
        ));
        forward(
            request(&catalog, Method::POST, path, &current, b""),
            json!({}),
        );
        let state = catalog.state.lock().unwrap();
        for operation in ["create_view", "replace_view"] {
            assert_eq!(
                state
                    .events
                    .iter()
                    .filter(|e| e.operation == operation && e.status == 200)
                    .count(),
                1
            );
        }
    }

    #[test]
    fn delegation_and_reload_history_are_recorded_for_each_real_caller() {
        let authority = Authority::new(
            "lake",
            3,
            RestOptions {
                user: false,
                vended: true,
                ..Default::default()
            },
        )
        .unwrap();
        authority
            .state
            .lock()
            .unwrap()
            .omit_refresh
            .insert("orders".into());
        let path = "/v1/namespaces/db/tables/orders";
        let first = authority.accounts[0].token.expose_secret();
        denied(request(&authority, Method::GET, path, first, b""));
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-iceberg-access-delegation",
            "vended-credentials".parse().unwrap(),
        );
        for (role, expected) in [
            (0, CredentialDelivery::Load),
            (1, CredentialDelivery::Load),
            (1, CredentialDelivery::Reload),
            (2, CredentialDelivery::Load),
            (0, CredentialDelivery::Reload),
        ] {
            let token = authority.accounts[role].token.expose_secret();
            headers.insert(AUTHORIZATION, format!("Bearer {token}").parse().unwrap());
            let request = authority.decide(&Method::GET, &path.parse().unwrap(), &headers, b"");
            let CatalogDecision::Forward(forward) = request else {
                panic!("a known caller was refused");
            };
            assert_eq!(forward.caller, role);
            assert!(forward.credentials == expected);
            (forward.reply)(StatusCode::OK, &mut json!({})).unwrap();
        }
        let state = authority.state.lock().unwrap();
        assert!(!state.events[0].delegation_ok);
        assert!(
            state.events[1..]
                .iter()
                .all(|e| e.delegation_ok && e.status == 200)
        );
    }

    #[test]
    fn refresh_response_cannot_replace_a_table_grant_or_change_its_role() {
        let catalog = Authority::new(
            "lake",
            1,
            RestOptions {
                user: false,
                ..Default::default()
            },
        )
        .unwrap();
        let path = "/v1/namespaces/db/tables/orders";
        let token = catalog.accounts[0].token.expose_secret();
        catalog
            .state
            .lock()
            .unwrap()
            .grants
            .insert("orders".into(), ObjectGrant::Rotate);
        let load = |bearer: &str| {
            let data = forward(request(&catalog, Method::GET, path, bearer, b""), json!({}));
            data["config"]["token"].as_str().unwrap().to_owned()
        };
        let original = load(token);
        let replacement = load(&original);
        let renewed = issue(
            &catalog,
            &original,
            &[
                ("grant_type", EXCHANGE),
                ("subject_token", &original),
                ("subject_token_type", ACCESS),
            ],
        )
        .unwrap();
        denied(request(&catalog, Method::POST, path, &replacement, b""));
        denied(request(&catalog, Method::POST, path, token, b""));
        forward(
            request(&catalog, Method::POST, path, &renewed, b""),
            json!({}),
        );
        assert!(
            catalog
                .state
                .lock()
                .unwrap()
                .events
                .iter()
                .all(|e| e.role == Some(0))
        );
    }
}
