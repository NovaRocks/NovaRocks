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

//! Static role definition. Client construction performs no network I/O.
use novarocks_hive_metastore::Client;
use novarocks_resource_api::ThriftServiceOrigin;
use std::collections::BTreeMap;

pub const URI: &str = "hive.metastore.uri";
pub const NAMESPACE: &str = "hive.metastore.thrift.catalog-name";
pub const USER: &str = "hive.metastore.username";

pub fn validate(values: &BTreeMap<String, String>) -> Result<(), &'static str> {
    let has = |key: &str| values.contains_key(key);
    if !has("warehouse") {
        return Err("Paimon warehouse property is required");
    }
    match values.get("paimon.catalog.type").map(String::as_str) {
        Some("filesystem") if ![URI, NAMESPACE, USER].iter().any(|k| has(k)) => Ok(()),
        Some("filesystem") => Err("Paimon filesystem cannot use Hive Metastore properties"),
        Some("hive") if has(URI) => Ok(()),
        Some("hive") => Err("Paimon hive requires hive.metastore.uri"),
        _ => Err("Paimon paimon.catalog.type must be filesystem or hive"),
    }
}

pub struct Discovery {
    pub(super) client: Client,
    pub(super) origin: ThriftServiceOrigin,
    namespace: Option<String>,
}

impl Discovery {
    /// Canonical endpoint and explicit namespace participate in the generation.
    /// The local service user never crosses the role boundary.
    pub fn endpoint(&self) -> &str {
        self.origin.as_str()
    }
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }
    pub fn from_properties(
        values: &BTreeMap<String, String>,
    ) -> Result<Option<Self>, &'static str> {
        validate(values)?;
        let Some(uri) = values.get(URI) else {
            return Ok(None);
        };
        let invalid =
            "Paimon requires one thrift://host:port and an optional plain catalog and service user";
        let address = uri
            .strip_prefix("thrift://")
            .filter(|a| !a.contains([',', '+', ';']))
            .ok_or(invalid)?;
        let namespace = values.get(NAMESPACE).cloned();
        let user = values.get(USER).map(String::as_str);
        if namespace.as_deref().is_some_and(|s| {
            !crate::catalog::ordinary(s)
                || s.contains(['*', '|'])
                || s.contains(char::is_whitespace)
        }) || user
            .is_some_and(|s| s.is_empty() || s.trim() != s || s.chars().any(char::is_control))
        {
            return Err(invalid);
        }
        // Use the same single origin for admission, catalog identity and transport.
        let origin = ThriftServiceOrigin::from_selected_address(address).map_err(|_| invalid)?;
        let client = Client::from_properties(|key| match key {
            URI => Some(origin.as_str()),
            NAMESPACE => namespace.as_deref(),
            USER => user,
            // Paimon discovery keeps one attempt per method.
            "hive.metastore.thrift.client.max-retries" => Some("0"),
            _ => None,
        })
        .map_err(|_| invalid)?;
        Ok(Some(Self {
            client,
            origin,
            namespace,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_endpoint_preserves_default_and_explicit_catalogs() {
        let mut v = BTreeMap::from([
            ("paimon.catalog.type".into(), "hive".into()),
            ("warehouse".into(), "s3://lake/prod".into()),
        ]);
        assert!(validate(&v).is_err());
        for bad in [
            "http://h:81",
            "thrift://h:0",
            "thrift://a:1,b:2",
            "thrift://x,h:123",
            "thrift://a:b@h:12",
            "thrift://h:1/",
            "thrift://h:123?tls=true",
            "thrift://h:+1",
        ] {
            v.insert(URI.into(), bad.into());
            assert!(Discovery::from_properties(&v).is_err());
        }
        v.insert(URI.into(), "thrift://[::1]:9083".into());
        let d = Discovery::from_properties(&v).unwrap().unwrap();
        assert_eq!(d.namespace(), None);
        assert_eq!(d.endpoint(), "thrift://[::1]:9083");
        v.insert(URI.into(), "thrift://HMS.Example:9083".into());
        v.insert(NAMESPACE.into(), "eu".into());
        let d = Discovery::from_properties(&v).unwrap().unwrap();
        assert_eq!(d.namespace(), Some("eu"));
        assert_eq!(d.endpoint(), "thrift://hms.example:9083");
        assert_eq!(
            crate::hms::discovery::Directory::endpoint(&d).as_str(),
            d.endpoint()
        );
        v.insert(NAMESPACE.into(), "eu#default".into());
        assert!(Discovery::from_properties(&v).is_err());
        v.insert("paimon.catalog.type".into(), "filesystem".into());
        assert!(validate(&v).is_err());
    }
}
