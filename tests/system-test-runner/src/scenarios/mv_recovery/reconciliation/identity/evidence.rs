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

//! Join raw request paths with the Java response on the same proxy exchange.
//! A percent-decoded path alone cannot distinguish "+" from a form-encoded space.
use super::*;
use novarocks_cluster_harness::publication_catalog::{
    CatalogRequestEvent as Event, CatalogRequestObservation as Observation, CatalogWireRequest,
    PurgeQuery,
};

pub(super) struct Window(Vec<Observation>);

impl Window {
    pub fn start(proxy: &FixtureControl) -> Result<usize> {
        Ok(proxy.request_observations()?.len())
    }

    pub fn since(proxy: &FixtureControl, start: usize) -> Result<Self> {
        Ok(Self(proxy.request_observations()?.split_off(start)))
    }

    fn arrivals(&self) -> impl Iterator<Item = (&Observation, &str, &str)> {
        self.0.iter().filter_map(|o| match &o.event {
            Event::Received { method, path, .. } => Some((o, method.as_str(), path.as_str())),
            _ => None,
        })
    }

    fn success(&self, id: u64) -> bool {
        self.0.iter().any(|o| {
            o.request_id == id && matches!(o.event, Event::DownstreamResponse { status: 200..=299 })
        })
    }

    fn check_uuid(&self, id: u64, expected: Uuid) -> Result<()> {
        let mut matches = self.0.iter().filter_map(|o| match &o.event {
            Event::DownstreamObject { object } if o.request_id == id => Some(&object.uuid),
            _ => None,
        });
        let actual = matches
            .next()
            .with_context(|| format!("missing Java UUID for request {id}"))?;
        ensure!(
            matches.next().is_none() && Uuid::parse_str(actual)? == expected,
            "request {id} returned {actual}, expected {expected}"
        );
        Ok(())
    }

    pub fn untouched(&self, object: &Object) -> Result<()> {
        let path = object.path();
        ensure!(
            !self.arrivals().any(|(_, _, p)| p == path),
            "unexpected access to {path}"
        );
        Ok(())
    }

    pub fn read_only(&self) -> Result<()> {
        for (o, method, path) in self.arrivals() {
            ensure!(
                matches!(method, "GET" | "HEAD"),
                "unexpected {method} {path} on read-only exchange {}",
                o.request_id
            );
        }
        Ok(())
    }

    pub fn listing(&self, path: &str, paged: bool) -> Result<u64> {
        let mut ids = self
            .arrivals()
            .filter(|(_, m, p)| *m == "GET" && *p == path);
        let (o, _, _) = ids
            .next()
            .with_context(|| format!("no listing of {path}"))?;
        let wire = o.wire.as_ref().context("missing list parameters")?;
        ensure!(
            ids.next().is_none()
                && self.success(o.request_id)
                && wire.has_page_token == paged
                && wire.page_size == paged.then_some(256),
            "unexpected list exchange for {path}: {o:?}"
        );
        Ok(o.request_id)
    }

    pub fn loads(&self, object: &Object, uuid: Uuid, after: u64) -> Result<Vec<u64>> {
        let path = object.path();
        let mut ids = Vec::new();
        for (o, method, p) in self.arrivals() {
            if method == "GET" && p == path && o.request_id > after {
                self.check_uuid(o.request_id, uuid)
                    .with_context(|| format!("GET {path}"))?;
                ids.push(o.request_id);
            }
        }
        ensure!(
            !ids.is_empty(),
            "no GET {path} after {after} returned {uuid}"
        );
        Ok(ids)
    }

    pub fn mutation(
        &self,
        action: CatalogWireAction,
        path: &str,
        name: &str,
        uuid: Option<Uuid>,
    ) -> Result<&CatalogWireRequest> {
        use CatalogWireAction::*;
        let mut requests = self.arrivals().filter_map(|(o, _, p)| {
            let wire = o.wire.as_ref()?;
            (p == path && wire.target.action == action && wire.target.name.as_deref() == Some(name))
                .then_some((o.request_id, wire))
        });
        let (id, wire) = requests
            .next()
            .with_context(|| format!("no {action:?} for {name} at {path}"))?;
        ensure!(
            requests.next().is_none() && self.success(id),
            "expected one successful {action:?} for {name} at {path}"
        );
        ensure!(
            wire.purge_query == (action == PurgeTable).then_some(PurgeQuery::True),
            "wrong purge query for {action:?} at {path}"
        );
        if let Some(uuid) = uuid {
            self.check_uuid(id, uuid)?;
        }
        Ok(wire)
    }

    pub fn require_cascade_drop(&self, object: &Object, uuid: Uuid) -> Result<()> {
        let path = object.path();
        let list = self.listing(&object.ns.path(object.kind), false)?;
        let ids = self.loads(object, uuid, list)?;
        let mut drops = self
            .arrivals()
            .filter(|(_, method, p)| *method == "DELETE" && *p == path);
        let (o, _, _) = drops
            .next()
            .with_context(|| format!("missing DELETE {path}"))?;
        let expected = if object.kind == "tables" {
            CatalogWireAction::DropTable
        } else {
            CatalogWireAction::DropView
        };
        ensure!(
            drops.next().is_none()
                && self.success(o.request_id)
                && ids.iter().all(|&id| id < o.request_id)
                && o.wire
                    .as_ref()
                    .is_some_and(|w| w.target.action == expected && w.purge_query.is_none()),
            "inexact CASCADE deletion at {path}"
        );
        Ok(())
    }
}
