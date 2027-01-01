// SPDX-License-Identifier: Apache-2.0

//! Exercise slot identity, retained size and statement ownership without
//! relying on external LIST timing or exposing cache internals to the engine.
use super::*;
use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
use novarocks_resource_api::stop::StopSource;

fn request() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        OperationIdentity::Statement(ConnectorIdentity::new("reader", vec![]).unwrap()),
    )
    .unwrap()
}

fn settings() -> FileCacheSettings {
    let props = BTreeMap::from([
        (
            "hive.metastore.uri".to_owned(),
            "thrift://localhost:9083".to_owned(),
        ),
        (
            "hive.file-status-cache-tables".to_owned(),
            "sales.*".to_owned(),
        ),
        (
            "hive.file-status-cache.excluded-tables".to_owned(),
            "sales.private".to_owned(),
        ),
    ]);
    crate::properties::Config::parse(&props, true)
        .unwrap()
        .file_cache
}

fn cache(id: u8, settings: FileCacheSettings) -> DirectoryCache {
    DirectoryCache::new(ConnectorControlRuntimeId::from_bytes([id; 16]), settings)
}

fn table(name: &str) -> SchemaTableName {
    SchemaTableName::try_new("sales", name).unwrap()
}

fn miss(lookup: Lookup) -> Load {
    let Lookup::Miss(load) = lookup else {
        panic!("expected a new listing")
    };
    load
}

fn hit(lookup: Lookup) -> Arc<Complete> {
    let Lookup::Hit(files) = lookup else {
        panic!("expected a cached listing")
    };
    files
}

const RAW: &str = "s3://one/orders//new/";
const OTHER: &str = "s3://one/orders/new/";

#[tokio::test(start_paused = true)]
async fn expiration_and_exclusion_leave_the_original_statement_independent() {
    let mut config = settings();
    config.ttl = Duration::from_secs(2);
    let a = cache(1, config.clone());
    let b = cache(2, config);
    let stmt = request();
    let private = table("private");
    let orders = table("orders");
    miss(a.lookup(&stmt, &private, RAW, true)).finish(true);
    hit(a.lookup(&stmt.clone(), &private, RAW, true));
    miss(a.lookup(&request(), &private, RAW, true));
    miss(b.lookup(&stmt, &private, RAW, true));
    miss(a.lookup(&stmt, &orders, RAW, true)).finish(true);
    miss(b.lookup(&stmt, &orders, RAW, true));
    let second = request();
    tokio::time::advance(Duration::from_secs(1)).await;
    let before = hit(a.lookup(&second, &orders, RAW, true));
    tokio::time::advance(Duration::from_secs(1)).await;
    miss(a.lookup(&request(), &orders, RAW, true));
    let promoted = hit(a.lookup(&second, &orders, RAW, true));
    assert!(Arc::ptr_eq(&before, &promoted));
    hit(a.lookup(&stmt, &orders, RAW, true));
}

#[test]
fn location_invalidation_distinguishes_raw_prefixes_and_covers_both_depths() {
    let c = cache(1, settings());
    let orders = table("orders");
    let other_table = table("items");
    let others = [OTHER, "s3a://one/orders//new/", "s3://two/orders//new/"];
    for path in others.into_iter().chain([RAW]) {
        miss(c.lookup(&request(), &orders, path, true)).finish(true);
    }
    miss(c.lookup(&request(), &orders, RAW, false)).finish(true);
    miss(c.lookup(&request(), &other_table, RAW, true)).finish(true);
    c.invalidate_location("sales", "orders", "s3://one/orders//new");
    for recursive in [true, false] {
        miss(c.lookup(&request(), &orders, RAW, recursive));
    }
    for path in others {
        hit(c.lookup(&request(), &orders, path, true));
    }
    c.invalidate_table("sales", "orders");
    for path in others {
        miss(c.lookup(&request(), &orders, path, true));
    }
    hit(c.lookup(&request(), &other_table, RAW, true));
    c.invalidate_all();
    miss(c.lookup(&request(), &other_table, RAW, true));
}

#[test]
fn a_revoked_loader_cannot_publish_before_or_after_its_replacement() {
    let orders = table("orders");
    for old_first in [true, false] {
        let c = cache(1, settings());
        let lookup = || c.lookup(&request(), &orders, RAW, true);
        let old = miss(lookup());
        c.invalidate_location("sales", "orders", RAW);
        let fresh = miss(lookup());
        if old_first {
            old.finish(false);
            miss(lookup());
            fresh.finish(true);
        } else {
            fresh.finish(true);
            old.finish(false);
        }
        assert!(hit(lookup()).checked_absence);
        let pending = miss(c.lookup(&request(), &orders, OTHER, true));
        c.invalidate_table("sales", "orders");
        pending.finish(true);
        miss(c.lookup(&request(), &orders, OTHER, true));
    }
}

#[test]
fn both_byte_budgets_evict_the_least_recently_used_directory() {
    let orders = table("orders");
    let root = "s3://one/a/";
    let bytes = Key {
        table: orders.clone(),
        root: root.into(),
        recursive: false,
    }
    .retained();
    for shared in [true, false] {
        let stmt = request();
        let mut config = settings();
        config.query_bytes = if shared { 0 } else { bytes * 2 };
        config.shared_bytes = if shared { bytes * 2 } else { 0 };
        let c = cache(1, config);
        let lookup = |path| c.lookup(&stmt, &orders, path, false);
        miss(lookup(root)).finish(true);
        miss(lookup("s3://one/b/")).finish(true);
        hit(lookup(root));
        miss(lookup("s3://one/c/")).finish(true);
        hit(lookup(root));
        hit(lookup("s3://one/c/"));
        miss(lookup("s3://one/b/"));
        let old = miss(lookup("s3://one/d/"));
        miss(lookup("s3://one/e/")).finish(true);
        miss(lookup("s3://one/f/")).finish(true);
        old.finish(true);
        miss(lookup("s3://one/d/"));
    }
}
