// SPDX-License-Identifier: Apache-2.0

// Inspect private observation identity independently of the caller's table binding.
use super::*;
use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
use novarocks_resource_api::stop::StopSource;

fn context() -> Context {
    Context::try_new(
        std::time::Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        OperationIdentity::Statement(ConnectorIdentity::new("reader", vec![]).unwrap()),
    )
    .unwrap()
}
fn store(id: u8, settings: &[(&str, &str)]) -> Metastore {
    let mut props = BTreeMap::from([(
        "hive.metastore.uri".to_owned(),
        "thrift://localhost:9083".to_owned(),
    )]);
    for (k, v) in settings {
        props.insert(k.to_string(), v.to_string());
    }
    let config = crate::properties::Config::parse(&props, true).unwrap();
    Metastore::new(
        Runtime::from_bytes([id; 16]),
        config.cache,
        config.client.unwrap(),
    )
}
async fn databases(client: &Metastore, r: &Context, reply: &'static str) -> Vec<String> {
    client
        .one(
            r,
            (),
            |l| &l.databases,
            |_| true,
            move |_, _, ()| async move { Ok(vec![reply.into()]) },
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn request_cache_is_bound_to_the_installation_and_original_scope() {
    let a = store(1, &[]);
    let b = store(2, &[]);
    let r = context();
    assert_eq!(databases(&a, &r, "first").await, ["first"]);
    assert_eq!(databases(&a, &r.clone(), "second").await, ["first"]);
    assert_eq!(databases(&b, &r, "other").await, ["other"]);
    assert_eq!(databases(&a, &context(), "next").await, ["next"]);
    assert_eq!(
        databases(&a, &r.after_external_effect(), "fresh").await,
        ["fresh"]
    );
}
