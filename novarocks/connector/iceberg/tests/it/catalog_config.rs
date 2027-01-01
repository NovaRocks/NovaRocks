// SPDX-License-Identifier: Apache-2.0

use novarocks_iceberg::catalog_config::{
    DYNAMIC_FILTERING_WAIT_TIMEOUT, IcebergCatalogDeploymentSettings,
    IcebergCatalogMaintenanceConfig, IcebergDeploymentText, REFRESH_MAX_SNAPSHOTS,
    REFRESH_SNAPSHOT_RETENTION, parse_catalog_configuration, prepare_rest_deployment_configuration,
};

#[test]
fn refresh_expiry_validates_properties_and_deployment_at_load_time() {
    let defaults = IcebergCatalogMaintenanceConfig::from_properties(&[]).unwrap();
    assert_eq!(defaults.refresh_snapshot_retention_ms, 14_400_000);
    assert_eq!(defaults.refresh_max_snapshots_to_expire, 200);
    for (duration, batch, expected) in [
        ("0s", "0", Some((0, 0))),
        ("499us", "2147483647", Some((0, 2147483647))),
        ("500us", "1", Some((1, 1))),
        ("4h", "200", Some((14400000, 200))),
        ("-1s", "1", None),
        ("4h", "-1", None),
        ("4h", "2147483648", None),
        ("1day", "0", None),
        ("9223372036854777856ms", "1", None),
    ] {
        let properties = [
            (REFRESH_SNAPSHOT_RETENTION.into(), duration.into()),
            (REFRESH_MAX_SNAPSHOTS.into(), batch.into()),
        ];
        let project = |cfg: IcebergCatalogMaintenanceConfig| {
            (
                cfg.refresh_snapshot_retention_ms,
                cfg.refresh_max_snapshots_to_expire,
            )
        };
        assert_eq!(
            IcebergCatalogMaintenanceConfig::from_properties(&properties)
                .ok()
                .map(project),
            expected,
            "{duration} {batch}"
        );
        let mut config = prepare_rest_deployment_configuration(
            IcebergDeploymentText {
                value: "https://lake.example",
                sensitive: false,
            },
            None,
        )
        .unwrap();
        let before = config.session_defaults();
        let result = config.apply_deployment_settings(IcebergCatalogDeploymentSettings {
            refresh_snapshot_retention: Some(duration),
            refresh_max_snapshots_to_expire: Some(batch),
            ..Default::default()
        });
        assert_eq!(
            result.ok().map(|_| project(config.maintenance)),
            expected,
            "{duration} {batch}"
        );
        assert_eq!(before, config.session_defaults());
    }
}

#[test]
fn dynamic_filter_wait_validates_properties_and_deployment_at_load_time() {
    for (wait, expected) in [
        (None, Some(1_000)),
        (Some("0s"), Some(0)),
        (Some("499us"), Some(0)),
        (Some("500us"), Some(1)),
        (Some("1.5s"), Some(1_500)),
        (Some("20s"), Some(20_000)),
        (Some("1h"), Some(3_600_000)),
        (Some("-1s"), None),
        (Some("1"), None),
        (Some("1second"), None),
        (Some("9223372036854777856ms"), None),
    ] {
        let mut properties = vec![
            ("iceberg.catalog.type".to_owned(), "rest".to_owned()),
            ("uri".to_owned(), "https://lake.example".to_owned()),
        ];
        properties
            .extend(wait.map(|text| (DYNAMIC_FILTERING_WAIT_TIMEOUT.to_owned(), text.to_owned())));
        let parsed = parse_catalog_configuration("lake", &properties);
        assert_eq!(
            parsed.ok().and_then(|config| config
                .session
                .dynamic_filtering_wait_timeout
                .rounded_millis()),
            expected,
            "{wait:?}"
        );
        let mut config = prepare_rest_deployment_configuration(
            IcebergDeploymentText {
                value: "https://lake.example",
                sensitive: false,
            },
            None,
        )
        .unwrap();
        let applied = config.apply_deployment_settings(IcebergCatalogDeploymentSettings {
            dynamic_filtering_wait_timeout: wait,
            ..Default::default()
        });
        assert_eq!(
            applied.ok().and_then(|()| config
                .session
                .dynamic_filtering_wait_timeout
                .rounded_millis()),
            expected,
            "{wait:?}"
        );
    }
}

mod s3 {
    use novarocks_cluster_types::ClusterRole;
    use novarocks_fs::AliyunEcsStorageScope;
    use novarocks_iceberg::catalog_config::{
        EcsStorageScopes, S3DeploymentAuthority, S3DeploymentInput, prepare_s3_deployment,
    };

    fn inputs() -> S3DeploymentInput<'static> {
        S3DeploymentInput {
            role: ClusterRole::Coordinator,
            enabled: true,
            vended: false,
            rest_signing: false,
            endpoint: None,
            region: None,
            path_style_access: None,
            cross_region_access: None,
            protocol: None,
            auth_type: None,
            iam_role: None,
            role_session_name: None,
            external_id: None,
            sts_endpoint: None,
            sts_region: None,
            access_key: None,
            secret_key: None,
            session_token: None,
            credential_source: None,
            role_name: None,
            ecs_scopes: None,
        }
    }

    #[test]
    fn admits_a_static_pair_without_inventing_an_endpoint() {
        let local = prepare_s3_deployment(S3DeploymentInput {
            access_key: Some("configured-access"),
            secret_key: Some("configured-secret"),
            session_token: Some("configured-session"),
            region: Some("us-west-2"),
            ..inputs()
        })
        .unwrap()
        .unwrap();
        assert_eq!(local.endpoint(), None);
        assert_eq!(local.region(), Some("us-west-2"));
        assert!(!local.path_style_access());
        let S3DeploymentAuthority::Static(key) = local.authority() else {
            panic!("expected the configured static pair");
        };
        assert_eq!(key.access_key_id.expose_secret(), "configured-access");
        assert_eq!(
            key.session_token.as_ref().unwrap().expose_secret(),
            "configured-session"
        );
    }

    #[test]
    fn rejects_partial_static_credentials_and_conflicting_sources() {
        for (input, key) in [
            (
                S3DeploymentInput {
                    access_key: Some("private-access"),
                    ..inputs()
                },
                "s3.aws-secret-key",
            ),
            (
                S3DeploymentInput {
                    vended: true,
                    access_key: Some("private-access"),
                    ..inputs()
                },
                "iceberg.rest-catalog.vended-credentials-enabled",
            ),
            (
                S3DeploymentInput {
                    credential_source: Some("aliyun-ecs-ram-role"),
                    secret_key: Some("private-secret"),
                    ..inputs()
                },
                "s3.aws-secret-key",
            ),
        ] {
            let error = prepare_s3_deployment(input).err().unwrap();
            assert_eq!(error.property_key(), key);
            assert!(!error.to_string().contains("private-"));
        }
    }

    #[test]
    fn binds_only_the_frozen_scope_for_the_local_role() {
        let scopes = EcsStorageScopes {
            metadata: AliyunEcsStorageScope::try_new(&["s3://bucket/metadata/".into()]).unwrap(),
            data: AliyunEcsStorageScope::try_new(&["s3://bucket/data/".into()]).unwrap(),
        };
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let deployment = prepare_s3_deployment(S3DeploymentInput {
                role,
                credential_source: Some("aliyun-ecs-ram-role"),
                role_name: Some("test-role"),
                ecs_scopes: Some(&scopes),
                ..inputs()
            })
            .unwrap()
            .unwrap();
            let S3DeploymentAuthority::Ecs(ecs) = deployment.authority() else {
                panic!("expected the configured ECS role");
            };
            assert_eq!(ecs.scope_prefixes(), scopes.for_role(role).prefixes());
        }
    }

    #[test]
    fn chooses_local_s3_identity_before_any_credential_lookup() {
        use S3DeploymentAuthority as Authority;
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let prepare = |auth_type| {
                prepare_s3_deployment(S3DeploymentInput {
                    role,
                    auth_type,
                    role_session_name: Some("session"),
                    ..inputs()
                })
                .unwrap()
                .unwrap()
            };
            assert!(matches!(prepare(None).authority(), Authority::DefaultChain));
            assert!(matches!(
                prepare(Some("anonymous")).authority(),
                Authority::Anonymous
            ));
            assert!(matches!(
                prepare(Some("WEB_IDENTITY")).authority(),
                Authority::WebIdentity
            ));
            let assumed = prepare_s3_deployment(S3DeploymentInput {
                role,
                auth_type: Some("IAM_ROLE"),
                iam_role: Some("arn:aws:iam::123456789012:role/test"),
                access_key: Some("base"),
                secret_key: Some("secret"),
                external_id: Some("external"),
                sts_region: Some("us-west-2"),
                ..inputs()
            })
            .unwrap()
            .unwrap();
            let Authority::AssumeRole {
                session_name,
                base,
                external_id,
                sts_region,
                ..
            } = assumed.authority()
            else {
                panic!("expected AssumeRole")
            };
            assert_eq!(session_name, "trino-filesystem");
            assert_eq!(base.as_ref().unwrap().access_key_id.expose_secret(), "base");
            assert_eq!(external_id.as_deref(), Some("external"));
            assert_eq!(sts_region.as_deref(), Some("us-west-2"));
        }
    }

    #[test]
    fn rejects_ambiguous_s3_identities_without_disclosing_values() {
        for input in [
            S3DeploymentInput {
                auth_type: Some("IAM_ROLE"),
                ..inputs()
            },
            S3DeploymentInput {
                iam_role: Some("private-role"),
                ..inputs()
            },
            S3DeploymentInput {
                auth_type: Some("WEB_IDENTITY"),
                external_id: Some("private-external"),
                ..inputs()
            },
            S3DeploymentInput {
                auth_type: Some("ANONYMOUS"),
                sts_endpoint: Some("private-sts"),
                ..inputs()
            },
            S3DeploymentInput {
                auth_type: Some("private-type"),
                ..inputs()
            },
        ] {
            let error = prepare_s3_deployment(input).err().unwrap();
            assert!(!error.to_string().contains("private-"));
        }
    }
}

#[test]
fn glue_configuration_defers_credential_lookup_and_never_persists_secrets() {
    use novarocks_iceberg::catalog_config::{
        IcebergCatalogKind, prepare_glue_deployment_configuration,
    };
    let parse = |key: &'static str, value: &'static str| {
        prepare_glue_deployment_configuration(|name| {
            let value = match name {
                "hive.metastore.glue.aws-access-key" => "secret-id",
                "hive.metastore.glue.aws-secret-key" => "secret-value",
                "hive.metastore.glue.external-id" => "secret-tenant",
                k if k == key => value,
                _ => return None,
            };
            Some(IcebergDeploymentText {
                value,
                sensitive: true,
            })
        })
    };
    let attempts = "hive.metastore.glue.max-error-retries";
    let config = parse(attempts, "0").unwrap();
    assert_eq!(config.kind, IcebergCatalogKind::Glue);
    assert!(!format!("{config:?} {:?}", config.properties).contains("secret-"));
    for (key, value) in [
        (attempts, "-1"),
        ("hive.metastore.glue.max-connections", "0"),
        ("iceberg.metadata.parallelism", "0"),
        ("iceberg.glue.cache-table-metadata", "invalid"),
        (
            "hive.metastore.glue.sts.endpoint",
            "https://user:password@example.org",
        ),
    ] {
        assert_eq!(parse(key, value).unwrap_err(), key);
    }
    assert_eq!(
        parse("hive.metastore.glue.endpoint-url", "http://localhost:5000").unwrap_err(),
        "hive.metastore.glue.region"
    );
}

#[test]
fn catalog_cache_defaults_apply_to_both_static_profiles_and_only_select_memory_on_fe() {
    use novarocks_cluster_types::ClusterRole::{Coordinator, Worker};
    use novarocks_iceberg::catalog_config::{
        IcebergCacheConfig, IcebergCachePolicy, IcebergCatalogKind,
        declarations::{
            FS_CACHE_ENABLED, METADATA_CACHE_ENABLED, digest_defaults, normalize_definition_literal,
        },
    };

    let defaults = IcebergCacheConfig::parse(|_| None).unwrap();
    for has_disk in [false, true] {
        assert_eq!(
            defaults.select(Coordinator, has_disk).unwrap(),
            IcebergCachePolicy::MetadataMemory
        );
        assert_eq!(
            defaults.select(Worker, has_disk).unwrap(),
            IcebergCachePolicy::Direct
        );
    }
    for kind in [IcebergCatalogKind::Rest, IcebergCatalogKind::Hive] {
        let digest = digest_defaults(Some(kind), false, Default::default())
            .collect::<std::collections::BTreeMap<_, _>>();
        let flags = IcebergCacheConfig::parse(|key| digest.get(key).copied()).unwrap();
        assert_eq!(flags, defaults);
        for (key, literal) in [
            (FS_CACHE_ENABLED, "False"),
            (METADATA_CACHE_ENABLED, "TRUE"),
        ] {
            assert_eq!(
                normalize_definition_literal(key, literal).unwrap(),
                digest[key]
            );
            assert!(IcebergCacheConfig::parse(|name| (name == key).then_some("1")).is_err());
        }
    }
    let disabled =
        IcebergCacheConfig::parse(|key| (key == METADATA_CACHE_ENABLED).then_some("false"))
            .unwrap();
    assert_ne!(disabled, defaults);
    for role in [Coordinator, Worker] {
        for has_disk in [false, true] {
            assert_eq!(
                disabled.select(role, has_disk).unwrap(),
                IcebergCachePolicy::Direct
            );
        }
        for metadata in ["true", "false"] {
            let disk = IcebergCacheConfig::parse(|key| {
                Some(if key == FS_CACHE_ENABLED {
                    "true"
                } else {
                    metadata
                })
            })
            .unwrap();
            assert!(
                disk.select(role, false)
                    .unwrap_err()
                    .contains(FS_CACHE_ENABLED)
            );
            assert_eq!(disk.select(role, true).unwrap(), IcebergCachePolicy::Disk);
        }
    }
}

#[tokio::test]
async fn disk_cache_requires_support_at_each_static_and_development_binding() {
    use novarocks_connector_api::connector::{
        CatalogScopeIdentity, ConnectorControlRoleBindingFactory,
        ConnectorExecutionRoleBindingFactory, ConnectorMaterializationErrorClass,
        MaterializationContext,
    };
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogProperties, CatalogProperty, CatalogVersion,
        ConnectorName,
    };
    use novarocks_fs::{
        FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
    };
    use novarocks_iceberg::access_binding::IcebergReadBinding;
    use novarocks_iceberg::catalog_config::{IcebergCacheConfig, declarations::FS_CACHE_ENABLED};
    use novarocks_iceberg::resources::{
        IcebergCatalogRuntime, IcebergExecutionResources, IcebergMetadataResources,
    };
    use novarocks_iceberg::role_binding::{
        IcebergControlCatalogDeployment, IcebergControlRoleBindingFactory,
        IcebergExecutionCatalogDeployment, IcebergExecutionRoleBindingFactory,
    };
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let runtime = tokio::runtime::Handle::current();
    let access = || {
        IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.clone())),
            TokioRefreshExecutor::shared(runtime.clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.clone())),
        )
    };
    for deployed in [true, false] {
        let handle = CatalogHandle::new(
            CatalogName::parse("lake").unwrap(),
            CatalogVersion::from_bytes([9; 32]),
        );
        let mut fe = IcebergControlRoleBindingFactory::new(
            IcebergMetadataResources::new(access(), runtime.clone()),
            NonZeroUsize::MIN,
        );
        let mut be = IcebergExecutionRoleBindingFactory::new(
            IcebergExecutionResources::new(
                access(),
                access(),
                IcebergCatalogRuntime::new(runtime.clone()),
            ),
            Default::default(),
        );
        let uri = "https://catalog.invalid";
        let properties = if deployed {
            let cache =
                IcebergCacheConfig::parse(|key| (key == FS_CACHE_ENABLED).then_some("true"))
                    .unwrap();
            let configuration = prepare_rest_deployment_configuration(
                IcebergDeploymentText {
                    value: uri,
                    sensitive: false,
                },
                None,
            )
            .unwrap();
            fe = fe.with_static_catalogs(
                [(
                    handle.clone(),
                    Arc::new(IcebergControlCatalogDeployment {
                        access_control: Arc::new(novarocks_access_control_rules::AllowAll),
                        configuration,
                        cache,
                        rest_access: None,
                        storage: None,
                    }),
                )]
                .into(),
            );
            be = be.with_static_catalogs(
                [(
                    handle.clone(),
                    IcebergExecutionCatalogDeployment {
                        cache,
                        storage: None,
                        parquet_use_column_index: true,
                    },
                )]
                .into(),
            );
            Vec::new()
        } else {
            vec![
                CatalogProperty::new(FS_CACHE_ENABLED, "true").unwrap(),
                CatalogProperty::new("iceberg.catalog.type", "rest").unwrap(),
                CatalogProperty::new("uri", uri).unwrap(),
            ]
        };
        let connector = ConnectorName::parse("iceberg").unwrap();
        let definition =
            CatalogProperties::new(handle.clone(), connector.clone(), 1, properties, Vec::new())
                .unwrap();
        let normalized = fe.normalize_and_validate(definition).unwrap();
        let catalog = fe.open_catalog(CatalogScopeIdentity::new(
            connector,
            handle.catalog_name().clone(),
            uuid::Uuid::now_v7(),
        ));
        let fe_error = catalog
            .materialize(
                normalized.clone(),
                MaterializationContext::new(Instant::now() + Duration::from_secs(5)),
            )
            .await
            .err()
            .expect("FE requires disk support");
        let be_error = be
            .bind(&normalized)
            .err()
            .expect("BE requires disk support");
        for error in [fe_error, be_error] {
            assert_eq!(
                error.class(),
                ConnectorMaterializationErrorClass::InvalidDefinition
            );
            assert!(
                error.detail().contains(FS_CACHE_ENABLED),
                "{}",
                error.detail()
            );
        }
    }
}

mod rest_sessions {
    use novarocks_cluster_types::ClusterRole;
    use novarocks_iceberg::catalog_config::{
        IcebergDeploymentText, IcebergHmsDeploymentError, IcebergOAuth2DeploymentInput,
        IcebergRestDeploymentAuthentication, IcebergRestDeploymentInput,
        IcebergRestDeploymentPreflightError as Error, prepare_hms_deployment_configuration,
        prepare_role_rest_deployment_configuration as prepare,
    };

    fn inputs(server_uri: Option<&str>) -> IcebergRestDeploymentInput<'_> {
        IcebergRestDeploymentInput {
            role: ClusterRole::Coordinator,
            uri: Some(IcebergDeploymentText {
                value: "https://initial.example/api/iceberg",
                sensitive: false,
            }),
            warehouse: None,
            prefix: None,
            http_headers: None,
            server_routing_headers: None,
            allowed_credential_origins: Default::default(),
            session: Some("USER"),
            session_timeout: None,
            vended_credentials_enabled: false,
            authentication: IcebergRestDeploymentAuthentication::OAuth2(
                IcebergOAuth2DeploymentInput {
                    credential: Some("client:private-secret"),
                    token: Some("private-token"),
                    server_uri: server_uri.map(|value| IcebergDeploymentText {
                        value,
                        sensitive: true,
                    }),
                    ..Default::default()
                },
            ),
        }
    }

    #[test]
    fn relative_token_paths_preserve_each_catalog_base_and_absolute_endpoints_do_not_move() {
        for (configured, initial, effective) in [
            (None, None, "https://effective.example/v2/v1/oauth/tokens"),
            (
                Some("private-path/tokens/"),
                Some("https://initial.example/api/iceberg/private-path/tokens"),
                "https://effective.example/v2/private-path/tokens",
            ),
            (
                Some("https://issuer.example/private-path/tokens"),
                Some("https://issuer.example/private-path/tokens"),
                "https://issuer.example/private-path/tokens",
            ),
        ] {
            let deployment = prepare(inputs(configured)).unwrap();
            let diagnostics = format!("{deployment:?}");
            assert!(!diagnostics.contains("private-"));
            let oauth = deployment.access.oauth2().unwrap();
            assert_eq!(oauth.server_uri_is_private(), configured.is_some());
            assert_eq!(oauth.server_uri().map(|uri| uri.as_str()), initial);
            assert_eq!(
                oauth
                    .server_uri_for("https://effective.example/v2/")
                    .unwrap()
                    .as_str(),
                effective
            );
            assert!(oauth.identity().credential().is_some());
            assert!(oauth.identity().token().is_some());
        }
    }

    #[test]
    fn invalid_token_request_targets_are_rejected_without_their_values() {
        for endpoint in [
            "/private-path/token",
            "//private-host/token",
            "ftp://private-host/token",
            "invalid private-path",
            "https://private-user@host/token",
            "token#private-fragment",
        ] {
            let error = prepare(inputs(Some(endpoint))).unwrap_err();
            assert_eq!(error, Error::InvalidOAuthServerUri);
            assert_eq!(
                error.property_key(),
                "iceberg.rest-catalog.oauth2.server-uri"
            );
            assert!(!error.to_string().contains("private-"));
        }
    }

    #[test]
    fn rest_cache_duration_uses_airlift_milliseconds_with_no_positive_minimum() {
        for (timeout, expected) in [("499us", 0), ("500us", 1), ("1.5h", 5_400_000)] {
            let mut input = inputs(None);
            input.session_timeout = Some(timeout);
            assert_eq!(
                prepare(input).unwrap().access.session_timeout_ms(),
                expected
            );
        }
        for timeout in ["-1ns", "9223372036854777856ms"] {
            let mut input = inputs(None);
            input.session_timeout = Some(timeout);
            assert_eq!(prepare(input).unwrap_err(), Error::InvalidSessionTimeout);
        }
    }

    #[test]
    fn user_sessions_allow_rest_file_delegation_and_leave_hive_authentication_unchanged() {
        assert_eq!(
            prepare_hms_deployment_configuration(|key| (key
                == "hive.metastore.authentication.type")
                .then_some(novarocks_iceberg::catalog_config::IcebergDeploymentText {
                    value: "USER",
                    sensitive: false
                }))
            .unwrap_err(),
            IcebergHmsDeploymentError::UnsupportedAuthentication
        );
        let mut input = inputs(None);
        input.vended_credentials_enabled = true;
        assert!(prepare(input).unwrap().access.vended_credentials_enabled());
    }
}
