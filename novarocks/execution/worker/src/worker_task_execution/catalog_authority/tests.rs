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

use super::*;
use novarocks_connector_types::{CatalogName, CatalogVersion};
use novarocks_proto::catalog::{
    CatalogHandles, CatalogSet, NodeExecutionCatalogAssignment as WireAssignment,
    node_execution_catalog_assignment::Mode,
};
use novarocks_rpc_codec::domain::{MANAGED_CATALOG_DOMAIN_TAG, WireContent};
use std::sync::atomic::{AtomicUsize, Ordering};

fn handle(name: &str, version: u8) -> CatalogHandle {
    CatalogHandle::new(
        CatalogName::try_from_canonical(name).unwrap(),
        CatalogVersion::from_bytes([version; 32]),
    )
}

#[test]
fn catalog_assignment_mode_must_match_the_local_deployment() {
    let static_assignment = WireContent::new(
        MANAGED_CATALOG_DOMAIN_TAG,
        WireAssignment {
            mode: Some(Mode::StaticHandles(CatalogHandles::default())),
        },
    );
    let incumbent = WireContent::new(b"incumbent-test", CatalogSet::default());
    assert!(CatalogInstallation::decode(&incumbent, None).is_ok());
    assert!(CatalogInstallation::decode(&static_assignment, None).is_err());
    assert!(CatalogInstallation::decode(&incumbent, Some(CatalogManagementMode::Static)).is_err());
    assert!(
        CatalogInstallation::decode(&static_assignment, Some(CatalogManagementMode::DevMemory))
            .is_err()
    );
    let binding =
        CatalogInstallation::decode(&static_assignment, Some(CatalogManagementMode::Static))
            .unwrap();
    assert!(binding.authority().unwrap().handles.is_empty());
}

#[test]
fn a_task_rejects_neighbour_catalog_and_wrong_generation_before_storage_resolve() {
    struct CountingResolver(Arc<AtomicUsize>);
    impl ConnectorStorageResolver for CountingResolver {
        fn resolve_vended_s3(
            &self,
            _request: &StorageAccessRequest,
        ) -> Result<ResolvedVendedS3Access, ConnectorError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "test resolver reached",
            ))
        }
    }
    let alpha = handle("alpha", 1);
    let calls = Arc::new(AtomicUsize::new(0));
    let resolver = TaskCatalogStorageResolver {
        handles: Arc::from([alpha.clone()]),
        node_execution: Arc::new(CountingResolver(Arc::clone(&calls))),
    };
    let request = |owner| {
        StorageAccessRequest::try_new(
            owner,
            novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
            "s3://bucket/table/file.parquet",
        )
        .unwrap()
    };
    assert!(
        resolver
            .resolve_vended_s3(&request(handle("beta", 1)))
            .is_err()
    );
    assert!(
        resolver
            .resolve_vended_s3(&request(handle("alpha", 2)))
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        resolver
            .resolve_vended_s3(&request(alpha))
            .unwrap_err()
            .to_string()
            .contains("test resolver reached")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn a_layout_only_fragment_checks_its_catalog_before_opening_the_layout() {
    use novarocks_connector_api::{
        ConnectorWriteLayoutRecipeCompiler, PureConnectorManifestEntry,
        PureConnectorProgramCatalog, PureConnectorProgramDefinition,
    };
    use novarocks_physical_plan::testkit::{
        constant_fixture::ConstantFixture,
        router_writer::{RouterWriterShape, finish_router_writer_plan},
    };

    use novarocks_connector_types::{ConnectorWriteLayoutRecipeDraft, PureConnectorCompileError};
    use novarocks_local_compiler::{
        compile_fragment,
        testkit::{self, writer::FixtureControl},
        validate_fragment_connectors,
    };
    use novarocks_physical_plan::*;
    use novarocks_scalar_types::PureCompileControl;
    use std::collections::BTreeMap;
    struct LayoutPort;
    impl ConnectorWriteLayoutRecipeCompiler for LayoutPort {
        type Error = ConnectorError;
        fn compile_private(
            &self,
            draft: &ConnectorWriteLayoutRecipeDraft,
            _: &dyn PureCompileControl,
        ) -> Result<ConnectorWriteLayoutRecipeDraft, PureConnectorCompileError<ConnectorError>>
        {
            Ok(draft.clone())
        }
    }

    let mut constants = ConstantFixture::new();
    let plan =
        finish_router_writer_plan(RouterWriterShape::PartitionAffinity, &mut constants).unwrap();
    let (&(id, node), recipe) = plan.write_layouts().first_key_value().unwrap();
    let fragment = plan.fragments()[&id].clone();
    let input = FragmentPackageInput {
        version: plan.version(),
        constants: constants.for_fragment(&fragment),
        cuts: fragment_cuts(&plan, id).unwrap(),
        fragment,
        result: None,
        parameters: Default::default(),
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        layouts: BTreeMap::from([(node, recipe.clone())]),
    };
    let package = |input| {
        FragmentPackage::try_new(
            input,
            novarocks_local_compiler::testkit::ADMISSION,
            &FixtureControl,
        )
    };
    let valid = package(input).unwrap();
    let connector = recipe.binding().connector_name().clone();
    let catalog = PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(connector.clone(), false, false).with_write_layout()],
        vec![
            PureConnectorProgramDefinition::new(connector, None, None)
                .with_write_layout(Arc::new(LayoutPort)),
        ],
        &FixtureControl,
    )
    .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(valid), &catalog, &FixtureControl).unwrap();
    let program = compile_fragment(
        validated,
        &novarocks_execution_testkit::rand_subset(),
        novarocks_local_compiler::LocalCompileOptions {
            root_sink_dop: None,
            ..testkit::options()
        },
        &FixtureControl,
    )
    .unwrap();

    assert!(program.write_recipes().is_empty());
    let handles = compiled_task_catalogs(&program);
    let expected = recipe.binding().catalog_handle();
    assert_eq!(&*handles, std::slice::from_ref(expected));

    let mut version = *expected.version().as_bytes();
    version[0] ^= 1;
    let stale = CatalogHandle::new(
        expected.catalog_name().clone(),
        CatalogVersion::from_bytes(version),
    );
    let attempts = AtomicUsize::new(0);
    let resolve = |handle: &CatalogHandle| {
        attempts.fetch_add(1, Ordering::SeqCst);
        handle == expected
    };
    for installed in [Arc::from([]), Arc::from([stale])] {
        let authority = CatalogAuthority {
            mode: CatalogManagementMode::Static,
            handles: installed,
        };
        assert!(authority.validate_task_catalogs(&handles, resolve).is_err());
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    let authority = CatalogAuthority {
        mode: CatalogManagementMode::Static,
        handles: Arc::clone(&handles),
    };
    assert!(
        authority
            .validate_task_catalogs(&handles, |_| false)
            .is_err()
    );
    authority.validate_task_catalogs(&handles, resolve).unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}
