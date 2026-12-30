// SPDX-License-Identifier: Apache-2.0

mod wire;

use super::*;

#[test]
fn descriptor_binds_actual_endpoint_structured_target_and_local_policy() {
    let id = [9; 16];
    let table = CatalogTableName::new("db", "t");
    let source = CatalogPublicationRequest::DropTable {
        table: table.clone(),
        no_op_if_missing: false,
        purge: false,
        capture: None,
    }
    .freeze(id)
    .unwrap();
    let descriptor = PublicationDescriptor::catalog(
        id,
        source.targets(),
        source.request_bytes().to_vec(),
        source.attribution().clone(),
    )
    .unwrap();
    source.validate_descriptor(&descriptor).unwrap();
    for other in [
        CatalogPublicationRequest::DropView(table),
        CatalogPublicationRequest::DropNamespace {
            namespace: CatalogNamespaceName::new("db.t"),
            no_op_if_missing: false,
        },
        CatalogPublicationRequest::DropTable {
            table: CatalogTableName::new("db.t", ""),
            no_op_if_missing: false,
            purge: false,
            capture: None,
        },
    ] {
        let other = other.freeze(id);
        if let Ok(other) = other {
            assert!(other.validate_descriptor(&descriptor).is_err());
        }
    }
    let strict = CatalogPublicationRequest::DropNamespace {
        namespace: CatalogNamespaceName::new("db"),
        no_op_if_missing: false,
    }
    .freeze(id)
    .unwrap();
    let descriptor = PublicationDescriptor::catalog(
        id,
        strict.targets(),
        strict.request_bytes().to_vec(),
        strict.attribution().clone(),
    )
    .unwrap();
    let conditional = CatalogPublicationRequest::DropNamespace {
        namespace: CatalogNamespaceName::new("db"),
        no_op_if_missing: true,
    }
    .freeze(id)
    .unwrap();
    assert!(conditional.validate_descriptor(&descriptor).is_err());
}
