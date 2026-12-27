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

use std::collections::BTreeMap;

use novarocks_connector_types::{Bound, Domain, Range, TupleDomain};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::iceberg::spec::{Datum, PrimitiveType, SchemaRef, Type};
use crate::iceberg::{Error, ErrorKind, Result};
use crate::manifest::domain_projection::connector_native_datum;
use crate::typed_read::IcebergColumnHandle;

#[derive(Debug)]
pub(crate) enum DeleteCondition {
    AllRows,
    Never,
    /// Each column is a conjunction in the complete predicate. A column's
    /// domain retains the complete set of disjoint ranges and NULL.
    Fields(Box<[DeleteFieldCondition]>),
}

#[derive(Debug)]
pub(crate) struct DeleteFieldCondition {
    pub(crate) field_id: i32,
    pub(crate) primitive: PrimitiveType,
    pub(crate) integer_domain: Option<crate::scalar_integer_domain::ScalarIntegerDomain>,
    pub(crate) domain: Domain,
}

#[derive(Debug)]
pub(crate) struct IcebergDeleteConditionFact {
    pub(crate) table_uuid: Uuid,
    pub(crate) snapshot_id: i64,
    pub(crate) metadata_identity: String,
    pub(crate) partition_proof_digest: [u8; 32],
    pub(crate) digest: [u8; 32],
    pub(crate) condition: DeleteCondition,
    pub(crate) _retention:
        Option<novarocks_connector_api::connector::ConnectorPayloadRetentionGuard>,
}

/// Backing formed by the existing author below and by its canonical digest.
/// Counts come from the exact domains; these extents only invoice the original
/// request and cannot grant an allocation or impose a predicate size limit.
pub(crate) fn delete_seal_backing(
    schema: &SchemaRef,
    enforced: &TupleDomain<IcebergColumnHandle>,
    metadata_identity: &str,
    mut active: impl FnMut() -> std::result::Result<(), novarocks_connector_types::ConnectorError>,
) -> std::result::Result<u64, novarocks_connector_types::ConnectorError> {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_scalar_types::owned_resources::{btree, layout::arc_layout};
    use std::alloc::Layout;

    let overflow = || {
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg delete seal backing is unrepresentable",
        )
    };
    let Some(domains) = enforced.domains() else {
        return Ok(0);
    };
    let fact = arc_layout(Layout::new::<IcebergDeleteConditionFact>()).map_err(|_| overflow())?;
    let erased = arc_layout(Layout::new::<std::sync::Arc<IcebergDeleteConditionFact>>())
        .map_err(|_| overflow())?;
    let fields = Layout::array::<DeleteFieldCondition>(domains.len()).map_err(|_| overflow())?;
    let field_tree = btree::insertion_only::<i32, DeleteFieldCondition>(domains.len())
        .map_err(|_| overflow())?;
    let mut total = 0usize;
    let mut charge = |bytes| -> std::result::Result<(), ConnectorError> {
        total = total.checked_add(bytes).ok_or_else(overflow)?;
        Ok(())
    };
    charge(fact.size())?;
    charge(erased.size())?;
    charge(fields.size())?;
    charge(field_tree.request_bytes_upper_bound)?;
    charge(metadata_identity.len())?;
    for (column, domain) in domains {
        active()?;
        schema.field_by_id(column.base_field_id()).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg delete seal field is absent",
            )
        })?;
        let ranges = domain.values().ranges();
        charge(
            Layout::array::<Range>(ranges.len())
                .map_err(|_| overflow())?
                .size(),
        )?;
        let mut largest = 0;
        for range in ranges {
            active()?;
            // Both ends of a point share one payload.
            let bounds = match range.single_value() {
                Some(value) => [Some(value), None],
                None => [range.low().value(), range.high().value()],
            };
            for value in bounds.into_iter().flatten() {
                charge(value.payload_bytes())?;
                largest = largest.max(value.payload_bytes());
            }
        }
        // The digest encodes one endpoint at a time through a native copy.
        charge(largest)?;
        charge(largest)?;
    }
    u64::try_from(total).map_err(|_| overflow())
}

impl DeleteCondition {
    pub(crate) fn from_enforced(
        schema: &SchemaRef,
        enforced: &TupleDomain<IcebergColumnHandle>,
    ) -> Result<Self> {
        let Some(domains) = enforced.domains() else {
            return Ok(Self::Never);
        };
        let mut fields = BTreeMap::new();
        for (column, domain) in domains {
            if !column.is_base_column() {
                return Err(invalid("Filtered delete requires a bound base column"));
            }
            let field_id = column.base_field_id();
            let field = schema
                .as_struct()
                .field_by_id(field_id)
                .ok_or_else(|| invalid("Filtered delete field is absent from its source schema"))?;
            let Type::Primitive(primitive) = field.field_type.as_ref() else {
                return Err(invalid("Filtered delete field is not primitive"));
            };
            let integer_domain = column.scalar_integer_domain();
            if integer_domain.is_some_and(|declared| declared.value_type() != domain.value_type()) {
                return Err(invalid(
                    "Filtered delete domain differs from its declared scalar integer type",
                ));
            }
            for range in domain.values().ranges() {
                for value in [range.low(), range.high()]
                    .into_iter()
                    .filter_map(Bound::value)
                {
                    exact_datum(value, primitive)?;
                }
            }
            if domain.is_none() {
                return Ok(Self::Never);
            }
            if fields
                .insert(
                    field_id,
                    DeleteFieldCondition {
                        field_id,
                        primitive: primitive.clone(),
                        integer_domain,
                        domain: domain.clone(),
                    },
                )
                .is_some()
            {
                return Err(invalid("Filtered delete repeats one source field"));
            }
        }
        if fields.is_empty() {
            Ok(Self::AllRows)
        } else {
            Ok(Self::Fields(fields.into_values().collect()))
        }
    }

    pub(crate) fn digest(&self) -> Result<[u8; 32]> {
        let mut digest = Sha256::new();
        digest.update(b"novarocks.iceberg.delete-condition.v1\0");
        match self {
            Self::AllRows => digest.update([0]),
            Self::Never => digest.update([1]),
            Self::Fields(fields) => {
                digest.update([2]);
                digest.update((fields.len() as u64).to_be_bytes());
                for field in fields {
                    digest.update(field.field_id.to_be_bytes());
                    let declaration = serde_json::to_vec(&field.primitive)
                        .map_err(|error| invalid(error.to_string()))?;
                    digest_bytes(&mut digest, &declaration);
                    digest_bytes(
                        &mut digest,
                        field
                            .integer_domain
                            .map_or("", |domain| domain.name())
                            .as_bytes(),
                    );
                    let ranges = field.domain.values().ranges();
                    digest.update([u8::from(field.domain.null_allowed())]);
                    digest.update((ranges.len() as u64).to_be_bytes());
                    for range in ranges {
                        for bound in [range.low(), range.high()] {
                            digest_bound(&mut digest, bound, &field.primitive)?;
                        }
                    }
                }
            }
        }
        Ok(digest.finalize().into())
    }
}

fn exact_datum(
    value: &novarocks_connector_types::ConnectorValue,
    primitive: &PrimitiveType,
) -> Result<Datum> {
    connector_native_datum(value, primitive)
        .filter(|datum| datum.data_type() == primitive)
        .ok_or_else(|| {
            invalid("Filtered delete literal does not represent its original field type")
        })
}

fn digest_bytes(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u64).to_be_bytes());
    digest.update(value);
}

fn digest_bound(digest: &mut Sha256, bound: &Bound, primitive: &PrimitiveType) -> Result<()> {
    let (tag, value) = match bound {
        Bound::Unbounded => {
            digest.update([0]);
            return Ok(());
        }
        Bound::Inclusive(value) => (1, value),
        Bound::Exclusive(value) => (2, value),
    };
    digest.update([tag]);
    digest_bytes(digest, exact_datum(value, primitive)?.to_bytes()?.as_ref());
    Ok(())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::iceberg::spec::{NestedField, Schema};
    use novarocks_connector_types::{ConnectorValue, ConnectorValueType};

    fn schema(id: i32, name: &str, kind: PrimitiveType) -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::optional(
                    id,
                    name,
                    Type::Primitive(kind),
                ))])
                .build()
                .unwrap(),
        )
    }

    fn condition(
        id: i32,
        name: &str,
        kind: PrimitiveType,
        domain: Domain,
    ) -> Result<DeleteCondition> {
        let schema = schema(id, name, kind);
        let column = IcebergColumnHandle::base_column_of(&schema, id).unwrap();
        let domain = TupleDomain::with_column_domains(BTreeMap::from([(column, domain)])).unwrap();
        DeleteCondition::from_enforced(&schema, &domain)
    }

    #[test]
    fn digest_binds_field_id_and_value_but_survives_rename() {
        let make = |id, name, value| {
            condition(
                id,
                name,
                PrimitiveType::Long,
                Domain::single_value(ConnectorValue::BigInt(value)).unwrap(),
            )
            .unwrap()
            .digest()
            .unwrap()
        };
        let original = make(1, "original", i64::MAX);
        assert_eq!(original, make(1, "renamed", i64::MAX));
        assert_ne!(original, make(2, "original", i64::MAX));
        assert_ne!(original, make(1, "original", i64::MAX - 1));
        let int = condition(
            1,
            "original",
            PrimitiveType::Int,
            Domain::single_value(ConnectorValue::Integer(1)).unwrap(),
        )
        .unwrap()
        .digest()
        .unwrap();
        assert_ne!(int, make(1, "original", 1));
    }

    #[test]
    fn digest_binds_bounds_and_null() {
        let digest = |low: Bound, high: Bound, null| {
            let kind = ConnectorValueType::BigInt;
            let range = Range::try_new(kind, low, high).unwrap();
            let values = novarocks_connector_types::ValueSet::of_ranges(kind, vec![range]).unwrap();
            condition(1, "id", PrimitiveType::Long, Domain::new(values, null))
                .unwrap()
                .digest()
                .unwrap()
        };
        let at = |value| Bound::Inclusive(ConnectorValue::BigInt(value));
        let past = |value| Bound::Exclusive(ConnectorValue::BigInt(value));
        let digests = [
            digest(at(1), Bound::Unbounded, false),
            digest(at(1), Bound::Unbounded, true),
            digest(past(1), Bound::Unbounded, false),
            digest(Bound::Unbounded, at(1), false),
            digest(at(1), at(9), false),
            digest(at(1), past(9), false),
        ];
        let distinct: std::collections::BTreeSet<_> = digests.into_iter().collect();
        assert_eq!(distinct.len(), digests.len());
    }

    #[test]
    fn preserves_all_rows_no_rows_and_only_null() {
        let schema = schema(1, "id", PrimitiveType::Long);
        assert!(matches!(
            DeleteCondition::from_enforced(&schema, &TupleDomain::all()).unwrap(),
            DeleteCondition::AllRows
        ));
        assert!(matches!(
            DeleteCondition::from_enforced(&schema, &TupleDomain::none()).unwrap(),
            DeleteCondition::Never
        ));
        let result = condition(
            1,
            "id",
            PrimitiveType::Long,
            Domain::new(
                novarocks_connector_types::ValueSet::none(ConnectorValueType::BigInt),
                true,
            ),
        )
        .unwrap();
        let DeleteCondition::Fields(fields) = result else {
            panic!("expected a field predicate")
        };
        assert_eq!(
            fields[0].domain,
            Domain::only_null(ConnectorValueType::BigInt)
        );
    }

    #[test]
    fn exact_literals_do_not_use_sdk_casts() {
        assert!(exact_datum(&ConnectorValue::Integer(1), &PrimitiveType::Long).is_err());
        assert!(
            exact_datum(
                &ConnectorValue::TimestampNanos(1),
                &PrimitiveType::Timestamp
            )
            .is_err()
        );
        let micros = exact_datum(
            &ConnectorValue::TimestampMicros(-1),
            &PrimitiveType::Timestamp,
        )
        .unwrap();
        assert_eq!(micros, Datum::timestamp_micros(-1));
    }
}
