// SPDX-License-Identifier: Apache-2.0

//! Carry only necessary conditions on requested scalar roots. The planner
//! has already combined disjunctions. A residual expression, a nested field
//! or a partition name is never another source of file bounds.
use super::*;
use novarocks_connector_types::{
    Bound, ConnectorValue as Value, ConnectorValueType as Type, Domain, Range, TupleDomain,
    ValueSet,
};
use std::collections::BTreeMap;

#[derive(Clone, Default)]
pub(super) struct FileDomains(Arc<BTreeMap<usize, Domain>>);

fn comparable(scalar: Scalar) -> Option<Type> {
    Some(match scalar {
        Scalar::Boolean => Type::Boolean,
        Scalar::Tinyint => Type::TinyInt,
        Scalar::Smallint => Type::SmallInt,
        Scalar::Integer => Type::Integer,
        Scalar::Bigint => Type::BigInt,
        Scalar::String => Type::Varchar,
        Scalar::Date => Type::Date,
        // No lossy epoch conversion, NaN order or truncated string bounds.
        _ => return None,
    })
}

impl FileDomains {
    pub(super) fn project(columns: &[FieldRead], summary: &TupleDomain<String>) -> Self {
        Self(Arc::new(
            columns
                .iter()
                .filter_map(|column| {
                    let PhysicalType::File(HiveType::Scalar(scalar)) = column.ty else {
                        return None;
                    };
                    let domain = summary.domain_for(&column.name)?;
                    (comparable(scalar)? == domain.value_type())
                        .then(|| (column.ordinal, domain.clone()))
                })
                .collect(),
        ))
    }

    pub(super) fn intersect(
        &self,
        id: Id,
        current: TupleDomain<Key>,
    ) -> Result<TupleDomain<Key>, Error> {
        if self.0.is_empty() || current.is_none() {
            return Ok(current);
        }
        let domains = TupleDomain::with_column_domains(
            self.0
                .iter()
                .map(|(&ordinal, d)| (Key(id, Some(ordinal)), d.clone()))
                .collect(),
        )?;
        if current.is_all() {
            return Ok(domains);
        }
        domains.intersect(&current)
    }
}

// Use the existing connector range constructors on the receiving side.
// The type is also required for a set with no finite endpoints (IS NULL).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    ordinal: usize,
    scalar: Scalar,
    nulls: bool,
    ranges: Vec<(Edge, Edge)>,
}

#[derive(Serialize, Deserialize)]
enum Edge {
    Unbounded,
    Inclusive(Endpoint),
    Exclusive(Endpoint),
}

#[derive(Serialize, Deserialize)]
enum Endpoint {
    Boolean(bool),
    Tiny(i8),
    Small(i16),
    Integer(i32),
    Big(i64),
    String(String),
    Date(i32),
}

impl Endpoint {
    fn encode(v: &Value) -> Result<Self, Error> {
        Ok(match v {
            Value::Boolean(v) => Self::Boolean(*v),
            Value::TinyInt(v) => Self::Tiny(*v),
            Value::SmallInt(v) => Self::Small(*v),
            Value::Integer(v) => Self::Integer(*v),
            Value::BigInt(v) => Self::Big(*v),
            Value::Varchar(v) => Self::String(v.to_string()),
            Value::Date(v) => Self::Date(*v),
            _ => return Err(invalid()),
        })
    }

    fn value(self) -> Value {
        match self {
            Self::Boolean(v) => Value::Boolean(v),
            Self::Tiny(v) => Value::TinyInt(v),
            Self::Small(v) => Value::SmallInt(v),
            Self::Integer(v) => Value::Integer(v),
            Self::Big(v) => Value::BigInt(v),
            Self::String(v) => Value::Varchar(v.into()),
            Self::Date(v) => Value::Date(v),
        }
    }
}

impl Edge {
    fn encode(value: &Bound) -> Result<Self, Error> {
        Ok(match value {
            Bound::Unbounded => Self::Unbounded,
            Bound::Inclusive(v) => Self::Inclusive(Endpoint::encode(v)?),
            Bound::Exclusive(v) => Self::Exclusive(Endpoint::encode(v)?),
        })
    }

    fn bound(self) -> Bound {
        match self {
            Self::Unbounded => Bound::Unbounded,
            Self::Inclusive(v) => Bound::Inclusive(v.value()),
            Self::Exclusive(v) => Bound::Exclusive(v.value()),
        }
    }
}

impl Column {
    fn encode(ordinal: usize, domain: &Domain) -> Result<Self, Error> {
        let scalar = match domain.value_type() {
            Type::Boolean => Scalar::Boolean,
            Type::TinyInt => Scalar::Tinyint,
            Type::SmallInt => Scalar::Smallint,
            Type::Integer => Scalar::Integer,
            Type::BigInt => Scalar::Bigint,
            Type::Varchar => Scalar::String,
            Type::Date => Scalar::Date,
            _ => return Err(invalid()),
        };
        let ranges = domain
            .values()
            .ranges()
            .iter()
            .map(|r| Ok((Edge::encode(r.low())?, Edge::encode(r.high())?)))
            .collect::<Result<_, Error>>()?;
        Ok(Self {
            ordinal,
            scalar,
            nulls: domain.null_allowed(),
            ranges,
        })
    }

    fn decode(self) -> Result<Domain, Error> {
        let ty = comparable(self.scalar).ok_or_else(invalid)?;
        let ranges = self
            .ranges
            .into_iter()
            .map(|(low, high)| Range::try_new(ty, low.bound(), high.bound()))
            .collect::<Result<_, _>>()?;
        Ok(Domain::new(ValueSet::of_ranges(ty, ranges)?, self.nulls))
    }
}

impl Serialize for FileDomains {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error as _, SerializeSeq};
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for (&ordinal, domain) in self.0.iter() {
            seq.serialize_element(&Column::encode(ordinal, domain).map_err(S::Error::custom)?)?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for FileDomains {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut domains = BTreeMap::new();
        for column in Vec::<Column>::deserialize(d)? {
            if domains
                .insert(column.ordinal, column.decode().map_err(D::Error::custom)?)
                .is_some()
            {
                return Err(D::Error::custom("duplicate Hive file domain"));
            }
        }
        Ok(Self(Arc::new(domains)))
    }
}

#[cfg(test)]
mod tests;
