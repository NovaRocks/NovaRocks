// SPDX-License-Identifier: Apache-2.0

//! Consult the original driver only before the first file read. Only the
//! necessary domains survive that point, never the live membership index.
use super::*;
use novarocks_fs::ParquetLeafPredicate;

fn point(output: Output) -> Result<ColumnValueBounds, Error> {
    let value = match output {
        Output::Constant(partition::Constant::Null(_)) => None,
        Output::Constant(partition::Constant::Value(value)) => Some(value),
        Output::Modified(bytes) => {
            let data_type = Hidden::modified_type();
            let value =
                TemporalValue::from_fixed_carrier(data_type, &bytes).map_err(|_| invalid())?;
            Some(ConnectorValue::Temporal { data_type, value })
        }
        Output::File(_) => return Err(invalid()),
    };
    Ok(ColumnValueBounds {
        null_count: Some(u64::from(value.is_none())),
        value_count: Some(1),
        bounds_are_exact: true,
        min: value.clone(),
        max: value,
    })
}

pub(super) fn before_open(
    split: &FileSplit,
    columns: &[FieldRead],
    filter: &dyn DynamicFilter<Key>,
) -> Result<Option<TupleDomain<Key>>, Error> {
    // One channel can already exclude a split while another is incomplete.
    // Do not wait on overall completion, or confuse ALL with an empty set.
    let domains = filter.current_predicate();
    if domains.is_none() {
        return Ok(None);
    }
    for column in columns {
        if !matches!(
            column.ty,
            PhysicalType::Partition(_) | PhysicalType::Hidden(_)
        ) {
            continue;
        }
        let key = Key(split.id, Some(column.ordinal));
        if !filter.columns_covered().contains(&key) {
            continue;
        }
        let bounds = point(split.constant(column)?)?;
        if let Some(domain) = domains.domain_for(&key) {
            let matches = match &bounds.min {
                None => domain.null_allowed(),
                Some(value) if domain.value_type() == value.value_type() => {
                    domain.values().contains_value(value)?
                }
                Some(_) => continue,
            };
            if !matches {
                return Ok(None);
            }
        }
        // A point inside the enclosing range may still be absent, e.g.
        // day 2 between the two members {1, 3}.
        if filter.bounds_may_match(&key, &bounds) == BoundsMatch::Impossible {
            return Ok(None);
        }
    }
    Ok(Some(domains))
}

impl Projection {
    pub(super) fn leaf_predicates(
        &self,
        id: Id,
        columns: &[FieldRead],
        domains: &TupleDomain<Key>,
    ) -> Arc<[ParquetLeafPredicate]> {
        if domains.is_all() {
            return Arc::new([]);
        }
        let mut seen = BTreeSet::new();
        columns
            .iter()
            .zip(&self.output)
            .filter_map(|(column, output)| {
                // Use the resolved scalar's physical ordinal. A missing root
                // produces NULLs; it must never name the next surviving leaf.
                let Output::File(nested::Node::Leaf(ordinal, leaf)) = output else {
                    return None;
                };
                let domain = domains.domain_for(&Key(id, Some(column.ordinal)))?;
                if !leaf.carries_domain(domain.value_type()) || !seen.insert(*ordinal) {
                    return None;
                }
                Some(ParquetLeafPredicate::new(*ordinal, domain.clone()))
            })
            .collect()
    }
}
