// SPDX-License-Identifier: Apache-2.0

//! Estimates describe the selected input, before any remaining engine filter.
//! They carry no claim about exact counts or the presence of a sketch.
use crate::{ConnectorError, ConnectorErrorKind, ConnectorValue};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EstimateValue(f64);

impl EstimateValue {
    pub fn new(value: f64) -> Result<Self, ConnectorError> {
        if value.is_finite() && value >= 0. {
            Ok(Self(value))
        } else {
            Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "Invalid nonnegative scan estimate",
            ))
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NullFraction(EstimateValue);

impl NullFraction {
    pub fn new(value: f64) -> Result<Self, ConnectorError> {
        if value > 1. {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "Scan null fraction exceeds one",
            ));
        }
        EstimateValue::new(value).map(Self)
    }

    pub fn get(self) -> f64 {
        self.0.get()
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum EstimateSource {
    EmptySelection,
    PartitionValues,
    BasicParameters,
    SparkParameters,
    MetastoreColumns,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SelectedColumnStatistics {
    pub distinct: Option<EstimateValue>,
    pub null_fraction: Option<NullFraction>,
    pub data_size: Option<EstimateValue>,
    pub range: Option<(ConnectorValue, ConnectorValue)>,
    pub sources: BTreeSet<EstimateSource>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SelectionEstimate {
    pub rows: Option<EstimateValue>,
    pub row_sources: BTreeSet<EstimateSource>,
    pub columns: BTreeMap<String, SelectedColumnStatistics>,
    /// Domains on these fields have been fully applied to the estimated input.
    pub enforced_columns: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum SelectionStatistics {
    #[default]
    NotRequested,
    Disabled,
    Incomplete,
    IgnoredCorruption,
    Estimated(Arc<SelectionEstimate>),
}
