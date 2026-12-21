//! Validated carriers for runtime split assignment.
//!
//! Scheduling identity is the task-attempt-scoped sequence alone: there is no
//! split digest, self-attested content id, or retained replay payload. A
//! receiver accepts a monotonically advancing sequence watermark; a sequence
//! at or below that watermark is a duplicate regardless of payload.

use novarocks_execution_types::SplitOffer;

use novarocks_proto::connector_read as dto;

use crate::{FieldPath, ProtocolError};

use super::split::ValidatedConnectorSplit;
use super::{inconsistent, missing, nest, out_of_range};

/// One structurally validated split placed in one task's plan-node queue.
#[derive(Clone, Debug)]
pub struct ScheduledSplit {
    raw: dto::ScheduledSplit,
    split: ValidatedConnectorSplit,
}

impl ScheduledSplit {
    pub fn parse(raw: dto::ScheduledSplit, path: FieldPath) -> Result<Self, ProtocolError> {
        if raw.plan_node_id < 0 {
            return Err(out_of_range(
                path.clone().field("plan_node_id"),
                "plan node id must be nonnegative",
            ));
        }
        let split = raw.split.clone().ok_or_else(|| {
            missing(
                path.clone().field("split"),
                "scheduled split requires a split",
            )
        })?;
        let split = ValidatedConnectorSplit::parse(split, path.clone().field("split"))
            .map_err(|error| nest(path.field("split"), error))?;
        Ok(Self { raw, split })
    }

    pub const fn sequence_id(&self) -> u64 {
        self.raw.sequence_id
    }

    pub const fn plan_node_id(&self) -> i32 {
        self.raw.plan_node_id
    }

    pub const fn split(&self) -> &ValidatedConnectorSplit {
        &self.split
    }

    pub const fn as_proto(&self) -> &dto::ScheduledSplit {
        &self.raw
    }

    pub fn into_proto(self) -> dto::ScheduledSplit {
        self.raw
    }
}

/// A batch of splits for one plan node, plus its terminal marker.
#[derive(Clone, Debug)]
pub struct SplitAssignment {
    raw: dto::SplitAssignment,
    splits: Vec<ScheduledSplit>,
    offer: SplitOffer,
}

impl SplitAssignment {
    pub fn parse(raw: dto::SplitAssignment, path: FieldPath) -> Result<Self, ProtocolError> {
        if raw.plan_node_id < 0 {
            return Err(out_of_range(
                path.clone().field("plan_node_id"),
                "plan node id must be nonnegative",
            ));
        }
        let mut splits = Vec::with_capacity(raw.splits.len());
        for (index, scheduled) in raw.splits.iter().enumerate() {
            let split_path = path.clone().field("splits").index(index);
            let scheduled = ScheduledSplit::parse(scheduled.clone(), split_path.clone())?;
            if scheduled.plan_node_id() != raw.plan_node_id {
                return Err(inconsistent(
                    split_path.clone().field("plan_node_id"),
                    "scheduled split belongs to another plan node",
                ));
            }
            splits.push(scheduled);
        }
        let offer = SplitOffer::from_sequences(
            splits.iter().map(ScheduledSplit::sequence_id),
            raw.no_more_splits,
        )
        .ok_or_else(|| {
            inconsistent(
                path.field("splits"),
                "an assignment requires contiguous nonzero sequences or a standalone seal",
            )
        })?;
        Ok(Self { raw, splits, offer })
    }

    pub const fn offer(&self) -> SplitOffer {
        self.offer
    }
    pub const fn plan_node_id(&self) -> i32 {
        self.raw.plan_node_id
    }

    pub fn splits(&self) -> &[ScheduledSplit] {
        &self.splits
    }

    /// Terminal for this plan node. It is idempotent, and no split may follow
    /// it in a later assignment.
    pub const fn no_more_splits(&self) -> bool {
        self.raw.no_more_splits
    }

    pub const fn as_proto(&self) -> &dto::SplitAssignment {
        &self.raw
    }

    pub fn into_proto(self) -> dto::SplitAssignment {
        self.raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_malformed_duplicate_is_rejected_during_structural_validation() {
        let error = SplitAssignment::parse(
            dto::SplitAssignment {
                plan_node_id: 7,
                splits: vec![
                    dto::ScheduledSplit {
                        sequence_id: 3,
                        plan_node_id: 7,
                        split: None,
                    },
                    dto::ScheduledSplit {
                        sequence_id: 3,
                        plan_node_id: 7,
                        split: None,
                    },
                ],
                no_more_splits: false,
            },
            FieldPath::root("split_assignment"),
        )
        .expect_err("a malformed duplicate must not reach watermark classification");

        assert_eq!(error.kind(), &crate::ProtocolErrorKind::MissingField);
        assert_eq!(error.path().to_string(), "split_assignment.splits[0].split");
    }
}
