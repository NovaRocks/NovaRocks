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

//! Exercise summary field presence and internal layout conversion.

use super::*;
#[test]
fn field_vocabulary_keeps_zero_ordinal_present_and_kinds_independent() {
    for (field, kind, ordinal) in [
        (p::SummaryField::Inserted, 1, 0),
        (p::SummaryField::Replaced, 1, 1),
        (p::SummaryField::Deleted, 1, 2),
        (p::SummaryField::Requested, 2, 0),
        (p::SummaryField::Matched, 2, 1),
        (p::SummaryField::InsufficientKeys, 2, 2),
        (p::SummaryField::InsufficientFingerprint, 2, 3),
    ] {
        let wire = wire::SummaryField {
            kind,
            ordinal: Some(ordinal),
        };
        assert_eq!(encode_field(field), wire);
        assert_eq!(decode_field(&wire), Ok(field));
    }
    for (kind, ordinal) in [
        (0, Some(0)),
        (3, Some(0)),
        (1, None),
        (1, Some(3)),
        (2, Some(4)),
    ] {
        assert!(decode_field(&wire::SummaryField { kind, ordinal }).is_err());
    }
}
#[test]
fn both_closed_layouts_preserve_ids_in_exact_order() {
    for (kind, ids) in [(1, vec![0, 4, u32::MAX]), (2, vec![0, 4, u32::MAX, 17])] {
        let columns = decode_columns_shape(&wire::SummaryColumns {
            kind,
            value_ids: ids.clone(),
        })
        .unwrap();
        assert_eq!(
            columns
                .values()
                .iter()
                .map(|id| id.get())
                .collect::<Vec<_>>(),
            ids
        );
        assert_eq!(encode_kind(columns.kind()), kind);
    }
    for (kind, ids) in [(1, vec![0, 1, 2, 3]), (2, vec![0, 1, 2]), (0, vec![])] {
        assert!(
            decode_columns_shape(&wire::SummaryColumns {
                kind,
                value_ids: ids
            })
            .is_err()
        );
    }
}
#[test]
fn outputs_round_trip_both_kinds_and_uncertified_node_author_identity() {
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }
    for output in [
        p::SummaryOutput {
            edge: p::EdgeId::new(0),
            columns: p::SummaryColumns::write_counts(
                p::ValueId::new(0),
                p::ValueId::new(7),
                p::ValueId::new(u32::MAX),
            ),
            author: p::SummaryAuthor::RouterSink,
        },
        p::SummaryOutput {
            edge: p::EdgeId::new(u32::MAX),
            columns: p::SummaryColumns::delete_verification(
                p::ValueId::new(0),
                p::ValueId::new(7),
                p::ValueId::new(8),
                p::ValueId::new(u32::MAX),
            ),
            author: p::SummaryAuthor::Node(p::NodeId::new(u32::MAX)),
        },
    ] {
        let mut work =
            CompileCheckpoints::try_new(&Control, novarocks_scalar_types::CompilePhase::Encode)
                .unwrap();
        let wire = encode_output(output, &mut work).unwrap();
        work.finish().unwrap();
        assert_eq!(wire.columns.as_ref().unwrap().value_ids[0], 0);
        if output.kind() == p::SummaryKind::DeleteVerification {
            assert_eq!(wire.columns.as_ref().unwrap().kind, 2);
            assert_eq!(
                wire.columns.as_ref().unwrap().value_ids,
                [0, 7, 8, u32::MAX]
            );
            assert_eq!(
                wire.author.as_ref().unwrap().kind,
                Some(wire::summary_author::Kind::NodeId(u32::MAX))
            );
        }
        let mut work =
            CompileCheckpoints::try_new(&Control, novarocks_scalar_types::CompilePhase::Decode)
                .unwrap();
        assert_eq!(decode_output(&wire, &mut work).unwrap(), output);
        work.finish().unwrap();
    }
}
