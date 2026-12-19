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

use arrow_array::{ArrayRef, Int64Array, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use novarocks_functions::selected_copy::{CopyError, preflight_broadcast};
use std::sync::Arc;

#[test]
fn broadcast_preflight_uses_actual_nonzero_source_ordinal_and_format_extent() {
    let input = StringArray::from(vec![Some("unused"), None, Some("selected")]);
    for rows in [0, 1, 320] {
        preflight_broadcast(&input, 2, rows, |_| Ok(())).unwrap();
        preflight_broadcast(&input, 1, rows, |_| Ok(())).unwrap();
    }
    assert!(matches!(
        preflight_broadcast(&input, 3, 0, |_| Ok(())),
        Err(CopyError::Invalid(_))
    ));
    let input = Int64Array::from(vec![Some(8)]);
    assert!(matches!(
        preflight_broadcast(&input, 0, usize::MAX, |_| Ok(())),
        Err(CopyError::Extent(_))
    ));
}

#[test]
fn broadcast_preflight_every_original_control_refusal_keeps_actual_child_graph_prefix() {
    let fields = (0..320)
        .map(|i| Arc::new(Field::new(format!("child-{i}"), DataType::Int64, false)))
        .collect::<Vec<_>>();
    let arrays = (0..320)
        .map(|i| Arc::new(Int64Array::from(vec![i as i64, -(i as i64)])) as ArrayRef)
        .collect();
    let source = StructArray::try_new(fields.into(), arrays, None).unwrap();
    let mut trace = Vec::new();
    preflight_broadcast(&source, 1, 320, |boundary| {
        trace.push(boundary);
        Ok(())
    })
    .unwrap();
    assert_eq!(trace.first(), Some(&true));
    assert_eq!(trace.last(), Some(&true));
    assert!(trace.iter().filter(|boundary| !**boundary).count() > 256);
    for at in 0..trace.len() {
        for cause in super::fixtures::failures() {
            let mut actual = Vec::new();
            let result = preflight_broadcast(&source, 1, 320, |boundary| {
                actual.push(boundary);
                if actual.len() - 1 == at {
                    Err(cause.clone())
                } else {
                    Ok(())
                }
            });
            assert!(matches!(result, Err(CopyError::Control(ref error)) if error == &cause));
            assert_eq!(actual, trace[..=at]);
        }
    }
}

#[test]
fn broadcast_preflight_ordinary_error_tail_can_refuse_without_losing_primary_control() {
    let source = Int64Array::from(vec![Some(4)]);
    let mut baseline = Vec::new();
    assert!(matches!(
        preflight_broadcast(&source, 2, 3, |boundary| {
            baseline.push(boundary);
            Ok(())
        }),
        Err(CopyError::Invalid(_))
    ));
    assert_eq!(baseline, vec![true, true]);
    for at in 0..baseline.len() {
        for cause in super::fixtures::failures() {
            let mut actual = Vec::new();
            let result = preflight_broadcast(&source, 2, 3, |boundary| {
                actual.push(boundary);
                if actual.len() - 1 == at {
                    Err(cause.clone())
                } else {
                    Ok(())
                }
            });
            assert!(matches!(result, Err(CopyError::Control(ref error)) if error == &cause));
            assert_eq!(actual, baseline[..=at]);
        }
    }
}
