// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Track single-slot and multi-row output backing through the last alias.
use super::error_tests::{populated, text_fixture};
use super::state_tests::{n_fixture, n_oracle, n_results, populated_n_consumer};
use super::*;
use arrow::array::{BinaryArray, ListArray};

#[test]
fn compiled_grouped_topn_actual_key_array_clone_keeps_stock_after_all_parents_drop() {
    for rows in [1, 3] {
        let f = text_fixture(&["a".into(), "é中".into()], 2);
        let tracker = LayoutProbe::new("grouped-key-array-alias");
        let mut operator = populated(&f, tracker.clone());
        let output = drain_pages(&mut operator, output_pages(rows, 1 << 20));
        assert_eq!(output[0].len(), (rows as usize).min(2));
        let alias = output.last().unwrap().record_batch().column(0).clone();
        drop(output);
        drop(operator);
        drop(f);
        assert_eq!(
            array_key(&alias, alias.len() - 1),
            Some(KeyCell::Text("é中".into()))
        );
        assert!(tracker.current() > 0, "actual key custody remains live");
        std::thread::spawn(move || drop(alias)).join().unwrap();
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn compiled_grouped_topn_actual_key_buffer_keeps_stock_after_parent_array_drop() {
    for rows in [1, 3] {
        let f = text_fixture(&["a".into(), "é中".into()], 2);
        let tracker = LayoutProbe::new("grouped-key-buffer-alias");
        let mut operator = populated(&f, tracker.clone());
        let output = drain_pages(&mut operator, output_pages(rows, 1 << 20));
        assert_eq!(output[0].len(), (rows as usize).min(2));
        let array = output.last().unwrap().record_batch().column(0).clone();
        let alias = array.to_data().buffers()[1].clone();
        drop(array);
        drop(output);
        drop(operator);
        drop(f);
        assert_eq!(
            alias.as_slice(),
            if rows == 1 { "é中" } else { "aé中" }.as_bytes()
        );
        assert!(
            tracker.current() > 0,
            "derived payload retains original key custody"
        );
        std::thread::spawn(move || drop(alias)).join().unwrap();
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn compiled_grouped_topn_actual_n_intermediate_buffer_keeps_original_stock_until_last_alias() {
    for rows in [1, 3] {
        let f = n_fixture(3);
        let tracker = LayoutProbe::new("grouped-n-intermediate-alias");
        let mut operator = populated_n_consumer(&f, tracker.clone());
        let output = drain_pages(&mut operator, output_pages(rows, 1 << 20));
        assert_eq!(output[0].len(), rows as usize);
        let populated = output
            .iter()
            .find(|chunk| chunk.record_batch().column(0).null_count() < chunk.len())
            .unwrap();
        let states = populated
            .record_batch()
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let alias = states.to_data().buffers()[1].clone();
        drop(output);
        drop(operator);
        drop(f);
        assert!(
            tracker.current() > 0,
            "actual Intermediate payload still owns its original custody"
        );
        std::thread::spawn(move || drop(alias)).join().unwrap();
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn compiled_grouped_topn_actual_n_final_child_keeps_original_stock_until_last_alias() {
    for rows in [1, 3] {
        let f = n_fixture(3);
        let grouped_tracker = LayoutProbe::new("grouped-before-n-final-alias");
        let mut operator = populated_n_consumer(&f, grouped_tracker.clone());
        let intermediate = drain_pages(&mut operator, output_pages(rows, 1 << 20));
        assert_eq!(intermediate[0].len(), rows as usize);
        let final_tracker = LayoutProbe::new("n-final-child-alias");
        let output = final_chunks_tracked(&f, intermediate, final_tracker.clone());
        assert_eq!(n_results(&output), n_oracle(3));
        let lists = output
            .iter()
            .map(|chunk| {
                chunk
                    .record_batch()
                    .column(1)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap()
            })
            .find(|lists| !lists.values().is_empty())
            .unwrap();
        let child = lists.values().clone();
        let alias = child.to_data().buffers()[0].clone();
        drop(child);
        drop(output);
        drop(operator);
        drop(f);
        assert_eq!(grouped_tracker.current(), 0);
        assert!(
            final_tracker.current() > 0,
            "actual Final child still owns its original custody"
        );
        std::thread::spawn(move || drop(alias)).join().unwrap();
        assert_eq!(final_tracker.current(), 0);
    }
}
