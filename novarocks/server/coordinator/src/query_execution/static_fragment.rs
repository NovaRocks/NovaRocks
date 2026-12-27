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

use novarocks_query::preparation::artifact::FragmentId;
use novarocks_query::preparation::frozen::{FragmentArtifact, FragmentAttachment};
use std::collections::BTreeMap;
use std::sync::Arc;
#[cfg(test)]
pub(crate) fn fragment_attachment_for_test(
    fragments: impl IntoIterator<Item = Arc<FragmentArtifact>>,
    root: FragmentId,
) -> Result<FragmentAttachment, String> {
    let mut by_fragment = BTreeMap::new();
    for fragment in fragments {
        let fragment_id = fragment.facts().fragment_id();
        if by_fragment.insert(fragment_id, fragment).is_some() {
            return Err(format!(
                "fragment bundle encoded duplicate fragment id={fragment_id}"
            ));
        }
    }
    FragmentAttachment::for_completed_plan(by_fragment, root)
}

#[cfg(test)]
mod tests {
    use novarocks_physical_plan::PipelineDopDomain;

    use super::*;

    fn fragment(fragment_id: FragmentId) -> Arc<FragmentArtifact> {
        crate::fixtures::static_fragments::frozen_package(
            fragment_id,
            0,
            [3; 16],
            PipelineDopDomain {
                min: 1,
                max: 4,
                requires_power_of_two: false,
            },
            None,
            0,
        )
    }

    #[test]
    fn test_fixture_rejects_duplicate_ids() {
        let error = fragment_attachment_for_test(vec![fragment(3), fragment(3)], 3)
            .expect_err("duplicate attachment ids must fail");
        assert_eq!(error, "fragment bundle encoded duplicate fragment id=3");
    }

    #[test]
    fn an_attachment_must_hold_its_root_under_its_own_id() {
        let error = FragmentAttachment::for_completed_plan(BTreeMap::from([(3, fragment(3))]), 4)
            .expect_err("a root that was never frozen is refused");
        assert!(error.contains("root fragment 4"), "{error}");

        let error = FragmentAttachment::for_completed_plan(BTreeMap::from([(3, fragment(5))]), 3)
            .expect_err("a fragment filed under another id is refused");
        assert!(error.contains("filed under 3"), "{error}");
    }
}
