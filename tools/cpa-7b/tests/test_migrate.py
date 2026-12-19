#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from collections import Counter
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from migrate import rewrite, rules, target


class Mapping(unittest.TestCase):
    def translate(self, text, *groups):
        table = {"groups": [{"paths": ["*.proto"], "reason": "fixture", **g} for g in groups]}
        return rewrite("test.proto", text, list(rules({"test": table})), Counter())

    def test_original_spans(self):
        actual = self.translate(
            'ParticipationOwner AbortParticipation ConnectorReadSplitSource ConnectorSplitSource '
            'reserved "AbortParticipation";',
            {"words": {"ParticipationOwner": "RemoteNodeExecution",
                       "ConnectorReadSplitSource": "ConnectorSplitSource",
                       "ConnectorSplitSource": "ConnectorSplitEnumerator"},
             "roots": {"Participation": "NodeExecution"}},
        )
        self.assertEqual(actual, 'RemoteNodeExecution AbortNodeExecution ConnectorSplitSource '
                         'ConnectorSplitEnumerator reserved "AbortParticipation";')

    def test_scoped_exceptions(self):
        self.assertEqual(self.translate("x y", {"keep": ["x"], "words": {"x": "z", "y": "x"}}), "x x")

    def test_conflict(self):
        with self.assertRaisesRegex(ValueError, "conflict"):
            self.translate("one", {"words": {"one": "two"}}, {"words": {"one": "three"}})
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            target("src/a", {"src": "dest", "src/a": "b"})
