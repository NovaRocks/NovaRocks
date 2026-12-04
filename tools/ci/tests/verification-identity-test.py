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
"""Saved identity comparisons require content and independent confirmation."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.identity import store_only_tool_config


class Identity(unittest.TestCase):
    def test_only_store_directory_is_nonsemantic(self):
        self.assertTrue(store_only_tool_config('[store]\ndir = "/run/A"\n'))
        self.assertTrue(store_only_tool_config('[store]\ndir = "/run/B"\n'))
        self.assertFalse(store_only_tool_config('[store]\ndir = "/run/A"\nretries = 3\n'))
        self.assertFalse(store_only_tool_config('[store]\ndir = "/run/A"\n[profile]\n'))


if __name__ == '__main__':
    unittest.main()
