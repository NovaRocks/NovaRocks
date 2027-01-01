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

import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("hms_fixture", Path(__file__).resolve().parents[1] / "hms_fixture.py")
hms = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hms)


class HmsFixtureTests(unittest.TestCase):
    def test_writer_answers_do_not_overlap(self):
        rows = [i for group in hms.ROOTS.values() for i in group]
        self.assertEqual(len(rows), len(set(rows)))
        self.assertIn("(21, 'one'), (22, 'one')", hms.sql(hms.ROOTS["allowed/imports"]))

    def test_same_snapshot_replacement_is_required(self):
        def read(runtime, root, key):
            if "/schema/" in key:
                return json.dumps({"fields": [{"id": 1, "name": "order_id"}]})
            return json.dumps({"id": int(key.split("-")[-1]), "schemaId": 0})
        inventory = [{"key": prefix + "/sales.db/orders/snapshot/snapshot-1"} for prefix in hms.ROOTS]
        with patch.object(hms.writer, "read_remote_object", side_effect=read):
            self.assertEqual(len(hms.snapshots(None, "", inventory)), 4)
            with self.assertRaises(ValueError):
                hms.snapshots(None, "", inventory[1:])
            inventory[2]["key"] = inventory[2]["key"][:-1] + "2"
            with self.assertRaises(ValueError):
                hms.snapshots(None, "", inventory)
