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

"""Offline contracts for the explicit mixed-catalog planning inputs."""

import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[3] / "tests/benchmarks/uea4a4/paimon_fixture.py"
spec = importlib.util.spec_from_file_location("planning_fixture", SOURCE)
planning = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planning)


class PlanningFixtureTests(unittest.TestCase):
    def test_select_mc_from_the_environment_publication(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ):
            hosts = {
                role: {"images": {"mc": {"image_id": f"sha256:{role}", "alias": "mutable"}}}
                for role in ("machine", "catalog")
            }
            for shared, expected in [(True, "machine"), (False, "catalog")]:
                (Path(root) / "manifest.json").write_text(
                    json.dumps({"runtime": hosts, "shared_docker": shared})
                )
                planning.install_runtime_mc_image(str(Path(root) / "env.sh"))
                self.assertEqual(os.environ["MINIO_MC_IMAGE"], f"sha256:{expected}")

    def test_validate_both_oracles_and_reject_a_missing_record(self):
        lines = []
        for name, count, total, value in [
            ("append_perf", 512, 130816, 3840),
            ("pk_perf", 32, 496, 480),
        ]:
            for kind, payload in [
                ("SNAPSHOT", dict(snapshot_id=16, schema_id=0)),
                ("FILE", dict(data_file_count=16)),
                ("ORACLE", dict(row_count=count, min_id=0, max_id=count - 1,
                                id_sum=total, value_sum=value)),
            ]:
                lines.append(f"NR_{kind}|build|{name}|{json.dumps(payload)}")
        result = planning.summarize_oracle("\n".join(lines), 16)
        self.assertEqual(result["append_perf"]["row_count"], 512)
        self.assertEqual(result["pk_perf"]["row_count"], 32)
        with self.assertRaises(planning.writer.FixtureError):
            planning.summarize_oracle("\n".join(lines[:-1]), 16)
