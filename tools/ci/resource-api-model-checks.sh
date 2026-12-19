#!/usr/bin/env bash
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

set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ ${CARGO_ENCODED_RUSTFLAGS+x} ]] || env | grep '^LOOM_' >/dev/null; then
    echo "Encoded Rust flags or external Loom overrides would change model coverage" >&2
    exit 2
fi
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }--cfg loom"
python3 - <<'MODELS'
import os
import re
import shlex
import subprocess

prefix = 'stop::loom_tests::'
expected = {prefix + name for name in ('register_and_stop', 'replace_and_stop', 'unregister_and_stop')}
command = ['cargo', 'test', '-p', 'novarocks-resource-api', '--lib', '--release',
           '--locked', '--offline', prefix, '--']

def invoke(flag):
    argv = [*command, flag]
    print(shlex.join(['RUSTFLAGS=' + os.environ['RUSTFLAGS'], *argv]), flush=True)
    result = subprocess.run(argv, stdout=subprocess.PIPE, text=True)
    print(result.stdout, end='', flush=True)
    result.check_returncode()
    return result.stdout

listed = re.findall(r'^(stop::loom_tests::\S+): test$', invoke('--list'), re.M)
if not expected.issubset(listed):
    raise SystemExit('Missing stop models: ' + ', '.join(sorted(expected.difference(listed))))
output = invoke('--test-threads=1')
passed = re.findall(r'^test (stop::loom_tests::\S+) \.\.\. ok$', output, re.M)
if sorted(passed) != sorted(listed) or not re.search(
        rf'^test result: ok\. {len(listed)} passed; 0 failed; 0 ignored;', output, re.M):
    raise SystemExit('Stop model execution did not confirm every listed test')
MODELS
