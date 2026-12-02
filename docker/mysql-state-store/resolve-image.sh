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

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$#" in
  0) ;;
  2) [[ "$1" == --result && -n "$2" ]] || exit 2 ;;
  *) echo "usage: $0 [--result PATH]" >&2; exit 2 ;;
esac

# Expand only the fixed service declaration. No StateStore runtime or real
# provisioning credentials are needed to resolve the local client image.
image="$(
  NOVA_MYSQL_PORT=3306 NOVA_MYSQL_RUNTIME_DIR="$script_dir" \
    NOVA_MYSQL_PROVISIONER_PASSWORD=placeholder \
    docker compose --env-file /dev/null -f "$script_dir/compose.yml" config --images mysql
)"
if [[ ! "$image" =~ ^[a-zA-Z0-9._:/-]+@sha256:[a-f0-9]{64}$ ]]; then
  echo "MySQL Compose service did not declare a digest-pinned image" >&2
  exit 1
fi
if ! image_id="$(docker image inspect --format '{{.Id}}' "$image")"; then
  printf 'Unavailable local MySQL image: %s\nImport it once with: docker pull %s\n' "$image" "$image" >&2
  exit 1
fi
if [[ ! "$image_id" =~ ^sha256:[a-f0-9]{64}$ ]]; then
  echo "Docker did not return an exact MySQL image ID" >&2
  exit 1
fi

if [[ "$#" == 2 ]]; then
  umask 077
  temporary="$(mktemp "${2}.XXXXXXXX")"
  trap 'rm -f -- "$temporary"' EXIT
  printf '{"alias":"%s","image_id":"%s"}\n' "$image" "$image_id" > "$temporary"
  mv -- "$temporary" "$2"
else
  printf '{"alias":"%s","image_id":"%s"}\n' "$image" "$image_id"
fi
