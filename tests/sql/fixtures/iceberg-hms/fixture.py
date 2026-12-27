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

"""Spark-owned HMS data and complete, paginated refusal evidence.

Uses already running shared Spark, MinIO, and HMS services.
An explicit invocation owns its primary namespace and its _new sibling.
"""

import argparse
import datetime
import hashlib
import hmac
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET


SPARK_PROGRAM = r'''
import json
import sys
import time
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
action, ns, new_ns, warehouse = sys.argv[1:]
root = warehouse.rstrip('/') + '/iru7/' + ns
prefix = 'hms_catalog.' + ns
if action == 'prepare':
    first_append = None
    spark.sql("CREATE NAMESPACE " + prefix + " LOCATION '" + root + "'")
    for version in [1, 2, 3]:
        table = prefix + '.v' + str(version)
        partitioning = ' PARTITIONED BY (p)' if version != 2 else ''
        lineage = ", 'write.row-lineage'='true'" if version == 3 else ''
        spark.sql("CREATE TABLE " + table + " (id BIGINT, p INT, note STRING) USING iceberg" + partitioning + " LOCATION '" + root + '/v' + str(version) + "' TBLPROPERTIES ('format-version'='" + str(version) + "', 'write.delete.mode'='merge-on-read'" + lineage + " )")
        # The unpartitioned v2 table needs all rows in one file so its partial
        # delete produces a position-delete file rather than removing a file.
        if version == 2:
            spark.sql("INSERT INTO " + table + " SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 1, 'one'), (2L, 2, 'two'), (3L, 1, 'three') AS data(id, p, note)")
        else:
            spark.sql("INSERT INTO " + table + " VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 1, 'three')")
        if version == 2:
            original = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
            original.refresh()
            metadata = original.operations().current()
            first = original.currentSnapshot()
            if first is None:
                raise RuntimeError('v2 initial append has no actual snapshot')
            first_append = {'snapshot_id': int(first.snapshotId()),
                            'timestamp_ms': int(first.timestampMillis()),
                            'table_uuid': str(metadata.uuid())}
        if version > 1:
            spark.sql('DELETE FROM ' + table + ' WHERE id = 1')
            formats = {row.file_format for row in spark.sql('SELECT file_format FROM ' + table + '.files WHERE content = 1').collect()}
            expected = 'PARQUET' if version == 2 else 'PUFFIN'
            if formats != {expected}:
                raise RuntimeError('fixture lacks the required delete artifact: ' + table + ' ' + str(formats))
    spark.sql("ALTER TABLE " + prefix + ".v2 SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')")
    spark.sql('ALTER TABLE ' + prefix + '.v2 CREATE BRANCH kept_branch')
    spark.sql('ALTER TABLE ' + prefix + '.v2 CREATE TAG kept_tag')
    locations = {}
    for version in [1, 2, 3]:
        actual = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, prefix + '.v' + str(version)).location()
        if actual != root + '/v' + str(version):
            raise RuntimeError('actual HMS location differs from this run scratch root: ' + actual)
        locations['v' + str(version)] = actual
    v2 = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, prefix + '.v2')
    v2.refresh()
    metadata = v2.operations().current()
    snapshots = [{'snapshot_id': int(entry.snapshotId()), 'timestamp_ms': int(entry.timestampMillis())}
                 for entry in v2.snapshots()]
    earliest = min(entry['timestamp_ms'] for entry in snapshots)
    firsts = [entry for entry in snapshots if entry['timestamp_ms'] == earliest]
    if (first_append is None or len(firsts) != 1
            or firsts[0] != {key: first_append[key] for key in ['snapshot_id', 'timestamp_ms']}
            or str(metadata.uuid()) != first_append['table_uuid']):
        raise RuntimeError('v2 first append is not the unique earliest retained snapshot')
    result = {'prepared': ns, 'actual_locations': locations, 'first_append': first_append,
              'final_snapshots': snapshots, 'v2_table_uuid': str(metadata.uuid()), 'v2_metadata_location': metadata.metadataFileLocation()}
elif action == 'snapshot':
    namespaces = sorted(row[0] for row in spark.sql('SHOW NAMESPACES IN hms_catalog').collect() if row[0] in [ns, new_ns])
    result = {'namespaces': namespaces, 'tables': {}, 'views': {}, 'metadata_location': {}}
    for namespace in namespaces:
        qualified = 'hms_catalog.' + namespace
        names = sorted(row.tableName for row in spark.sql('SHOW TABLES IN ' + qualified).collect())
        result['tables'][namespace] = names
        try:
            result['views'][namespace] = sorted(row.viewName for row in spark.sql('SHOW VIEWS IN ' + qualified).collect())
        except Exception as error:
            if 'UnsupportedOperationException' not in str(error):
                raise
            result['views'][namespace] = 'unsupported by the Spark HMS catalog'
        for name in names:
            table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, qualified + '.' + name)
            table.refresh()
            # This is the current pointer, not the last historical log entry.
            result['metadata_location'][namespace + '.' + name] = table.operations().current().metadataFileLocation()
elif action == 'cleanup':
    namespaces = [row[0] for row in spark.sql('SHOW NAMESPACES IN hms_catalog').collect() if row[0] in [ns, new_ns]]
    for namespace in namespaces:
        qualified = 'hms_catalog.' + namespace
        for row in spark.sql('SHOW TABLES IN ' + qualified).collect():
            spark.sql('DROP TABLE ' + qualified + '.' + row.tableName + ' PURGE')
        spark.sql('DROP NAMESPACE ' + qualified)
    result = {'cleaned': ns}
else:
    raise ValueError(action)
print('IRU7_FACTS=' + json.dumps(result, sort_keys=True))
spark.stop()
'''


def required(key):
    value = os.environ.get(key)
    if not value:
        raise RuntimeError('source the rendered shared and HMS env files: missing ' + key)
    return value


def spark_inputs():
    defaults = '\n'.join(Path(required(key)).read_text()
                         for key in ['NOVAROCKS_SPARK_DEFAULTS', 'NOVAROCKS_SPARK_HMS_DEFAULTS'])
    compose = ['docker', 'compose', '--env-file', required('NOVA_ENV_COMPOSE_ENV'),
               '-p', required('NOVA_ENV_COMPOSE_PROJECT'),
               '-f', required('NOVA_ENV_COMPOSE_FILE'), 'exec', '-T', 'spark']
    return defaults, compose


def run_spark(action, namespace, new_namespace):
    defaults, compose = spark_inputs()
    payload = io.BytesIO()
    with tarfile.open(fileobj=payload, mode='w') as archive:
        for name, contents in [('fixture.py', SPARK_PROGRAM), ('spark-defaults.conf', defaults)]:
            data = contents.encode()
            entry = tarfile.TarInfo(name)
            entry.size = len(data)
            entry.mode = 0o600
            archive.addfile(entry, io.BytesIO(data))
    script = '''
set -eu
folder="$(mktemp -d)"
trap 'rm -rf -- "$folder"' EXIT
tar -xf - -C "$folder"
/opt/spark/bin/spark-submit --properties-file "$folder/spark-defaults.conf" "$folder/fixture.py" "$@"
'''
    output = subprocess.run(
        [*compose, '/bin/bash', '-c', script, 'hms-fixture', action, namespace,
         new_namespace, required('NOVAROCKS_ICEBERG_HMS_WAREHOUSE')],
        input=payload.getvalue(), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    stdout = output.stdout.decode(errors='replace')
    if output.returncode:
        sys.stderr.write(stdout + output.stderr.decode(errors='replace'))
        raise SystemExit(output.returncode if output.returncode >= 0 else 128 - output.returncode)
    facts = [line.removeprefix('IRU7_FACTS=') for line in stdout.splitlines()
             if line.startswith('IRU7_FACTS=')]
    if len(facts) != 1:
        raise RuntimeError('Spark did not return exactly one HMS facts record:\n' + stdout)
    return json.loads(facts[0])


def s3_request(bucket, parameters, method="GET", key=""):
    """Sign a path-style S3 request using the selected MinIO credentials."""
    endpoint = os.environ['AWS_S3_ENDPOINT'].rstrip('/')
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime('%Y%m%dT%H%M%SZ'), now.strftime('%Y%m%d')
    region = os.environ.get('AWS_REGION', 'us-east-1')
    parsed = urllib.parse.urlsplit(endpoint)
    path = parsed.path + '/' + urllib.parse.quote(bucket, safe='')
    if key:
        path += '/' + urllib.parse.quote(key, safe='/')
    query = '&'.join(urllib.parse.quote(str(k), safe='-_.~') + '=' +
                     urllib.parse.quote(str(v), safe='-_.~') for k, v in sorted(parameters.items()))
    body_hash = hashlib.sha256(b'').hexdigest()
    headers = {'host': parsed.netloc, 'x-amz-content-sha256': body_hash, 'x-amz-date': stamp}
    token = os.environ.get('AWS_SESSION_TOKEN')
    if token:
        headers['x-amz-security-token'] = token
    canonical_headers = ''.join(k + ':' + v.strip() + '\n' for k, v in sorted(headers.items()))
    signed_headers = ';'.join(sorted(headers))
    canonical = '\n'.join([method, path, query, canonical_headers, signed_headers, body_hash])
    scope = day + '/' + region + '/s3/aws4_request'
    signing_key = ('AWS4' + os.environ['AWS_S3_SECRET_ACCESS_KEY']).encode()
    for component in [day, region, 's3', 'aws4_request']:
        signing_key = hmac.new(signing_key, component.encode(), hashlib.sha256).digest()
    string_to_sign = 'AWS4-HMAC-SHA256\n' + stamp + '\n' + scope + '\n' + hashlib.sha256(canonical.encode()).hexdigest()
    signature = hmac.new(signing_key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    headers['Authorization'] = ('AWS4-HMAC-SHA256 Credential=' + os.environ['AWS_S3_ACCESS_KEY_ID'] +
                                '/' + scope + ', SignedHeaders=' + signed_headers + ', Signature=' + signature)
    request = urllib.request.Request(urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, path, query, '')),
                                     headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=30) as response:
        body = response.read()
        return ET.fromstring(body) if body else None


def inventory(namespace, *, new_namespace):
    warehouse = urllib.parse.urlsplit(os.environ['NOVAROCKS_ICEBERG_HMS_WAREHOUSE'])
    if warehouse.scheme != 's3' or not warehouse.netloc:
        raise RuntimeError('HMS fixture must use the generated s3 warehouse')
    base = warehouse.path.strip('/')
    # Include the explicit namespace location and the owner's default locations
    # for attempted sibling namespace/table creations. Never inventory only v3.
    prefixes = [base + '/iru7/' + namespace + '/']
    prefixes += [base + '/' + name + suffix for name in [namespace, new_namespace]
                 for suffix in ['/', '.db/']]
    prefixes = [(warehouse.netloc, prefix) for prefix in prefixes]
    objects = {}
    pages = 0
    xml_ns = {'s': 'http://s3.amazonaws.com/doc/2006-03-01/'}
    for bucket, prefix in dict.fromkeys(prefixes):
        continuation = None
        seen_tokens = set()
        while True:
            parameters = {'list-type': '2', 'prefix': prefix, 'max-keys': '2'}
            if continuation is not None:
                parameters['continuation-token'] = continuation
            root = s3_request(bucket, parameters)
            pages += 1
            for node in root.findall('s:Contents', xml_ns):
                key = node.findtext('s:Key', namespaces=xml_ns)
                object_uri = 's3://' + bucket + '/' + (key or '')
                if not key or not key.startswith(prefix) or object_uri in objects:
                    raise RuntimeError('invalid or duplicate key in paginated inventory')
                etag = node.findtext('s:ETag', namespaces=xml_ns)
                size = node.findtext('s:Size', namespaces=xml_ns)
                if not etag or size is None:
                    raise RuntimeError('S3 inventory omitted etag or size')
                objects[object_uri] = {'etag': etag, 'size': int(size)}
            if root.findtext('s:IsTruncated', namespaces=xml_ns) == 'false':
                break
            continuation = root.findtext('s:NextContinuationToken', namespaces=xml_ns)
            if not continuation or continuation in seen_tokens:
                raise RuntimeError('missing or repeated S3 continuation token')
            seen_tokens.add(continuation)
    return objects, pages


def publish_prepared(receipt, value):
    with tempfile.TemporaryDirectory(prefix=".hms-", dir=receipt.parent) as temporary:
        staged = Path(temporary) / "prepared.json"
        staged.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
        os.link(staged, receipt)


def verify_prepared(receipt, namespace, new_namespace):
    ready = json.loads(receipt.read_text())
    if (ready['schema'] != 'hms-case-input-prepared-v2'
            or ready['namespace'] != namespace or ready['new_namespace'] != new_namespace
            or ready['hms_uri'] != required('NOVAROCKS_ICEBERG_HMS_URI')
            or ready['warehouse'] != required('NOVAROCKS_ICEBERG_HMS_WAREHOUSE')
            or ready['facts']['prepared'] != namespace):
        raise RuntimeError('HMS input differs from the selected namespace pair or service')
    snapshot = ready['facts']['first_append']['snapshot_id']
    if type(snapshot) is not int or not 0 < snapshot <= (1 << 63) - 1:
        raise RuntimeError('HMS snapshot is not a positive Int64')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare', 'verify-prepared', 'before', 'after', 'cleanup'])
    parser.add_argument('namespace')
    parser.add_argument('--new-namespace')
    parser.add_argument('--receipt', type=Path)
    args = parser.parse_args()
    namespace = args.namespace
    sibling = args.new_namespace or namespace + '_new'
    if (not re.fullmatch(r'iru7_[a-z0-9_]+', namespace)
            or sibling != namespace + '_new' or len(sibling) > 63):
        parser.error('select a unique iru7_ namespace and its _new sibling')
    if args.action in ('prepare', 'verify-prepared') and args.receipt is None:
        parser.error(args.action + ' requires --receipt')
    if args.action == 'verify-prepared':
        verify_prepared(args.receipt, namespace, sibling)
        print('HMS_PREPARE_OK')
        return
    if args.action == 'prepare':
        if args.receipt.exists():
            parser.error('HMS preparation will not replace an existing receipt')
        hms_uri = required('NOVAROCKS_ICEBERG_HMS_URI')
        warehouse = required('NOVAROCKS_ICEBERG_HMS_WAREHOUSE')
        facts = run_spark('prepare', namespace, sibling)
        ready = {'schema': 'hms-case-input-prepared-v2', 'namespace': namespace,
                 'new_namespace': sibling, 'hms_uri': hms_uri, 'warehouse': warehouse,
                 'facts': facts}
        publish_prepared(args.receipt, ready)
        print('HMS_PREPARE_OK')
        return
    if args.action == 'cleanup':
        run_spark('cleanup', namespace, sibling)
        # Spark PURGE owns catalog teardown. Remove remaining objects only
        # from the explicit namespace pair, including directory markers.
        objects, _ = inventory(namespace, new_namespace=sibling)
        for uri in objects:
            location = urllib.parse.urlsplit(uri)
            s3_request(location.netloc, {}, method='DELETE', key=location.path.lstrip('/'))
        remaining, _ = inventory(namespace, new_namespace=sibling)
        if remaining:
            raise RuntimeError('HMS fixture objects remain after cleanup')
        print('HMS_CLEANUP_OK')
        return
    workspace = Path(os.environ.get('NOVAROCKS_WORKSPACE_ROOT', Path(__file__).resolve().parents[4]))
    evidence = workspace / 'tests/sql/.runtime/hms-evidence' / namespace
    evidence.mkdir(parents=True, exist_ok=True)
    catalog = run_spark('snapshot', namespace, sibling)
    objects, pages = inventory(namespace, new_namespace=sibling)
    snapshot = {'namespace_family': [namespace, sibling], 'catalog': catalog, 'objects': objects}
    (evidence / (args.action + '.json')).write_text(json.dumps(snapshot, indent=2, sort_keys=True) + '\n')
    if args.action == 'after':
        before = json.loads((evidence / 'before.json').read_text())
        if before != snapshot:
            raise RuntimeError('HMS catalog or object inventory changed; inspect ' + str(evidence))
        print('INVENTORY_UNCHANGED objects=' + str(len(objects)) + ' pages=' + str(pages))
    else:
        if catalog['namespaces'] != [namespace]:
            raise RuntimeError('before snapshot must contain the primary namespace and exclude its sibling')
        if len(catalog['metadata_location']) != 3 or len(objects) <= 2 or pages <= 5:
            raise RuntimeError('before snapshot lacks the complete, paginated three-table fixture')
        print('INVENTORY_CAPTURED objects=' + str(len(objects)) + ' pages=' + str(pages))


if __name__ == '__main__':
    main()
