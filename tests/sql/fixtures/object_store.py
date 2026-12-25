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


"""Place, copy and look for exact S3 objects without going through NovaRocks.

Credentials and the endpoint come from the environment that the SQL runner gives
to a shell step.
"""

import argparse
import base64
import datetime
import hashlib
import hmac
import os
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ElementTree

XML = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


def call(method, uri, body=b"", query=(), headers=()):
    """Send one path-style S3 request that is signed with AWS Signature Version 4."""
    location = urlsplit(uri)
    if location.scheme not in ("s3", "s3a") or not location.netloc:
        raise SystemExit(f"expected an s3 URI, got {uri!r}")
    endpoint = urlsplit(os.environ["AWS_S3_ENDPOINT"])
    region = os.environ.get("AWS_REGION", "us-east-1")
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    path = f"{endpoint.path.rstrip('/')}/{location.netloc}{quote(location.path, safe='/-_.~')}"
    parameters = "&".join(
        f"{quote(key, safe='-_.~')}={quote(value, safe='-_.~')}" for key, value in sorted(query))
    digest = hashlib.sha256(body).hexdigest()
    signed = {"host": endpoint.netloc, "x-amz-content-sha256": digest, "x-amz-date": stamp,
              **dict(headers)}
    if token := os.environ.get("AWS_SESSION_TOKEN"):
        signed["x-amz-security-token"] = token
    names = ";".join(sorted(signed))
    canonical = "\n".join([
        method, path, parameters,
        "".join(f"{name}:{value}\n" for name, value in sorted(signed.items())), names, digest,
    ])
    scope = f"{day}/{region}/s3/aws4_request"
    key = ("AWS4" + os.environ["AWS_S3_SECRET_ACCESS_KEY"]).encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    text = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    signed["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={os.environ['AWS_S3_ACCESS_KEY_ID']}/{scope}, "
        f"SignedHeaders={names}, Signature={signature}")
    url = f"{endpoint.scheme}://{endpoint.netloc}{path}{'?' + parameters if parameters else ''}"
    request = Request(url, data=body if method == "PUT" else None, headers=signed, method=method)
    with urlopen(request, timeout=30) as response:
        return response.read()


def put(uri, body):
    call("PUT", uri, body)


def copy(source, destination):
    origin = urlsplit(source)
    call("PUT", destination, headers=[
        ("x-amz-copy-source", quote(f"/{origin.netloc}{origin.path}", safe="/-_.~"))])


def exists(uri):
    try:
        call("HEAD", uri)
    except HTTPError as error:
        if error.code == 404:
            return False
        raise
    return True


def list_objects(prefix):
    """Return every object URI below a prefix."""
    location = urlsplit(prefix)
    bucket, found, token = f"s3://{location.netloc}", [], None
    while True:
        query = [("list-type", "2"), ("prefix", location.path.lstrip("/"))]
        if token:
            query.append(("continuation-token", token))
        page = ElementTree.fromstring(call("GET", bucket, query=query))
        found += [f"{bucket}/{key.text}" for key in page.findall("s3:Contents/s3:Key", XML)]
        if page.findtext("s3:IsTruncated", namespaces=XML) != "true":
            return found
        token = page.findtext("s3:NextContinuationToken", namespaces=XML)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    place = actions.add_parser("put", help="write one file's bytes to each URI")
    place.add_argument("file", type=Path)
    place.add_argument("uri", nargs="+")
    place.add_argument("--base64", action="store_true", help="decode the file first")
    place.add_argument("--sha256", help="refuse any other content")
    duplicate = actions.add_parser("copy", help="copy one object to each URI")
    duplicate.add_argument("source", help="an object, or a prefix that holds exactly one object")
    duplicate.add_argument("uri", nargs="+")
    for name in ("present", "absent"):
        actions.add_parser(name, help=f"fail unless every object is {name}") \
            .add_argument("uri", nargs="+")
    args = parser.parse_args()
    match args.action:
        case "put":
            body = args.file.read_bytes()
            if args.base64:
                body = base64.b64decode(body)
            if args.sha256 and hashlib.sha256(body).hexdigest() != args.sha256:
                raise SystemExit(f"{args.file} has unexpected content")
            for uri in args.uri:
                put(uri, body)
        case "copy":
            source = args.source
            if source.endswith("/"):
                objects = list_objects(source)
                if len(objects) != 1:
                    raise SystemExit(f"expected one object below {source}, found {objects}")
                source, = objects
            for uri in args.uri:
                copy(source, uri)
        case "present" | "absent":
            wrong = [uri for uri in args.uri if exists(uri) != (args.action == "present")]
            if wrong:
                raise SystemExit(f"expected {args.action}: {wrong}")
    print("OBJECTS_READY")


if __name__ == "__main__":
    sys.exit(main())
