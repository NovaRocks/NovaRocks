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

"""One-time ORC corpus preparation. Run in an empty output directory."""

import hashlib
import zlib
from pathlib import Path

import pyarrow as pa
import pyarrow.orc as orc


def write(table, **options):
    output = pa.BufferOutputStream()
    orc.write_table(table, output, **options)
    return output.getvalue().to_pybytes()


def save(name, data):
    with Path(f"{name}.orc").open("xb") as f:
        f.write(data)
    print(hashlib.sha256(data).hexdigest(), f" {name}.orc")


# Only the varints and length-delimited fields used by these writer outputs.
def varint(n):
    if n < 128:
        return bytes([n])
    return bytes([128 | (n & 127)]) + varint(n >> 7)


def fields(data):
    def integer():
        nonlocal pos
        n, shift = 0, 0
        while True:
            byte = data[pos]
            pos += 1
            n |= (byte & 127) << shift
            if byte < 128:
                return n
            shift += 7

    pos = 0
    result = {}
    while pos < len(data):
        key = integer()
        value = integer()
        if key % 8 == 2:
            end = pos + value
            value = data[pos:end]
            pos = end
        elif key % 8 != 0:
            raise ValueError(key)
        result.setdefault(key >> 3, []).append(value)
    return result


def pack(message):
    out = bytearray()
    for tag, items in message.items():
        for item in items:
            if isinstance(item, int):
                out.extend(varint(tag * 8) + varint(item))
            else:
                out.extend(varint(tag * 8 + 2) + varint(len(item)) + item)
    return bytes(out)


# The small ZLIB messages fit in one ORC block.
def inflate(data):
    header = int.from_bytes(data[:3], "little")
    assert (header >> 1) == len(data) - 3
    return data[3:] if header & 1 else zlib.decompress(data[3:], -15)


def deflate(data):
    body = zlib.compress(data, wbits=-15)
    return (len(body) << 1).to_bytes(3, "little") + body


def split(data):
    start = len(data) - data[-1] - 1
    ps = fields(data[start:-1])
    footer = start - ps[1][0]
    meta = footer - ps[5][0]
    decode = inflate if ps.get(2) == [1] else bytes
    return (data[:meta], fields(decode(data[meta:footer])) if meta < footer else {},
            fields(decode(data[footer:start])), ps)


def combine(body, metadata, footer, ps):
    encode = deflate if ps.get(2) == [1] else bytes
    m = encode(pack(metadata)) if metadata else b""
    f = encode(pack(footer))
    p = pack({**ps, 1: [len(f)], 5: [len(m)]})
    return body + m + f + p + bytes([len(p)])


def orders():
    schema = pa.schema([
        ("buyer", pa.struct([("id", pa.int64()), ("name", pa.string())])),
        pa.field("total", pa.int64(), metadata={"iceberg.id": "17"}),
        ("order_id", pa.int64()),
    ])
    rows = [{"buyer": {"id": i, "name": name}, "total": i * 100, "order_id": i}
            for i, name in enumerate(["Alice", "Bob", "Carol", "Dan"], 11)]
    table = pa.Table.from_pylist(rows, schema)
    original = write(table, stripe_size=1, batch_size=2)
    save("orders", original)
    compressed = write(table, stripe_size=1, batch_size=2, compression="ZLIB")
    save("orders_zlib", compressed)
    # Keep all lengths and the block header. DEFLATE BTYPE=3 is reserved.
    ps = fields(compressed[-1 - compressed[-1] : -1])
    offset = len(compressed) - 1 - compressed[-1] - ps[1][0]
    assert compressed[offset] & 1 == 0
    payload = offset + 3
    save("bad_zlib", compressed[:payload] + b"\x07" + compressed[payload + 1 :])

    body, m, f, ps = split(original)
    # A large user metadata value forces the second tail request.
    f[5] = [pack({1: [b"pad"], 2: [b"x" * 65536]})]
    save("large_tail", combine(body, m, f, ps))
    del f[5]
    save("rows_mismatch", combine(body, m, {**f, 6: [5]}, ps))
    for name, tag, values in [
        ("rows_zero", 5, [0]), ("rows_missing", 5, []),
        ("footer_zero", 4, [0]), ("footer_missing", 4, []),
        ("extent_overflow", 1, [2**64 - 1]), ("extent_outside", 1, [len(body)]),
        ("rows_overflow", 5, [2**64 - 1]),
    ]:
        first = fields(f[3][0])
        entries = [pack({**first, tag: values}), f[3][1]]
        save(name, combine(body, m, {**f, 3: entries}, ps))

    # An empty table still has a schema and a complete tail.
    empty = write(pa.table({"order_id": pa.array([], type=pa.int64())}))
    save("empty", empty)
    body, m, f, ps = split(empty)
    save("empty_nonzero", combine(body, m, {**f, 6: [1]}, ps))
    save("zero_bytes", b"")

    # A root STRUCT with no children has no data streams.
    stripe = pack({2: [pack({1: [0]})]})
    info = pack({1: [3], 2: [0], 3: [0], 4: [len(stripe)], 5: [1]})
    footer = {1: [3], 2: [len(stripe)], 3: [info], 4: [pack({1: [12]})], 6: [1]}
    save("zero_data", combine(b"ORC" + stripe, {}, footer, ps))
    missing = pa.table({"order_id": [11, 12]})
    save("missing_buyer", write(missing))
    save("empty_struct", write(missing.add_column(
        0, "buyer", pa.array([{}, None], type=pa.struct([]))
    )))


def attributes():
    body, m, f, ps = split(Path("orders.orc").read_bytes())
    save("encrypted", combine(body, m, {**f, 10: [b""]}, ps))
    nodes = f[4].copy()
    nodes[1] = pack({**fields(nodes[1]), 1: [99]})
    save("unknown_branch", combine(body, m, {**f, 4: nodes}, ps))
    nodes = f[4].copy()
    nodes[2] = pack({**fields(nodes[2]), 7: [pack({1: [b"iceberg.id"], 2: [b"31"]})]})
    total = fields(nodes[4])
    total[7].extend([
        pack({1: [b"iceberg.id"], 2: [b"18"]}),
        pack({1: [b"vendor"]}),
        pack({2: [b"tag"]}),
    ])
    nodes[4] = pack(total)
    save("attributes", combine(body, m, {**f, 4: nodes}, ps))


def booleans():
    def source(value, compressed):
        table = pa.table({"flag": pa.array([value], type=pa.bool_()), "order_id": [11]})
        return write(table, compression="ZLIB" if compressed else "UNCOMPRESSED")

    original = source(True, False)
    save("bool_none", original)
    body, m, f, ps = split(original)
    save("bool_omitted", combine(body, m, f, {**ps, 2: []}))
    save("unknown_compression", combine(body, m, f, {**ps, 2: [99]}))
    for index, name in enumerate(["unknown_root", "unknown_leaf"]):
        nodes = f[4].copy()
        nodes[index] = pack({**fields(nodes[index]), 1: [99]})
        save(name, combine(body, m, {**f, 4: nodes}, ps))
    save("no_stats", combine(body, {}, {**f, 7: []}, ps))

    for compressed in [False, True]:
        for level in ["file", "stripe"]:
            for variant in ["absent", "empty", "zero", "true", "no_count"]:
                body, m, f, ps = split(source(None if variant == "zero" else True, compressed))
                stripe = fields(m[1][0])
                columns = f[7] if level == "file" else stripe[1]
                flag = fields(columns[1])
                if variant == "absent":
                    flag.pop(5)
                elif variant != "true":
                    flag[5] = [b""]
                    if variant == "no_count":
                        flag.pop(1)
                columns[1] = pack(flag)
                m[1] = [pack(stripe)]
                name = f"bool_{level}_{variant}" + ("_zlib" if compressed else "")
                save(name, combine(body, m, f, ps))


def scalar(field, type_fields, encoding, streams):
    # No indexes or optional statistics. The other column always decodes to 11.
    data = bytearray()
    descriptors = []
    for column, kind, content in streams + [(2, 1, b"\xff\x16")]:
        descriptors.append(pack({1: [kind], 2: [column], 3: [len(content)]}))
        data.extend(content)
    direct = pack({1: [0]})
    tail = pack({1: descriptors, 2: [direct, pack(encoding), direct]})
    directory = pack({1: [3], 2: [0], 3: [len(data)], 4: [len(tail)], 5: [1]})
    root = pack({1: [12], 2: [b"\x01\x02"], 3: [field, b"order_id"]})
    footer = {
        1: [3], 2: [len(data) + len(tail)], 3: [directory],
        4: [root, pack(type_fields), pack({1: [4]})], 6: [1],
    }
    return combine(b"ORC" + data + tail, {}, footer, {2: [0], 4: [b"\x00\x0c"], 8000: [b"ORC"]})


def binary():
    for suffix, direct, length, index in [
        ("", 0, bytes.fromhex("ff 01"), bytes.fromhex("ff 00")),
        ("_v2", 2, bytes.fromhex("40 00 80"), bytes.fromhex("40 00 00")),
    ]:
        streams = [(1, 2, length), (1, 1, b"A")]
        save("binary_direct" + suffix, scalar(b"payload", {1: [8]}, {1: [direct]}, streams))
        dictionary = {1: [direct + 1], 2: [1]}
        streams = [(1, 1, index), (1, 3, b"A"), (1, 2, length)]
        for name, kind in [("string", 7), ("binary", 8)]:
            save(name + "_dictionary" + suffix,
                 scalar(b"payload", {1: [kind]}, dictionary, streams))


def decimals():
    for name, coefficient, scale in [
        ("exact", 123, 2), ("up", 123, 1), ("down", 1230, 3),
        ("remainder", 1234, 3), ("negative", -123, 2), ("null", None, None),
        ("overflow", 2**125, 1), ("precision", 10**9, 2),
    ]:
        if coefficient is None:
            streams = [(1, 0, b"\xff\x00"), (1, 1, b""), (1, 5, b"")]
        else:
            encoded = varint(coefficient * 2 if coefficient >= 0 else -coefficient * 2 - 1)
            streams = [(1, 1, encoded), (1, 5, b"\xff" + varint(scale * 2))]
        save("decimal_" + name,
             scalar(b"amount", {1: [14], 5: [9], 6: [2]}, {1: [0]}, streams))


def pruning():
    table = pa.table({"id": [-4, 1, 5, 6, 9, 10], "payload": ["x"] * 6})
    body, m, f, ps = split(write(table, stripe_size=1, batch_size=2))
    assert len(m[1]) == 3
    # Omit the first lower endpoint. The upper endpoint is positive.
    first = fields(m[1][0])
    stats = fields(first[1][1])
    bounds = fields(stats[2][0])
    del bounds[1]
    stats[2] = [pack(bounds)]
    first[1][1] = pack(stats)
    m[1][0] = pack(first)
    save("pruning", combine(body, m, f, ps))


if __name__ == "__main__":
    orders()
    attributes()
    booleans()
    binary()
    decimals()
    pruning()
