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


"""Build independent ORC stripe fixtures from the ORC v1 protobuf and RLE encodings."""
import struct

from generate import combine, deflate, pack, save, varint


def repeated(n, value):
    # RLEv1, unsigned, zero delta.
    return (b"\x7f\x00" + varint(value)) * (n // 130) + (
        bytes([n % 130 - 3, 0]) + varint(value) if n % 130 >= 3 else
        (bytes([256 - n % 130]) + varint(value) * (n % 130) if n % 130 else b"")
    )


def root(*names, ids=None):
    return {1: [12], 2: [bytes(ids or range(1, len(names) + 1))], 3: list(names)}


def stripe(rows, columns, streams, zone=None):
    data = bytearray()
    sequence = []
    for col, kind, content in streams:
        entry = {2: [col], 3: [len(content)]}
        if kind is not None:
            entry[1] = [kind]
        data.extend(content)
        sequence.append(pack(entry))
    tail = {1: sequence, 2: [pack(c if isinstance(c, dict) else {1: [c]}) for c in columns]}
    if zone is not None:
        tail[3] = [zone]
    return rows, data, pack(tail)


def file(name, types, stripes, compressed=False, calendar=None):
    directory = []
    data = bytearray(b"ORC")
    total = 0
    for rows, body, tail in stripes:
        if compressed:
            tail = deflate(tail)
        directory.append(pack({1: [len(data)], 2: [0], 3: [len(body)], 4: [len(tail)], 5: [rows]}))
        total += rows
        data.extend(body)
        data.extend(tail)
    ps = {2: [int(compressed)], 4: [b"\x00\x0c"], 8000: [b"ORC"]}
    if compressed:
        ps[3] = [262144]
    footer = {1: [3], 2: [len(data)-3], 3: directory, 4: [pack(t) for t in types], 6: [total]}
    if calendar is not None:
        footer[11] = [calendar]
    save(name, combine(bytes(data), {}, footer, ps))


def make():
    long = {1: [4]}
    double = {1: [6]}
    binary = {1: [8]}
    types = [root(b"v", b"id"), long, long]
    one = b"\xff\x16"
    for label, zone in [("empty", b""), ("bad", b"Mars/Moon"), ("utc", b"UTC"), ("local", b"Asia/Shanghai")]:
        file("zone_" + label, types, [stripe(1, [0]*3, [(1, 1, one), (2, 1, one)], zone)])
    for label, present, encoding, kind in [
        ("short", b"\xff\xff", [0, 0, 0], 0),
        ("truncated", b"\xfe\xff", [0, 0, 0], 0),
        ("valid", b"\xfe\xff\x80", [0, 0, 0], 0),
        ("default", b"\xfe\xff\x80", [0, {}, 0], None),
        ("encoding", b"\xfe\xff\x80", [0, 99, 0], 0),
        ("stream", b"\xfe\xff\x80", [0, 0, 0], 99),
        ("missing", b"\xfe\xff\x80", [0], 0),
    ]:
        streams = [(1, kind, present), (1, 1, repeated(9, 22)), (2, 1, repeated(9, 24))]
        if kind == 99:
            streams.insert(0, (1, 0, present))
        file("present_" + label, types, [stripe(9, encoding, streams)])
    for suffix, bits in [("plain", []), ("short", [(2, 0, b"\xff")])]:
        file("empty_child_" + suffix, [root(b"buyer", b"id", ids=[1, 4]),
             root(b"child", b"other", ids=[2, 3]), {1: [12]}, long, long], [
             stripe(2, [0]*5, [(1, 0, b"\xff\x80")] + bits + [(3, 1, one), (4, 1, b"\xfe\x16\x18")])])
    file("nested_decimal", [root(b"buyer", b"id", ids=[1, 3]), root(b"amt", ids=[2]),
          {1: [14], 5: [9], 6: [2]}, long], [stripe(1, [0]*4, [
              (2, 1, varint(2468)), (2, 5, b"\xff\x06"), (3, 1, one)])])
    for suffix, enc, length, index in [("", 1, b"\xff\x01", b"\xff\x00"),
                                       ("_v2", 3, b"\x40\x00\x80", b"\x40\x00\x00")]:
        dictionary = {1: [enc], 2: [1]}
        file("nested_binary" + suffix, [root(b"row", b"id", ids=[1, 3]), root(b"v", ids=[2]), binary, long],
             [stripe(1, [0, 0, dictionary, 0], [(2, 1, index), (2, 3, b"A"), (2, 2, length), (3, 1, one)])])
    blob = b"Q" * 40000
    file("binary_change", [root(b"v", b"id"), binary, binary], [
        stripe(1, [0, 0, 0], [(1, 2, b"\xff\x01"), (1, 1, b"A"), (2, 2, b"\xff" + varint(len(blob))), (2, 1, blob)]),
        stripe(1, [0, {1: [1], 2: [1]}, 0], [(1, 1, b"\xff\x00"), (1, 3, b"A"), (1, 2, b"\xff\x01"),
             (2, 2, b"\xff" + varint(len(blob))), (2, 1, blob)])])
    file("zero_stream", [root(b"v"), binary], [stripe(1,[0,0],[(1,2,b"\xff\x00"),(1,1,b"")])])
    width = 256 * 1024
    file("wide_dictionary", [root(b"v"), {1: [7]}], [stripe(15,[0,{1:[1],2:[1]}],[
        (1,1,repeated(15,0)),(1,2,b"\xff" + varint(width)),(1,3,b"Z"*width)])])
    n = 65536
    file("ranges", [root(b"a", b"b", b"c", b"d", b"e"), double, long, double, double, double],
         [stripe(n, [0]*6, [(i, 1, repeated(n, 4) if i == 2 else struct.pack("<d", i)*n) for i in range(1,6)])])
    for bad in [False, True]:
        first = deflate(struct.pack("<d", 11)*1024)
        second = deflate(struct.pack("<d", 12)*1024)
        if bad:
            second = second[:3] + b"\x07" + second[4:]
        file("block_bad" if bad else "block_good", [root(b"a"), double],
             [stripe(2048, [0,0], [(1,1,first+second)])], compressed=True)


def literals(values, signed=True):
    # RLEv1 literal run. Only DATA is signed for timestamps.
    if signed:
        values = [2 * n if n >= 0 else -2 * n - 1 for n in values]
    return bytes([256 - len(values)]) + b"".join(varint(n) for n in values)


def timestamp(column, pairs):
    seconds = literals([s - 1420070400 for s, _ in pairs])
    nanos = literals([n << 3 for _, n in pairs], signed=False)
    return [(column, 1, seconds), (column, 5, nanos)]


def times():
    types = [root(b"local_us", b"local_ns", b"instant_us", b"instant_ns")]
    streams = []
    for column in range(1, 5):
        micros = column in (1, 3)
        attrs = [pack({1: [b"iceberg.id"], 2: [str(column).encode()]}),
                 pack({1: [b"iceberg.timestamp-unit"], 2: [b"MICROS" if micros else b"NANOS"]})]
        types.append({1: [9 if column <= 2 else 18], 7: attrs})
        streams.append((column, 0, b"\xff\xdf"))  # NULL at row 2
        streams.extend(timestamp(column, [
            (-1, 0), (-1, 1000), (-1, 1000000), (0, 1000),
            (10413792000, 123456000) if micros else (-2, 1),
            (1583650799, 0), (1583650800, 0),
        ]))
    for label, zone in [("missing", None), ("utc", b"UTC"), ("local", b"America/New_York"), ("empty", b"")]:
        file("time_" + label, types, [stripe(8, [0]*5, streams, zone)])

    # A NULL parent followed by one list containing one DATE -> TIMESTAMP entry.
    types = [root(b"wrapper"), root(b"events", ids=[2]), {1: [10], 2: [b"\x03"]},
             {1: [11], 2: [b"\x04\x05"]}, {1: [15]}, {1: [9]}]
    nested = [(1, 0, b"\xff\x40"), (2, 2, b"\xff\x01"), (3, 2, b"\xff\x01"), (4, 1, literals([1]))]
    file("time_nested", types, [stripe(2, [0]*6, nested + timestamp(5, [(-1, 1000)]))])

    # Both sides of the Julian/Gregorian transition, in epoch days.
    days = [-141427, -141428]
    types = [root(b"day", b"midnight"), {1: [15]}, {1: [9]}]
    streams = [(1, 1, literals(days))] + timestamp(2, [(day * 86400, 0) for day in days])
    for label, calendar in [("unmarked", None), ("hybrid", 1), ("proleptic", 2)]:
        file("time_" + label, types, [stripe(2, [0]*3, streams)], calendar=calendar)


if __name__ == "__main__":
    make()
    times()
