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

"""Regenerate in an empty directory with Python 3 and PyArrow 23.0.1."""
import sys
from pathlib import Path

import pyarrow as pa

corpus = Path(__file__).resolve().parents[5] / "storage/fs/tests/data/writer-corpus/orc"
sys.path.insert(0, str(corpus))
from generate import combine, fields, pack, save, split, write


def annotate(source, ids):
    body, metadata, footer, postscript = split(source)
    types = list(footer[4])
    for ordinal, identity in ids.items():
        node = fields(types[ordinal])
        node[7] = [pack({1: [b"iceberg.id"], 2: [str(identity).encode()]})]
        types[ordinal] = pack(node)
    return combine(body, metadata, {**footer, 4: types}, postscript)


if __name__ == "__main__":
    # Preserve the exact physical stripes. The scan asks for ID 1 under a
    # different name and ignores the nested buyer and original total (17).
    orders = (corpus / "orders.orc").read_bytes()
    save("orders_ids", annotate(orders, {1: 3, 2: 4, 3: 5, 5: 1}))

    lineage = pa.table({"order_id": [11, 12, 13, 14],
                        "source_id": [70, None, None, 900],
                        "source_sequence": [None, 8, 9, None]})
    data = write(lineage, stripe_size=1, batch_size=2)
    save("lineage", annotate(data, {1: 1, 2: 2147483540, 3: 2147483539}))

    # The raw values are identical for all four encodings. Only BINARY
    # changes its declared encoding. The independent id column stays valid.
    from stripes import file, literals, root, stripe

    def scalar(kind, identity, **attributes):
        attrs = {"id": identity, **attributes}
        return {1: [kind], 7: [pack({1: [("iceberg." + key).encode()],
                                     2: [str(value).encode()]}) for key, value in attrs.items()]}

    types = [root(b"id", b"bytes", b"fixed", b"uuid", b"unmarked", b"clock", b"day"),
             scalar(4, 1), scalar(8, 2, **{"binary-type": "BINARY"}),
             scalar(8, 3, **{"binary-type": "FIXED", "length": 16}),
             scalar(8, 4, **{"binary-type": "UUID"}), scalar(8, 5),
             scalar(4, 6, **{"long-type": "TIME"}), scalar(15, 7)]
    for encoding in range(4):
        streams = [(1, 1, literals([11, 12, 13, 14]))]
        for col in range(2, 6):
            # Length 16, repeated three times. RLEv2 uses short repeat.
            length = b"\x00\x10" if encoding >= 2 else b"\x00\x00\x10"
            streams.extend([(col, 0, b"\xff\xb0"), (col, 1, bytes(range(128, 144)) * 3),
                            (col, 2, length)])
        streams.extend([(6, 1, literals([0, 1, 86_399_999_999, 1_234_567])),
                        (7, 1, literals([-1, 0, 11016, 120530]))])
        file(f"scalars_{encoding}", types,
             [stripe(4, [0, 0] + [encoding] * 4 + [0, 0], streams)])
