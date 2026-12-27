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

"""Type, recursion, access and double masking are distinct public errors."""
from g4_common import apply, orders, rule, run_each


def errors(p, c):
    t = orders(p, c)
    sql = f"SELECT id FROM {t}"
    for expression, error in [("(", "INVALID_ROW_FILTER"),
                              ("id IN (SELECT id FROM orders)", "INVALID_ROW_FILTER"),
                              ("max(id)=1", "EXPRESSION_NOT_SCALAR"),
                              ("row_number() OVER ()=1", "EXPRESSION_NOT_SCALAR"),
                              ("grouping(id)=0", "EXPRESSION_NOT_SCALAR"),
                              ("id", "TYPE_MISMATCH"), ("missing=1", "COLUMN_NOT_FOUND")]:
        apply(p, rule(where=expression))
        c.sql(sql, error)
    for expression, error in [("(", "INVALID_COLUMN_MASK"),
                              ("(SELECT phone FROM orders WHERE id=1)", "INVALID_COLUMN_MASK"),
                              ("TRUE", "TYPE_MISMATCH"), ("missing", "COLUMN_NOT_FOUND")]:
        excluded = rule(masks={"phone": expression})
        apply(p, excluded)
        c.sql(sql, error)
        excluded["columns"][0]["allow"] = False
        apply(p, excluded)
        c.expect(sql + " ORDER BY id", [[1], [2], [3]])
        c.denied(f"SELECT phone FROM {t}")
        apply(p, excluded, connector=[rule(masks={"phone": "'x'"})])
        c.sql(sql, "INVALID_COLUMN_MASK")
    apply(p, rule(where="region='east'", denied=["region"]))
    c.denied(sql)


def run(p):
    run_each(p, errors)
