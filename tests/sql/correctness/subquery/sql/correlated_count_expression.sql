-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- query 1
WITH l(id) AS (VALUES 1,2,3), r(k) AS (VALUES 1,1,2)
SELECT id, (SELECT count(*) FROM r WHERE r.k=l.id) AS n,
       (SELECT count(*) FROM r WHERE r.k=l.id) > 0 AS hit,
       (SELECT count(*) FROM r WHERE r.k=l.id) + 1 AS inc,
       (SELECT count(*) FROM r WHERE r.k=l.id GROUP BY r.k) AS grouped_n
FROM l ORDER BY id;

-- query 2
SELECT (SELECT v FROM (VALUES (1,5),(2,6),(2,7)) r(k,v) WHERE r.k=l.x) FROM (VALUES 1) l(x);

-- query 3
SELECT (SELECT 1,2 WHERE FALSE) IS NULL, (SELECT ROW(1,2) WHERE FALSE) IS NULL;

-- query 4
-- @skip_trino=Trino 484 rejects correlated global HAVING. An empty input yields COUNT zero before HAVING removes the row.
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL))
SELECT id, (SELECT count(*)+1 FROM r WHERE r.k=l.id) AS inc,
       (SELECT count(v) FROM r WHERE r.k=l.id) AS n,
       (SELECT count_if(v>1) FROM r WHERE r.k=l.id) AS above,
       (SELECT count(*)-count(v) FROM r WHERE r.k=l.id) AS nulls,
       (SELECT count(*) FROM r WHERE r.k=l.id HAVING count(*)>0) AS remaining,
       (SELECT sum(v) FROM r WHERE r.k=l.id) AS total,
       (SELECT max(v) FROM r WHERE r.k=l.id) AS highest
FROM l ORDER BY id;

-- query 5
SELECT x,(SELECT count(*)+1 FROM (VALUES 1,2) h(v) WHERE v<x) AS inc,
       coalesce((SELECT count(*) FROM (VALUES 1,2) h(v) WHERE v<x),-1) AS n
FROM (VALUES 1,2,2,3) l(x) ORDER BY x;

-- query 6
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT x, (SELECT v FROM (VALUES (1,CAST(NULL AS INTEGER)),(1,NULL)) r(k,v) WHERE k=x) AS v
FROM (VALUES 1) l(x);

-- query 7
SELECT x, abs((SELECT count(*) FROM (VALUES 1,1,2) r(k) WHERE k=x)) AS n
FROM (VALUES 1,2,3) l(x)
WHERE (SELECT count(*) FROM (VALUES 1,2) r(k) WHERE k=x)>0
GROUP BY x HAVING (SELECT count(*) FROM (VALUES 1,1,2) r(k) WHERE k=x)>0
ORDER BY (SELECT count(*) FROM (VALUES 1,1,2) r(k) WHERE k=x);

-- query 8
SELECT (SELECT v FROM (VALUES (2,1),(2,2)) r(k,v) WHERE k=x) AS v FROM (VALUES 1) t(x);

-- query 9
SELECT k, a, (SELECT count(*) FROM (VALUES 1,2) r(v) WHERE v < t.k) AS n FROM (VALUES (1, ARRAY[JSON '1']),(2, ARRAY[JSON '2']),(1,NULL)) t(k, a) ORDER BY k,n,a IS NULL;

-- query 10
-- A WITH query inside a correlated subquery keeps the rows of its one-row result.
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL))
SELECT id, (WITH z AS (SELECT k, v FROM r WHERE v IS NOT NULL) SELECT count(*) FROM z WHERE z.k = l.id) AS n,
       (WITH z AS (SELECT k, v FROM r) SELECT avg(z.v) FROM z WHERE z.k = l.id) AS average,
       (WITH z AS (SELECT v FROM r WHERE k = l.id) SELECT count(z.v) FROM z) AS inner_reads_outer,
       (WITH z AS (SELECT k, v FROM r) SELECT v FROM z WHERE z.k = l.id ORDER BY v DESC NULLS LAST LIMIT 1) AS first_v
FROM l ORDER BY id;

-- query 11
-- The same with a WITH query that is read twice.
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL))
SELECT id, (WITH z AS (SELECT k, v FROM r) SELECT count(*) FROM z x JOIN z y ON x.k = y.k WHERE x.k = l.id) AS n,
       (WITH z AS (SELECT k, v FROM r) SELECT max(x.v) FROM z x JOIN z y ON x.k = y.k WHERE x.k < l.id) AS below
FROM l ORDER BY id;

-- query 12
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL))
SELECT id, id IN (WITH z AS (SELECT k, v FROM r) SELECT z.v FROM z WHERE z.k <= l.id) AS found,
       EXISTS (WITH z AS (SELECT k FROM r) SELECT 1 FROM z WHERE z.k = l.id) AS present
FROM l ORDER BY id;

-- query 13
-- @skip_trino=Trino 484 rejects correlated global HAVING. HAVING removes the only row, so the left row keeps NULL.
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL))
SELECT l.id, u.n FROM l LEFT JOIN LATERAL (
  WITH z AS (SELECT k, v FROM r)
  SELECT count(*) AS n FROM z x JOIN z y ON x.k = y.k WHERE x.k = l.id HAVING count(*) > 1
) u ON TRUE ORDER BY 1;

-- query 14
-- A subquery whose WITH query reads its outer row does not make the query around it depend on that row.
WITH l(id) AS (VALUES 1,2,3), r(k,v) AS (VALUES (1,1),(1,2),(2,NULL)),
     a AS (SELECT id, (WITH z AS (SELECT v FROM r WHERE k = l.id) SELECT count(z.v) FROM z) AS n,
                  EXISTS (WITH z AS (SELECT v FROM r WHERE k = l.id) SELECT 1 FROM z) AS present FROM l)
SELECT x.id, x.n, x.present, y.n AS next_n FROM a x LEFT JOIN a y ON y.id = x.id + 1 ORDER BY 1;
