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

CREATE TABLE customers (
    customer_id INT PRIMARY KEY
) ENGINE=InnoDB;

INSERT INTO customers VALUES (7), (9);

CREATE TABLE orders (
    order_id BIGINT UNSIGNED PRIMARY KEY,
    customer_id INT NOT NULL,
    status_id INT NOT NULL,
    status VARCHAR(16) COLLATE utf8mb4_general_ci,
    status_default VARCHAR(16)
) ENGINE=InnoDB;

INSERT INTO orders VALUES
    (1, 7, 1, 'PAID', 'PAID'),
    (2, 7, 1, 'paid', 'paid'),
    (3, 9, 1, 'PAID ', 'PAID '),
    (4, 9, 0, NULL, NULL),
    (18446744073709551615, 11, 1, 'PAID', 'PAID');
