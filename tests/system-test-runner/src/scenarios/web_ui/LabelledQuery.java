// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import java.sql.DriverManager;
import java.util.Properties;

/** Runs one query with the labels that a user gives the driver. */
class LabelledQuery {
    public static void main(String[] args) throws Exception {
        Properties options = new Properties();
        options.setProperty("user", args[1]);
        options.setProperty("source", args[2]);
        options.setProperty("clientTags", args[3]);
        try (var connection = DriverManager.getConnection("jdbc:trino://" + args[0], options);
                var statement = connection.createStatement();
                var result = statement.executeQuery("SELECT count(*) FROM TABLE(sequence(1, 1000))")) {
            if (!result.next() || result.getLong(1) != 1000) {
                throw new AssertionError("Unexpected row");
            }
            String id = result.unwrap(io.trino.jdbc.TrinoResultSet.class).getQueryId();
            while (result.next()) {
                throw new AssertionError("Unexpected second row");
            }
            System.out.println("QUERY " + id);
        }
    }
}
