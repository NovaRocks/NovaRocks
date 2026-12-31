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

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

class CatalogCredentialsProbe {
    private static void read(Statement statement, String reader) throws SQLException {
        try (var rows = statement.executeQuery(
                "SELECT current_user, v FROM peruser.personal.orders ORDER BY v")) {
            for (int expected : new int[] {101, 102}) {
                if (!rows.next() || !reader.equals(rows.getString(1)) || rows.getInt(2) != expected) {
                    throw new AssertionError("Unexpected session or row");
                }
            }
            if (rows.next()) {
                throw new AssertionError("Unexpected extra order");
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var p = new Properties();
        p.setProperty("user", "alice");
        p.setProperty("SSL", "true");
        p.setProperty("SSLTrustStorePath", "/probe/ca.pem");
        p.setProperty("accessToken", Files.readString(Path.of("/probe/jwt")));
        String url = "jdbc:trino://127.0.0.1:" + args[0];
        for (String bad : new String[] {"a:", "a:x;a:y", "a:with space", "a:ñ"}) {
            p.setProperty("extraCredentials", bad);
            try (var ignored = DriverManager.getConnection(url, p)) {
                throw new AssertionError("Accepted invalid extra credential");
            }
            catch (SQLException expected) {
                // Connection properties are validated before submitting a statement.
            }
        }
        p.setProperty("extraCredentials", Files.readString(Path.of("/probe/input")));
        try (var conn = DriverManager.getConnection(url, p);
                var statement = conn.createStatement()) {
            read(statement, "alice");
            statement.execute("SET SESSION AUTHORIZATION 'reporter'");
            read(statement, "reporter");
            statement.execute("RESET SESSION AUTHORIZATION");
            read(statement, "alice");
        }
        System.out.println("ok");
    }
}
