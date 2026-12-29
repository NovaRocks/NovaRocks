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
import java.sql.Types;
import java.util.Properties;

// The same JDBC Connection must survive an expected permission denial and RESET.
class SessionAuthorizationProbe {
    private static void expectIdentity(Statement s, String user, String group) throws SQLException {
        try (var r = s.executeQuery("SELECT current_user, array_join(current_groups(), ',')")) {
            if (!r.next() || !user.equals(r.getString(1)) || !group.equals(r.getString(2)) || r.next()) {
                throw new AssertionError("Unexpected session identity");
            }
        }
    }

    private static void expectOrders(Statement s, String table, boolean masked) throws SQLException {
        try (var r = s.executeQuery("SELECT order_id, amount FROM " + table + " ORDER BY order_id")) {
            if (r.getMetaData().getColumnType(2) != Types.BIGINT || !r.next() || r.getLong(1) != 101) {
                throw new AssertionError("Unexpected order type or row");
            }
            if (masked) {
                if (r.getObject(2) != null || !r.next() || r.getLong(1) != 102 || r.getObject(2) != null) {
                    throw new AssertionError("Expected two masked orders");
                }
            }
            else if (r.getLong(2) != 80) {
                throw new AssertionError("Expected original amount");
            }
            if (r.next()) {
                throw new AssertionError("Unexpected additional row");
            }
        }
    }

    private static void denied(Statement s, String sql) throws SQLException {
        try {
            s.execute(sql);
            throw new AssertionError("Expected a denied change");
        }
        catch (SQLException e) {
            if (!e.getMessage().contains("Access Denied")) {
                throw e;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var mode = args[1];
        var p = new Properties();
        p.setProperty("SSL", "true");
        p.setProperty("SSLTrustStorePath", "/probe/ca.pem");
        p.setProperty("validateConnection", "true");
        p.setProperty("accessToken", Files.readString(Path.of("/probe/jwt")));
        if (mode.equals("proxy")) {
            p.setProperty("user", "proxy");
            p.setProperty("sessionUser", "alice");
        }
        if (mode.equals("session")) {
            p.setProperty("sessionUser", "alice");
        }
        if (mode.equals("user")) {
            p.setProperty("user", "alice");
        }
        try (var connection = DriverManager.getConnection("jdbc:trino://" + args[0], p);
                var s = connection.createStatement()) {
            expectIdentity(s, "alice", "east");
            s.execute("SET SESSION AUTHORIZATION 'reporter'");
            if (mode.equals("proxy")) {
                expectOrders(s, args[2], true);
                denied(s, "SET SESSION AUTHORIZATION admin");
                expectIdentity(s, "reporter", "reports");
                s.execute("RESET SESSION AUTHORIZATION");
                expectOrders(s, args[2], false);
            }
            else {
                expectIdentity(s, "reporter", "reports");
                if (mode.equals("omitted")) {
                    denied(s, "SET SESSION AUTHORIZATION analyst");
                    expectIdentity(s, "reporter", "reports");
                }
                else {
                    s.execute("SET SESSION AUTHORIZATION analyst");
                    expectIdentity(s, "analyst", "analysis");
                }
                s.execute("RESET SESSION AUTHORIZATION");
                expectIdentity(s, "alice", "east");
            }
        }
        System.out.println("JDBC_OK");
    }
}
