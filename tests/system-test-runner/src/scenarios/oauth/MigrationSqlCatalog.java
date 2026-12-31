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

// Use one physical connection. An authorization error must leave both the
// SQL user and the client-supplied catalog inputs usable for the next request.
class MigrationSqlCatalog {
    private static void identity(Statement statement, String user, String group) throws SQLException {
        try (var rows = statement.executeQuery("SELECT current_user, array_join(current_groups(), ',')")) {
            if (!rows.next() || !user.equals(rows.getString(1)) || !group.equals(rows.getString(2)) || rows.next()) {
                throw new AssertionError("Unexpected user or groups");
            }
        }
    }

    private static void check(Statement statement, String schema, boolean masked, boolean notes) throws SQLException {
        boolean sawOrders = false;
        boolean sawNotes = false;
        try (var tables = statement.executeQuery("SHOW TABLES FROM " + schema)) {
            while (tables.next()) {
                sawOrders |= "orders".equals(tables.getString(1));
                sawNotes |= "east_notes".equals(tables.getString(1));
            }
        }
        if (!sawOrders || sawNotes != notes) {
            throw new AssertionError("Unexpected catalog visibility");
        }
        try (var rows = statement.executeQuery("SELECT order_id, amount FROM " + schema + ".orders ORDER BY order_id")) {
            if (rows.getMetaData().getColumnType(2) != Types.BIGINT || !rows.next() || rows.getLong(1) != 101) {
                throw new AssertionError("Unexpected order type or first row");
            }
            if (masked) {
                if (rows.getObject(2) != null || !rows.next() || rows.getLong(1) != 102 || rows.getObject(2) != null) {
                    throw new AssertionError("Expected two masked orders");
                }
            }
            else if (rows.getLong(2) != 80) {
                throw new AssertionError("Incorrect amount");
            }
            if (rows.next()) {
                throw new AssertionError("Unexpected remaining row");
            }
        }
    }

    private static void reject(Statement statement, String user) throws SQLException {
        try {
            statement.execute("SET SESSION AUTHORIZATION '" + user + "'");
            throw new AssertionError("Unexpected authorization");
        }
        catch (SQLException failure) {
            if (!failure.getMessage().contains("Access Denied")) {
                throw failure;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var properties = new Properties();
        properties.setProperty("SSL", "true");
        properties.setProperty("SSLTrustStorePath", "/probe/ca.pem");
        properties.setProperty("accessToken", Files.readString(Path.of("/probe/login")));
        properties.setProperty("validateConnection", "true");
        String mode = args[2];
        boolean proxy = !mode.startsWith("repeat-");
        if (proxy || mode.equals("repeat-user")) {
            properties.setProperty("user", proxy ? "proxy" : "alice");
        }
        if (proxy || mode.equals("repeat-session")) {
            properties.setProperty("sessionUser", "alice");
        }
        if (mode.equals("east") || mode.equals("west")) {
            properties.setProperty("extraCredentials", "token:" + Files.readString(Path.of("/probe/grant")));
        }
        try (var connection = DriverManager.getConnection("jdbc:trino://" + args[0], properties);
                var statement = connection.createStatement()) {
            identity(statement, "alice", "east");
            if (proxy) {
                check(statement, args[1], false, !mode.equals("west"));
            }
            statement.execute("SET SESSION AUTHORIZATION 'reporter'");
            identity(statement, "reporter", "reports");
            if (proxy) {
                check(statement, args[1], true, args[1].startsWith("shared.") || mode.equals("east"));
                reject(statement, "admin");
                identity(statement, "reporter", "reports");
            }
            else if (mode.equals("repeat-omitted")) {
                reject(statement, "analyst");
                identity(statement, "reporter", "reports");
            }
            else {
                statement.execute("SET SESSION AUTHORIZATION 'analyst'");
                identity(statement, "analyst", "analysis");
            }
            statement.execute("RESET SESSION AUTHORIZATION");
            identity(statement, "alice", "east");
            if (proxy) {
                check(statement, args[1], false, !mode.equals("west"));
            }
        }
        System.out.println("JDBC_OK");
    }
}
