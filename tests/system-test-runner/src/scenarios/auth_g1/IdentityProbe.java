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
import java.util.Properties;

class IdentityProbe {
    public static void main(String[] args) throws Exception {
        String url = args[0];
        String user = args[1];
        boolean secure = url.startsWith("https://");
        boolean validate = Boolean.parseBoolean(args[3]);
        int expected = Integer.parseInt(args[5]);
        String expectedUser = args.length > 6 ? args[6] : user;
        String outcome = args.length > 7 ? args[7] :
                (expected > 0 ? "success" : validate ? "validation" : "cleartext");
        Properties options = new Properties();
        options.setProperty("user", user);
        options.setProperty("SSL", Boolean.toString(secure));
        if (secure) {
            options.setProperty("SSLTrustStorePath", "/probe/ca.pem");
        }
        if (args[2].equals("password")) {
            options.setProperty("password", Files.readString(Path.of("/probe/password")));
        }
        if (args[2].equals("token")) {
            options.setProperty("accessToken", Files.readString(Path.of("/probe/token")));
        }
        if (validate) {
            options.setProperty("validateConnection", "true");
        }
        boolean connected = false;
        try (var connection = DriverManager.getConnection("jdbc:trino://" + url.split("://", 2)[1], options)) {
            connected = true;
            try (var statement = connection.createStatement();
                var result = statement.executeQuery(args[4])) {
                int rows = 0;
                while (result.next()) {
                    if (!expectedUser.equals(result.getString(1)) || result.getLong(2) != ++rows
                            || !result.getString(3).equals("x".repeat(65536))) {
                        throw new AssertionError("Unexpected identity or row");
                    }
                }
                if (!outcome.equals("success") || rows != expected) throw new AssertionError("Unexpected row count");
                System.out.println("JDBC_OK user=" + expectedUser + " rows=" + rows + " validate=" + validate);
            }
        }
        catch (SQLException rejected) {
            String error = rejected.getMessage().toLowerCase(java.util.Locale.ROOT);
            if (!connected && outcome.equals("validation") && validate && (error.contains("unauthorized") || error.contains("401")
                    || error.contains("authentication") || error.contains("credentials"))) {
                System.out.println("JDBC_REJECTED validation");
            }
            else if (!connected && outcome.equals("cleartext") && !secure && (error.contains("ssl") || error.contains("tls"))) {
                System.out.println("JDBC_REJECTED cleartext");
            }
            else if (connected && outcome.equals("statement") && validate
                    && (error.contains("permission") || error.contains("impersonat") || error.contains("access denied"))) {
                System.out.println("JDBC_REJECTED statement");
            }
            else throw new AssertionError("Unexpected JDBC failure during " + (connected ? "statement" : "connection"));
        }
    }
}
