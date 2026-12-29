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
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

// Run by the bound Trino image in Java source mode. The driver owns the cache.
// Only readiness and completion markers are shared with the host controller.
class RefreshProbe {
    private static final Path ROOT = Path.of("/run/probe");

    private static void await(String file) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!Files.exists(ROOT.resolve(file))) {
            if (System.nanoTime() > until) {
                throw new IllegalStateException("Missing synchronization point");
            }
            Thread.sleep(25);
        }
    }

    private static Connection connect(String server, int id) throws Exception {
        await("start-" + id);
        Properties settings = new Properties();
        try (var input = Files.newInputStream(ROOT.resolve("client.properties"))) {
            settings.load(input);
        }
        Connection connection = DriverManager.getConnection("jdbc:trino://" + server, settings);
        try (var check = connection.createStatement();
                var result = check.executeQuery("SELECT current_user")) {
            if (!result.next() || !result.getString(1).equals("etl") || result.next()) {
                throw new AssertionError("Unexpected initial user");
            }
            Files.createFile(ROOT.resolve("ready-" + id));
            return connection;
        }
        catch (Throwable error) {
            connection.close();
            throw error;
        }
    }

    private static void insert(Connection connection, int id) throws Exception {
        await("go");
        String sql = Files.readString(ROOT.resolve("sql-" + id));
        try (var statement = connection.createStatement()) {
            int count = statement.executeUpdate(sql);
            if (count != 1) {
                throw new AssertionError("Unexpected update count");
            }
            Files.createFile(ROOT.resolve("inserted-" + id));
        }
        catch (SQLException failure) {
            // The controller distinguishes a stopped authentication from an
            // unrelated SQL failure using request, registration and row facts.
            Files.createFile(ROOT.resolve("failed-" + id));
        }
    }

    public static void main(String[] args) throws Exception {
        int id = Integer.parseInt(args[1]);
        Files.createFile(ROOT.resolve("started-" + id));
        try (Connection first = connect(args[0], id)) {
            if (args.length == 2) {
                insert(first, id);
                return;
            }
            // MEMORY has to share the actual JVM, not two isolated processes.
            try (Connection second = connect(args[0], id + 1)) {
                var pool = Executors.newFixedThreadPool(2);
                try {
                    var a = pool.submit(() -> { insert(first, id); return null; });
                    var b = pool.submit(() -> { insert(second, id + 1); return null; });
                    a.get();
                    b.get();
                }
                finally {
                    pool.shutdownNow();
                }
            }
        }
    }
}
