/* Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file for additional
 * information. Licensed under the Apache License, Version 2.0. */
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import io.trino.jdbc.TrinoConnection;
import io.trino.jdbc.TrinoStatement;

public final class JdbcProbe {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("user", args[1]);
        properties.setProperty("validateConnection", "true");
        String authority = args[0].replaceFirst("^http://", "");
        if (args[2].equals("--queued-timeout")) {
            properties.setProperty("explicitPrepare", args[3]);
            try (Connection connection = DriverManager.getConnection("jdbc:trino://" + authority,
                    timeoutProperties(properties))) {
                queuedTimeout(connection, args[3]);
            }
            return;
        }
        try (Connection connection = DriverManager.getConnection("jdbc:trino://" + authority, properties)) {
            if (!connection.isValid(5)) {
                throw new AssertionError("JDBC isValid did not confirm HEAD /v1/statement");
            }
            Optional<String> version = connection.unwrap(TrinoConnection.class).getServerVersion();
            if (version.isEmpty() || version.get().isEmpty()) {
                throw new AssertionError("JDBC /v1/info returned no original server version");
            }
            System.out.println("JDBC_PROBE_OK validated=true server_version=" + version.get());
            jsonResults(connection);
            variantResults(connection);
            showMetadata(connection);
        }
        for (boolean explicit : new boolean[] {true, false}) {
            properties.setProperty("explicitPrepare", Boolean.toString(explicit));
            try (Connection connection = DriverManager.getConnection("jdbc:trino://" + authority, properties)) {
                preparedReads(connection);
                preparedWrite(connection, args[2], explicit ? 51 : 52);
                System.out.println("JDBC_PREPARED_OK explicitPrepare=" + explicit);
            }
            try (Connection connection = DriverManager.getConnection("jdbc:trino://" + authority, timeoutProperties(properties))) {
                statementTimeouts(connection);
                System.out.println("JDBC_SESSION_TIMEOUT_OK explicitPrepare=" + explicit
                        + " configured=2s override=1s reset=2s fresh=2s prepared=true");
            }
        }
        try (Connection connection = DriverManager.getConnection("jdbc:trino://" + authority, properties);
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id FROM " + args[2] + " ORDER BY id")) {
            check(rows.next() && rows.getLong(1) == 51, "explicit prepared INSERT readback");
            check(rows.next() && rows.getLong(1) == 52 && !rows.next(), "immediate prepared INSERT readback");
        }
    }

    private static Properties timeoutProperties(Properties properties) {
        Properties session = new Properties();
        session.putAll(properties);
        session.setProperty("sessionProperties", "query_max_run_time:2s;max_recursion_depth:2");
        return session;
    }

    private static void queuedTimeout(Connection connection, String explicit) throws Exception {
        AtomicReference<String> queryId = new AtomicReference<>();
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(1);
            statement.unwrap(TrinoStatement.class).setProgressMonitor(stats -> {
                String original = queryId.compareAndExchange(null, stats.getQueryId());
                check(original == null || original.equals(stats.getQueryId()), "JDBC query ID changed");
            });
            try (ResultSet rows = statement.executeQuery(
                    "SELECT SLEEP(0) AS cfg3e_queued_jdbc FROM TABLE(sequence(1, 1))")) {
                check(!rows.next(), "queued JDBC query returned a row");
                throw new AssertionError("queued JDBC query completed without the server error");
            }
            catch (SQLException error) {
                String id = queryId.get();
                if (id == null || error.getErrorCode() != 131075
                        || !error.getMessage().startsWith("Query failed (#" + id + "):")) {
                    throw error;
                }
                System.out.println("JDBC_QUEUED_TIMEOUT_OK explicitPrepare=" + explicit
                        + " query_id=" + id + " error_code=" + error.getErrorCode());
            }
        }
    }

    private static void statementTimeouts(Connection connection) throws Exception {
        try (Statement statement = connection.createStatement()) {
            checkSessionValue(statement, "max_recursion_depth", "2");
            checkSessionValue(statement, "query_max_run_time", "2s");
        }
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(1);
            checkSessionValue(statement, "query_max_run_time", "1s");
            statement.setQueryTimeout(0);
            checkSessionValue(statement, "query_max_run_time", "2s");
        }
        try (Statement statement = connection.createStatement()) {
            checkSessionValue(statement, "query_max_run_time", "2s");
        }
        try (PreparedStatement statement = connection.prepareStatement("""
                WITH RECURSIVE numbers(n) AS (
                    SELECT CAST(? AS integer)
                    UNION ALL
                    SELECT n + 1 FROM numbers WHERE n < 3
                )
                SELECT n FROM numbers ORDER BY n
                """)) {
            statement.setInt(1, 1);
            try (ResultSet rows = statement.executeQuery()) {
                for (int n : new int[] {1, 2, 3}) {
                    check(rows.next() && rows.getInt(1) == n, "prepared recursive result " + n);
                }
                check(!rows.next(), "prepared recursive terminal page");
            }
        }
    }

    private static void checkSessionValue(Statement statement, String name, String expected) throws Exception {
        try (ResultSet rows = statement.executeQuery("SHOW SESSION LIKE '" + name + "'")) {
            check(rows.getMetaData().getColumnCount() == 5, "SHOW SESSION field count");
            check(rows.next() && name.equals(rows.getString(1)), "SHOW SESSION row " + name);
            String value = rows.getString(2);
            check(expected.equals(value), "SHOW SESSION " + name + " expected " + expected + ", got " + value);
            check(!rows.next(), "unexpected extra SHOW SESSION row for " + name);
        }
    }

    private static void showMetadata(Connection connection) throws Exception {
        try (var statement = connection.createStatement()) {
            int catalogWidth = 0;
            boolean foundSystem = false;
            try (var rows = statement.executeQuery("SHOW CATALOGS")) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    catalogWidth = Math.max(catalogWidth, name.codePointCount(0, name.length()));
                    foundSystem |= name.equals("system");
                }
                check(foundSystem, "SHOW CATALOGS contains system");
                checkShowText(rows.getMetaData(), "Catalog", catalogWidth);
            }
            try (var rows = statement.executeQuery("SHOW CATALOGS LIKE 'system'")) {
                checkShowText(rows.getMetaData(), "Catalog", catalogWidth);
                check(rows.next() && rows.getString(1).equals("system") && !rows.next(), "filtered catalog row");
            }
            try (var rows = statement.executeQuery("SHOW CATALOGS LIKE 'missing_trc7_catalog'")) {
                checkShowText(rows.getMetaData(), "Catalog", catalogWidth);
                check(!rows.next(), "empty catalog filter");
            }
            try (var rows = statement.executeQuery("SHOW TABLES FROM system.information_schema")) {
                // SHOW TABLES projects information_schema.tables.table_name,
                // whose unbounded VARCHAR signature carries MAX_VALUE in JDBC.
                checkShowText(rows.getMetaData(), "Table", Integer.MAX_VALUE);
                for (String table : new String[] {"columns", "schemata", "tables", "views"}) {
                    check(rows.next() && rows.getString(1).equals(table), "SHOW TABLES row " + table);
                }
                check(!rows.next(), "extra information_schema tables");
            }
            try (var rows = statement.executeQuery("SHOW FUNCTIONS FROM missing_trc7_catalog.some_schema")) {
                var metadata = rows.getMetaData();
                check(metadata.getColumnCount() == 6 && !rows.next(), "empty SHOW FUNCTIONS shape");
                for (int column = 1; column <= 6; column++) {
                    int expected = column == 5 ? Types.BOOLEAN : Types.VARCHAR;
                    check(metadata.getColumnType(column) == expected, "SHOW FUNCTIONS JDBC type");
                }
            }
        }
        System.out.println("JDBC_SHOW_OK catalogs=true filtered=true tables=true functions=true");
    }

    private static void checkShowText(ResultSetMetaData metadata, String label, int width) throws Exception {
        check(metadata.getColumnCount() == 1, "SHOW column count");
        check(metadata.getColumnLabel(1).equals(label), "SHOW column label " + label);
        check(metadata.getColumnType(1) == Types.VARCHAR, "SHOW VARCHAR JDBC type " + label);
        int actualWidth = metadata.getPrecision(1);
        check(actualWidth == width, "SHOW VARCHAR width " + label + " expected " + width + ", got " + actualWidth);
    }

    private static void jsonResults(Connection connection) throws Exception {
        String document = "{\"b\":2,\"a\":1,\"a\":2}";
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT JSON '{"b":2,"a":1,"a":2}' AS doc,
                               CAST(NULL AS JSON) AS sql_null,
                               JSON 'null' AS json_null,
                               ARRAY[JSON '{"b":2,"a":1,"a":2}', CAST(NULL AS JSON), JSON 'null'] AS nested
                        """)) {
            var metadata = rows.getMetaData();
            for (int column = 1; column <= 3; column++) {
                check(metadata.getColumnType(column) == Types.JAVA_OBJECT, "JSON JDBC type");
                check(metadata.getColumnTypeName(column).equals("json"), "JSON SQL type");
                check(metadata.getColumnClassName(column).equals(String.class.getName()), "JSON JDBC class");
            }
            check(metadata.getColumnType(4) == Types.ARRAY, "array(json) JDBC type");
            check(metadata.getColumnTypeName(4).equals("array(json)"), "array(json) SQL type");
            check(rows.next(), "missing JSON result row");
            check(document.equals(rows.getObject(1)) && !rows.wasNull(), "direct JSON text and duplicates");
            check(rows.getObject(2) == null && rows.wasNull(), "JSON column SQL NULL");
            check("null".equals(rows.getString(3)) && !rows.wasNull(), "present JSON null text");
            var nested = rows.getArray(4);
            try {
                check(nested.getBaseType() == Types.JAVA_OBJECT
                        && nested.getBaseTypeName().equals("json"), "nested JSON element type");
                check(Arrays.equals((Object[]) nested.getArray(), new Object[] {document, null, "null"}),
                        "nested JSON text and nulls");
            }
            finally {
                nested.free();
            }
            check(!rows.next(), "unexpected additional JSON result row");
        }
        System.out.println("JDBC_JSON_OK direct=true nested=true sql_null=true json_null=true");
    }

    private static void variantResults(Connection connection) throws Exception {
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT v FROM (VALUES
                            (1, CAST(JSON '{"a":42}' AS VARIANT)),
                            (2, CAST(JSON 'null' AS VARIANT)),
                            (3, CAST(NULL AS VARIANT))
                        ) AS t(id,v) ORDER BY id
                        """)) {
            var metadata = rows.getMetaData();
            check(metadata.getColumnType(1) == Types.JAVA_OBJECT, "Variant JDBC type");
            check(metadata.getColumnTypeName(1).equals("variant"), "Variant SQL type");
            check(rows.next(), "missing Variant object");
            Object object = rows.getObject(1);
            check(object instanceof Map<?, ?> && !rows.wasNull(), "Variant JDBC object type");
            Object member = ((Map<?, ?>) object).get("a");
            check(member instanceof Number && ((Number) member).longValue() == 42, "Variant object member");
            check("{\"a\":42}".equals(rows.getString(1)) && !rows.wasNull(), "Variant object JSON text");
            check(rows.next(), "missing embedded Variant null");
            check(rows.getObject(1) == null && !rows.wasNull(), "embedded Variant null object");
            check("null".equals(rows.getString(1)) && !rows.wasNull(), "embedded Variant null text");
            check(rows.next(), "missing Variant SQL NULL");
            check(rows.getObject(1) == null && rows.wasNull(), "Variant SQL NULL object");
            check(rows.getString(1) == null && rows.wasNull(), "Variant SQL NULL text");
            check(!rows.next(), "unexpected additional Variant result row");
        }
        System.out.println("JDBC_VARIANT_OK object=true embedded_null=true sql_null=true result_closed=true");
    }

    private static void preparedReads(Connection connection) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT CAST(? AS BIGINT) AS n, CAST(? AS VARCHAR(4)) AS text_value LIMIT ?")) {
            var parameters = statement.getParameterMetaData();
            check(parameters.getParameterCount() == 3, "parameter metadata count");
            check(parameters.getParameterTypeName(1).equals("unknown"), "first input type");
            check(parameters.getParameterTypeName(2).equals("unknown"), "second input type");
            check(parameters.getParameterTypeName(3).equals("bigint"), "row count input type");
            var metadata = statement.getMetaData();
            check(metadata.getColumnCount() == 2, "output metadata count");
            check(metadata.getColumnTypeName(1).equals("bigint"), "BIGINT output type");
            check(metadata.getColumnTypeName(2).equals("varchar(4)"), "VARCHAR output type");
            check(metadata.getPrecision(2) == 4, "VARCHAR output precision");
            statement.setLong(1, 41);
            statement.setString(2, "é");
            statement.setLong(3, 1);
            try (ResultSet rows = statement.executeQuery()) {
                check(rows.next() && rows.getLong(1) == 41 && rows.getString(2).equals("é") && !rows.next(),
                        "first prepared execution");
            }
            statement.setNull(1, Types.BIGINT);
            statement.setString(2, "abc");
            try (ResultSet rows = statement.executeQuery()) {
                check(rows.next() && rows.getObject(1) == null && rows.getString(2).equals("abc") && !rows.next(),
                        "repeated prepared execution with typed NULL");
            }
        }
        try (PreparedStatement statement = connection.prepareStatement("SELECT 1 AS one")) {
            check(statement.getParameterMetaData().getParameterCount() == 0, "zero-parameter metadata");
            check(statement.getMetaData().getColumnCount() == 1, "zero-parameter output metadata");
        }
    }

    private static void preparedWrite(Connection connection, String table, long value) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
            check(statement.getParameterMetaData().getParameterTypeName(1).equals("unknown"), "INSERT input metadata");
            check(statement.getMetaData().getColumnTypeName(1).equals("bigint"), "INSERT rows metadata");
            statement.setLong(1, value);
            check(statement.executeUpdate() == 1, "prepared INSERT update count");
        }
    }

    private static void check(boolean condition, String purpose) {
        if (!condition) {
            throw new AssertionError(purpose);
        }
    }
}
