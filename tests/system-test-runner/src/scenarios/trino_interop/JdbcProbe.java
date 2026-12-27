/* Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file for additional
 * information. Licensed under the Apache License, Version 2.0. */
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicReference;
import io.trino.jdbc.Row;
import io.trino.jdbc.TrinoConnection;
import io.trino.jdbc.TrinoIntervalDayTime;
import io.trino.jdbc.TrinoIntervalYearMonth;
import io.trino.jdbc.TrinoStatement;

public final class JdbcProbe {
    public static void main(String[] args) throws Exception {
        try {
            run(args);
        } catch (Mismatch failure) {
            // A failed resource close must not be treated as a pure mismatch.
            if (failure.getSuppressed().length != 0) {
                throw failure;
            }
            failure.printStackTrace();
            System.exit(42);
        }
    }

    private static final class Mismatch extends AssertionError {
        Mismatch(String purpose) {
            super(purpose);
        }
    }

    private static void run(String[] args) throws Exception {
        boolean queued = args.length == 4 && args[2].equals("--queued-timeout");
        if (!queued && args.length != 5) {
            throw new IllegalArgumentException("Expected NovaRocks URL, user, qualified write table, catalog and schema");
        }
        Properties properties = new Properties();
        properties.setProperty("user", args[1]);
        String url = "jdbc:trino://" + args[0].replaceFirst("^http://", "");
        if (queued) {
            properties.setProperty("explicitPrepare", args[3]);
            try (Connection connection = DriverManager.getConnection(url, timeoutProperties(properties))) {
                queuedTimeout(connection, args[3]);
            }
            return;
        }
        try (Connection connection = DriverManager.getConnection(url, properties)) {
            TrinoConnection trino = connection.unwrap(TrinoConnection.class);
            Optional<String> version = trino.getServerVersion();
            if (version.isEmpty() || version.get().isEmpty()) {
                throw new Mismatch("JDBC /v1/info returned no original server version");
            }
            System.out.println("JDBC_DRIVER version=" + connection.getMetaData().getDriverVersion());
            check(!properties.containsKey("explicitPrepare") && trino.useExplicitPrepare(),
                    "omitted explicitPrepare uses the driver's default prepare mode");
            catalogMetadata(connection, args[3], args[4]);
            System.out.println("JDBC_PROBE_OK sql=true validation=skipped server_version=" + version.get());
            jsonResults(connection);
            variantResults(connection);
            showMetadata(connection);
            scalarResults(connection);
            temporalResults(connection);
            collectionResults(connection);
            System.out.println("JDBC_TYPES_OK scalar=true temporal=true collections=true");
            preparedReads(connection);
            preparedWrite(connection, args[2], 51);
            System.out.println("JDBC_PREPARED_OK explicitPrepare=default");
        }
        checkStatementTimeouts(url, properties, true);
        properties.setProperty("explicitPrepare", "false");
        try (Connection connection = DriverManager.getConnection(url, properties)) {
            check(!connection.unwrap(TrinoConnection.class).useExplicitPrepare(), "explicitPrepare=false uses immediate execution");
            preparedReads(connection);
            preparedWrite(connection, args[2], 52);
            System.out.println("JDBC_PREPARED_OK explicitPrepare=false");
            try (var statement = connection.createStatement();
                    var rows = statement.executeQuery("SELECT id FROM " + args[2] + " ORDER BY id")) {
                check(rows.next() && rows.getLong(1) == 51, "default prepared INSERT readback");
                check(rows.next() && rows.getLong(1) == 52 && !rows.next(), "immediate prepared INSERT readback");
            }
        }
        checkStatementTimeouts(url, properties, false);
        System.out.println("JDBC_WRITEBACK_OK default=51 immediate=52");
    }

    private static void checkStatementTimeouts(String url, Properties properties, boolean explicit) throws Exception {
        try (Connection connection = DriverManager.getConnection(url, timeoutProperties(properties))) {
            check(connection.unwrap(TrinoConnection.class).useExplicitPrepare() == explicit,
                    "statement timeout connection prepare mode");
            statementTimeouts(connection);
            System.out.println("JDBC_SESSION_TIMEOUT_OK explicitPrepare=" + explicit
                    + " configured=2s override=1s reset=2s fresh=2s prepared=true");
        }
    }

    private static void catalogMetadata(Connection connection, String catalog, String schema) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        List<String> catalogs = new ArrayList<>();
        try (var rows = metadata.getCatalogs()) {
            while (rows.next()) {
                catalogs.add(rows.getString("TABLE_CAT"));
            }
        }
        System.out.println("JDBC_GET_CATALOGS " + catalogs);
        check(catalogs.stream().filter(catalog::equals).count() == 1, "getCatalogs identifies the target catalog once");

        List<String> schemas = new ArrayList<>();
        try (var rows = metadata.getSchemas()) {
            while (rows.next()) {
                if (catalog.equals(rows.getString("TABLE_CATALOG"))) {
                    schemas.add(rows.getString("TABLE_SCHEM"));
                }
            }
        }
        System.out.println("JDBC_GET_SCHEMAS catalog=" + catalog + " schemas=" + schemas);
        check(schemas.stream().filter(schema::equals).count() == 1, "getSchemas identifies the target schema once");

        String escape = metadata.getSearchStringEscape();
        check(escape != null && escape.length() == 1, "getSearchStringEscape supplies the pattern escape");
        String schemaPattern = literalPattern(schema, escape);
        String exact = literalPattern("order_items", escape);
        check(tables(metadata, catalog, schema, schemaPattern, null).equals(Map.of(
                "jdbc_prepared", "TABLE", "order_items", "TABLE", "orderxitems", "TABLE", "jdbc_order_view", "VIEW")),
                "getTables reports the complete target schema with correct relation kinds");
        check(tables(metadata, catalog, schema, schemaPattern, "order_items")
                        .equals(Map.of("order_items", "TABLE", "orderxitems", "TABLE")),
                "unescaped getTables pattern matches both independent tables");
        check(tables(metadata, catalog, schema, schemaPattern, exact).equals(Map.of("order_items", "TABLE")),
                "escaped getTables pattern selects only the literal table name");

        Column id = new Column("id", 1, Types.BIGINT, "bigint", 19, null, DatabaseMetaData.columnNoNulls, "NO");
        Column amount = new Column("amount", 2, Types.DECIMAL, "decimal(8,2)", 8, 2, DatabaseMetaData.columnNullable, "YES");
        check(columns(metadata, catalog, schema, schemaPattern, exact, null).equals(List.of(id, amount)),
                "getColumns escaped table pattern preserves exact column order, types, precision, scale and nullability");
        check(columns(metadata, catalog, schema, schemaPattern, exact, "amount").equals(List.of(amount)),
                "getColumns column filter preserves amount's original ordinal 2");
        System.out.println("JDBC_CATALOG_OK catalogs=true schemas=true tables=true columns=true escaped=true ordinal=2");
    }

    private static String literalPattern(String name, String escape) {
        return name.replace(escape, escape + escape).replace("_", escape + "_").replace("%", escape + "%");
    }

    private static Map<String, String> tables(DatabaseMetaData metadata, String catalog, String schema,
            String schemaPattern, String tablePattern) throws SQLException {
        Map<String, String> tables = new LinkedHashMap<>();
        try (var rows = metadata.getTables(catalog, schemaPattern, tablePattern, new String[] {"TABLE", "VIEW"})) {
            while (rows.next()) {
                check(catalog.equals(rows.getString("TABLE_CAT")) && schema.equals(rows.getString("TABLE_SCHEM")),
                        "getTables row belongs to the exact target catalog and schema");
                String table = rows.getString("TABLE_NAME");
                String type = rows.getString("TABLE_TYPE");
                System.out.println("JDBC_GET_TABLES pattern=" + tablePattern + " name=" + table + " type=" + type);
                check(tables.put(table.toLowerCase(Locale.ROOT), type) == null, "duplicate getTables row for " + table);
            }
        }
        return tables;
    }

    private record Column(String name, int ordinal, int jdbcType, String typeName, int precision,
            Integer scale, int nullable, String nullableName) {}

    private static List<Column> columns(DatabaseMetaData metadata, String catalog, String schema,
            String schemaPattern, String tablePattern, String columnPattern) throws SQLException {
        List<Column> columns = new ArrayList<>();
        try (var rows = metadata.getColumns(catalog, schemaPattern, tablePattern, columnPattern)) {
            while (rows.next()) {
                check(catalog.equals(rows.getString("TABLE_CAT")) && schema.equals(rows.getString("TABLE_SCHEM"))
                                && "order_items".equals(rows.getString("TABLE_NAME")),
                        "getColumns row belongs to the exact target table");
                int digits = rows.getInt("DECIMAL_DIGITS");
                Integer scale = rows.wasNull() ? null : digits;
                int nullable = rows.getInt("NULLABLE");
                check(!rows.wasNull(), "getColumns reports a JDBC nullability flag");
                var column = new Column(rows.getString("COLUMN_NAME"), rows.getInt("ORDINAL_POSITION"),
                        rows.getInt("DATA_TYPE"), rows.getString("TYPE_NAME"), rows.getInt("COLUMN_SIZE"),
                        scale, nullable, rows.getString("IS_NULLABLE"));
                System.out.println("JDBC_GET_COLUMNS tablePattern=" + tablePattern + " columnPattern=" + columnPattern + " " + column);
                columns.add(column);
            }
        }
        return columns;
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
                throw new Mismatch("queued JDBC query completed without the server error");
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

    private static void scalarResults(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT true AS flag_value,
                               TINYINT '-7' AS tiny_value, SMALLINT '-1234' AS small_value,
                               INTEGER '1234567' AS int_value, BIGINT '-9007199254740993' AS long_value,
                               REAL '1.25' AS real_value, DOUBLE '-1.25' AS double_value,
                               CAST(DECIMAL '-12.30' AS DECIMAL(8,2)) AS decimal_value,
                               CAST('雪é' AS VARCHAR(4)) AS text_value, CAST('雪' AS CHAR(3)) AS char_value,
                               X'0001FF' AS binary_value, UUID '01234567-89ab-cdef-0123-456789abcdef' AS uuid_value,
                               NULL AS null_value
                        """)) {
            var metadata = rows.getMetaData();
            check(metadata.getColumnCount() == 13, "scalar result shape");
            checkType(metadata, 1, Types.BOOLEAN, "boolean");
            checkType(metadata, 2, Types.TINYINT, "tinyint");
            checkType(metadata, 3, Types.SMALLINT, "smallint");
            checkType(metadata, 4, Types.INTEGER, "integer");
            checkType(metadata, 5, Types.BIGINT, "bigint");
            checkType(metadata, 6, Types.REAL, "real");
            checkType(metadata, 7, Types.DOUBLE, "double");
            checkType(metadata, 8, Types.DECIMAL, "decimal(8,2)");
            check(metadata.getPrecision(8) == 8 && metadata.getScale(8) == 2, "scalar decimal precision and scale");
            checkType(metadata, 9, Types.VARCHAR, "varchar(4)");
            checkType(metadata, 10, Types.CHAR, "char(3)");
            check(metadata.getPrecision(9) == 4 && metadata.getPrecision(10) == 3, "character widths");
            checkType(metadata, 11, Types.VARBINARY, "varbinary");
            checkType(metadata, 12, Types.JAVA_OBJECT, "uuid");
            check(metadata.getColumnClassName(12).equals(String.class.getName()), "UUID JDBC class");
            checkType(metadata, 13, Types.NULL, "unknown");
            check(rows.next(), "missing scalar result row");
            check(rows.getBoolean("flag_value"), "boolean value");
            check(rows.getByte("tiny_value") == -7, "tinyint value");
            check(rows.getShort("small_value") == -1234, "smallint value");
            check(rows.getInt("int_value") == 1234567, "integer value");
            check(rows.getLong("long_value") == -9007199254740993L, "bigint value decoded without rounding");
            check(rows.getFloat("real_value") == 1.25F, "real value");
            check(rows.getDouble("double_value") == -1.25, "double value");
            check(new BigDecimal("-12.30").equals(rows.getBigDecimal("decimal_value")), "exact decimal value with scale");
            check("雪é".equals(rows.getString("text_value")), "Unicode VARCHAR value");
            check("雪  ".equals(rows.getString("char_value")), "Unicode CHAR value with padding");
            check(Arrays.equals(rows.getBytes("binary_value"), new byte[] {0, 1, (byte) 0xff}), "original binary bytes");
            check("01234567-89ab-cdef-0123-456789abcdef".equals(rows.getObject("uuid_value")), "UUID string value");
            check(rows.getObject("null_value") == null && rows.wasNull(), "untyped SQL NULL");
            check(!rows.next(), "unexpected additional scalar result row");
        }
        System.out.println("JDBC_SCALAR_VALUES_OK boolean=true integers=true floating=true decimal=true text=true binary=true uuid=true null=true");
    }

    private static void temporalResults(Connection connection) throws SQLException {
        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT DATE '1969-12-31' AS historic_date,
                               TIME '11:22:33.123' AS local_time,
                               TIME '11:22:33.123456 +05:30' AS zoned_time,
                               TIMESTAMP '2024-01-02 03:04:05.123456789' AS local_timestamp,
                               TIMESTAMP '2024-01-02 03:04:05.123456789 Asia/Shanghai' AS zoned_timestamp,
                               INTERVAL '2-1' YEAR(2) TO MONTH AS months_value,
                               INTERVAL '2 03:04:05.123456789012' DAY(2) TO SECOND(12) AS elapsed_value
                        """)) {
            var metadata = rows.getMetaData();
            check(metadata.getColumnCount() == 7, "temporal result shape");
            checkType(metadata, 1, Types.DATE, "date");
            checkType(metadata, 2, Types.TIME, "time(3)");
            checkType(metadata, 3, Types.TIME_WITH_TIMEZONE, "time(6) with time zone");
            checkType(metadata, 4, Types.TIMESTAMP, "timestamp(9)");
            checkType(metadata, 5, Types.TIMESTAMP_WITH_TIMEZONE, "timestamp(9) with time zone");
            checkType(metadata, 6, Types.JAVA_OBJECT, "interval year(2) to month");
            checkType(metadata, 7, Types.JAVA_OBJECT, "interval day(2) to second(12)");
            check(metadata.getPrecision(6) == 2 && metadata.getPrecision(7) == 2 && metadata.getScale(7) == 12,
                    "interval leading and fractional precision");
            check(rows.next(), "missing temporal result row");
            check(LocalDate.of(1969, 12, 31).equals(rows.getDate("historic_date").toLocalDate()), "date before epoch");
            check(rows.getTime("local_time", utc).getTime() == 40_953_123L, "local time value at millisecond precision");
            check(rows.getTime("zoned_time", utc).getTime() == 21_153_123L, "zoned time value shifted by its offset");
            check("11:22:33.123456+05:30".equals(rows.getString("zoned_time")), "original zoned time offset and fractional digits");
            check(LocalDateTime.parse("2024-01-02T03:04:05.123456789")
                            .equals(rows.getObject("local_timestamp", LocalDateTime.class)),
                    "local timestamp at nanosecond precision");
            check(Instant.parse("2024-01-01T19:04:05.123456789Z").equals(rows.getTimestamp("zoned_timestamp").toInstant()),
                    "zoned timestamp resolves the declared region and preserves nanoseconds");
            check("Asia/Shanghai".equals(rows.getObject("zoned_timestamp", ZonedDateTime.class).getZone().getId()),
                    "zoned timestamp retains its original region");
            check(rows.getObject("months_value") instanceof TrinoIntervalYearMonth months && months.getMonths() == 25,
                    "year-month interval value");
            check(rows.getObject("elapsed_value") instanceof TrinoIntervalDayTime elapsed
                            && elapsed.getMicroSeconds() == 183_845_123_456L && elapsed.getPicosOfMicro() == 789_012,
                    "day-time interval value at picosecond precision");
            check(!rows.next(), "unexpected additional temporal result row");
        }
        System.out.println("JDBC_TEMPORAL_VALUES_OK date=true time=true zoned_time=true timestamp=true zoned_timestamp=true intervals=true");
    }

    private static void collectionResults(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT ARRAY[CAST(DECIMAL '-0.1250' AS DECIMAL(10,4)), CAST(NULL AS DECIMAL(10,4))] AS array_value,
                               MAP(ARRAY[-3, 2], ARRAY['negative', CAST(NULL AS VARCHAR)]) AS map_value,
                               CAST(ROW(BIGINT '42', CAST(NULL AS VARCHAR)) AS ROW(code BIGINT, note VARCHAR)) AS row_value
                        """)) {
            var metadata = rows.getMetaData();
            check(metadata.getColumnCount() == 3, "collection result shape");
            checkType(metadata, 1, Types.ARRAY, "array(decimal(10,4))");
            checkType(metadata, 2, Types.JAVA_OBJECT, "map(integer,varchar)");
            checkType(metadata, 3, Types.JAVA_OBJECT, "row(code bigint,note varchar)");
            check(rows.next(), "missing collection result row");
            var array = rows.getArray("array_value");
            try {
                check(array.getBaseType() == Types.DECIMAL && array.getBaseTypeName().equals("decimal(10,4)"),
                        "array DECIMAL element type");
                check(Arrays.equals((Object[]) array.getArray(), new Object[] {new BigDecimal("-0.1250"), null}),
                        "array decimal and nested SQL NULL");
            }
            finally {
                array.free();
            }
            check(rows.getObject("map_value") instanceof Map<?, ?> map && map.size() == 2
                            && "negative".equals(map.get(-3)) && map.containsKey(2) && map.get(2) == null,
                    "map integer keys, text value and nested SQL NULL");
            Row expected = Row.builder().addField("code", 42L).addField("note", null).build();
            check(expected.equals(rows.getObject("row_value")), "named row fields and nested SQL NULL");
            check(!rows.next(), "unexpected additional collection result row");
        }
        System.out.println("JDBC_COLLECTION_VALUES_OK array=true map=true row=true nested_nulls=true");
    }

    private static void checkType(ResultSetMetaData metadata, int column, int jdbcType, String sqlType) throws SQLException {
        String label = metadata.getColumnLabel(column);
        String actualType = metadata.getColumnTypeName(column);
        int actualJdbcType = metadata.getColumnType(column);
        System.out.println("JDBC_COLUMN_TYPE label=" + label + " jdbc=" + actualJdbcType + " sql=" + actualType);
        check(actualJdbcType == jdbcType && actualType.equals(sqlType),
                "column " + label + " expected JDBC type " + jdbcType + " and SQL type " + sqlType);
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
            throw new Mismatch(purpose);
        }
    }
}
