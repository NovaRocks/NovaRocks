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


import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.*;

import java.io.File;
import java.util.*;

import static java.util.Collections.singletonList;

/** Runs in the HMS distribution, away from Spark's older Hive client. */
public final class Catalogs {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String OWNER = "novarocks.fixture.run";
    private static final String SERDE = "org.apache.hadoop.hive.ql.io.";
    private static final String DEFAULT_CATALOG = "hive";
    private final IMetaStoreClient client;
    private final String run;
    private final String database;
    private final String catalog;
    private final String root;
    private final JsonNode files;

    private Catalogs(IMetaStoreClient client, JsonNode input, String alias) {
        this.client = client;
        run = input.get("run_id").asText();
        database = input.get("schema").asText();
        JsonNode side = input.get("catalogs").get(alias);
        catalog = side.get("catalog").asText();
        root = side.get("location").asText();
        files = side.get("files");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static FieldSchema field(String name, String type) {
        return new FieldSchema(name, type, null);
    }

    private static StorageDescriptor storage(String location, boolean flat, boolean orc) {
        StorageDescriptor sd = new StorageDescriptor();
        sd.setLocation(location);
        sd.setCols(flat
                ? Arrays.asList(field("amount", "bigint"), field("note", "string"))
                : Arrays.asList(field("user_id", "bigint"), field("amount", "bigint")));
        String prefix = SERDE + (orc ? "orc.Orc" : "parquet.MapredParquet");
        sd.setInputFormat(prefix + "InputFormat");
        sd.setOutputFormat(prefix + "OutputFormat");
        sd.setSerdeInfo(new SerDeInfo(null, SERDE + (orc ? "orc.OrcSerde" : "parquet.serde.ParquetHiveSerDe"),
                new HashMap<>()));
        sd.setNumBuckets(-1);
        sd.setBucketCols(new ArrayList<>());
        sd.setSortCols(new ArrayList<>());
        sd.setParameters(new HashMap<>());
        return sd;
    }

    private StorageDescriptor descriptor(String name) {
        if (name.equals("orders")) {
            return storage(root + "/orders", false, false);
        }
        if (name.equals("projected_orders")) {
            return storage(root + "/projected", false, false);
        }
        if (name.equals("nested_orders")) {
            StorageDescriptor sd = storage(root + "/nested", false, false);
            sd.setCols(Arrays.asList(field("seq", "int"),
                    field("customer", "struct<id:bigint,city:string>"),
                    field("tags", "array<int>"), field("scores", "map<string,int>")));
            return sd;
        }
        if (name.equals("scalar_orders")) {
            StorageDescriptor sd = storage(root + "/scalar", false, false);
            sd.setCols(Arrays.asList(field("amount", "bigint"), field("units", "bigint"),
                    field("label", "varchar(2)"), field("event_at", "timestamp"), field("added", "date")));
            return sd;
        }
        JsonNode file = files.get(name);
        return storage(file.get("location").asText(), name.equals("flat_orders"),
                file.get("format").asText().equals("orc"));
    }

    private Map<String, String> parameters(String name) {
        Map<String, String> params = new HashMap<>();
        params.put(OWNER, run);
        if (name.equals("projected_orders")) {
            params.put("projection.enabled", "true");
            params.put("projection.region.type", "enum");
            params.put("projection.region.values", "cn,us");
            params.put("projection.seq.type", "integer");
            params.put("projection.seq.range", "1,5");
            params.put("projection.seq.interval", "2");
            params.put("projection.seq.digits", "2");
            params.put("projection.ds.type", "date");
            params.put("projection.ds.range", "2024/02/28,2024/03/01");
            params.put("projection.ds.format", "yyyy/MM/dd");
            params.put("projection.tenant.type", "injected");
            params.put("storage.location.template", root + "/projected/${region}/${seq}/${ds}/${tenant}/");
        }
        else if (files.has(name)) {
            params.put("numRows", Integer.toString(files.get(name).get("rows").size()));
        }
        return params;
    }

    private void create(JsonNode refund) throws Exception {
        if (!catalog.equals(DEFAULT_CATALOG)) {
            Catalog cat = new Catalog();
            cat.setName(catalog);
            cat.setLocationUri(root + "/catalog");
            client.createCatalog(cat);
        }
        Database db = new Database(database, "Read-only reference data", root + "/db", parameters("db"));
        db.setCatalogName(catalog);
        client.createDatabase(db);
        for (String name : Arrays.asList("flat_orders", "orders", "projected_orders", "refunds", "scalar_orders", "nested_orders")) {
            Table table = new Table();
            table.setCatName(catalog);
            table.setDbName(database);
            table.setTableName(name);
            table.setOwner("hive");
            table.setTableType("EXTERNAL_TABLE");
            table.setSd(descriptor(name));
            table.setPartitionKeys(name.equals("orders") ? singletonList(field("ds", "date")) : new ArrayList<>());
            if (name.equals("projected_orders")) {
                table.setPartitionKeys(Arrays.asList(field("region", "string"), field("seq", "int"),
                        field("ds", "date"), field("tenant", "string")));
            }
            Map<String, String> params = parameters(name);
            params.put("EXTERNAL", "TRUE");
            if (name.equals("refunds")) {
                params.put("table_type", "ICEBERG");
                params.put("metadata_location", refund.get("metadata_location").asText());
            }
            table.setParameters(params);
            client.createTable(table);
        }
        writeStats("flat_orders", null);
        for (String date : dates()) {
            Partition part = new Partition();
            part.setCatName(catalog);
            part.setDbName(database);
            part.setTableName("orders");
            part.setValues(singletonList(date));
            part.setSd(descriptor(date));
            part.setParameters(parameters(date));
            client.add_partition(part);
            writeStats("orders", date);
        }
    }

    // The interoperability probe needs a known, previously present partition.
    // Keep its empty directory within the run's own prefix.
    private String removeProbe() throws Exception {
        checkDatabase();
        table("orders");
        List<String> values = singletonList("2026-01-02");
        Partition probe = new Partition();
        probe.setCatName(catalog);
        probe.setDbName(database);
        probe.setTableName("orders");
        probe.setValues(values);
        probe.setSd(storage(root + "/orders/probe", false, false));
        probe.setParameters(parameters("probe"));
        client.add_partition(probe);
        require(values.equals(client.getPartition(catalog, database, "orders", values).getValues()),
                "Probe partition not registered");
        require(client.dropPartition(catalog, database, "orders", values, true), "Probe partition not dropped");
        try {
            client.getPartition(catalog, database, "orders", values);
            throw new IllegalStateException("Probe still visible after drop");
        }
        catch (NoSuchObjectException expected) {
            return values.get(0);
        }
    }

    private List<String> dates() {
        List<String> dates = new ArrayList<>();
        files.fieldNames().forEachRemaining(name -> {
            if (name.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                dates.add(name);
            }
        });
        Collections.sort(dates);
        return dates;
    }

    private LongColumnStatsData expectedStats(String date) {
        TreeSet<Long> amounts = new TreeSet<>();
        JsonNode rows = files.get(date == null ? "flat_orders" : date).get("rows");
        for (JsonNode row : rows) {
            amounts.add(row.get(date == null ? 0 : 1).asLong());
        }
        LongColumnStatsData stats = new LongColumnStatsData();
        stats.setLowValue(amounts.first());
        stats.setHighValue(amounts.last());
        stats.setNumDVs(amounts.size());
        stats.setNumNulls(0);
        return stats;
    }

    private void writeStats(String name, String date) throws Exception {
        ColumnStatisticsDesc desc = new ColumnStatisticsDesc(date == null, database, name);
        desc.setCatName(catalog);
        if (date != null) {
            desc.setPartName("ds=" + date);
        }
        ColumnStatisticsData data = new ColumnStatisticsData();
        data.setLongStats(expectedStats(date));
        ColumnStatisticsObj amount = new ColumnStatisticsObj("amount", "bigint", data);
        ColumnStatistics stats = new ColumnStatistics(desc, singletonList(amount));
        require(Statistics.write(client, stats, date == null), "Column statistics rejected for " + name);
    }

    private ObjectNode readStats(String date, Map<String, String> params) throws Exception {
        List<ColumnStatisticsObj> stats = Statistics.read(client, catalog, database, date);
        require(stats != null && stats.size() == 1 && stats.get(0).getColName().equals("amount"),
                "Missing column statistics for " + catalog + "." + database + " " + date);
        LongColumnStatsData actual = stats.get(0).getStatsData().getLongStats();
        LongColumnStatsData expected = expectedStats(date);
        int count = Integer.parseInt(params.get("numRows"));
        require(count == files.get(date == null ? "flat_orders" : date).get("rows").size()
                && actual.isSetLowValue() && actual.isSetHighValue()
                && actual.getLowValue() == expected.getLowValue() && actual.getHighValue() == expected.getHighValue(),
                "Incorrect HMS statistics for " + catalog + " " + date);
        ObjectNode fact = JSON.createObjectNode().put("column", "amount").put("rows", count)
                .put("low", actual.getLowValue()).put("high", actual.getHighValue())
                .put("catalog", catalog).put("database", database)
                .put("table", date == null ? "flat_orders" : "orders");
        if (Statistics.ENGINE != null) {
            fact.put("engine", Statistics.ENGINE);
        }
        if (date != null) {
            fact.put("partition", "ds=" + date);
        }
        return fact;
    }

    private Table table(String name) throws Exception {
        Table table = client.getTable(catalog, database, name);
        require(catalog.equals(table.getCatName()) && database.equals(table.getDbName())
                && name.equals(table.getTableName()) && run.equals(table.getParameters().get(OWNER))
                && "EXTERNAL_TABLE".equals(table.getTableType()), "Unexpected table identity for " + name);
        return table;
    }

    private ObjectNode readStorage(String name, StorageDescriptor sd) {
        StorageDescriptor expected = descriptor(name);
        String serde = sd.getSerdeInfo().getSerializationLib();
        require(expected.getLocation().equals(sd.getLocation()) && expected.getInputFormat().equals(sd.getInputFormat())
                && expected.getOutputFormat().equals(sd.getOutputFormat())
                && expected.getSerdeInfo().getSerializationLib().equals(serde)
                && expected.getCols().equals(sd.getCols()), "Storage mismatch for " + catalog + "." + name);
        ObjectNode value = JSON.createObjectNode().put("location", sd.getLocation()).put("serde", serde)
                .put("input_format", sd.getInputFormat()).put("output_format", sd.getOutputFormat());
        ObjectNode columns = value.putObject("columns");
        sd.getCols().forEach(field -> columns.put(field.getName(), field.getType()));
        return value;
    }

    private void checkDatabase() throws Exception {
        Database db = client.getDatabase(catalog, database);
        require(catalog.equals(db.getCatalogName()) && database.equals(db.getName())
                && run.equals(db.getParameters().get(OWNER)), "Unexpected database ownership");
    }

    private ObjectNode verify(JsonNode refund) throws Exception {
        checkDatabase();
        ObjectNode result = JSON.createObjectNode().put("catalog", catalog).put("schema", database);
        for (String name : Arrays.asList("flat_orders", "orders", "projected_orders", "refunds", "scalar_orders", "nested_orders")) {
            Table table = table(name);
            ObjectNode fact = readStorage(name, table.getSd());
            result.set(name, fact);
            if (name.equals("projected_orders")) {
                require(table.getPartitionKeys().equals(Arrays.asList(field("region", "string"),
                        field("seq", "int"), field("ds", "date"), field("tenant", "string")))
                        && table.getParameters().entrySet().containsAll(parameters(name).entrySet())
                        && client.listPartitionNames(catalog, database, name, -1).isEmpty(),
                        "Expected projected columns and no metastore partitions");
            }
            if (name.equals("flat_orders")) {
                fact.set("stats", readStats(null, table.getParameters()));
            }
            if (name.equals("refunds")) {
                Map<String, String> params = table.getParameters();
                require("ICEBERG".equals(params.get("table_type"))
                        && refund.get("metadata_location").asText().equals(params.get("metadata_location")),
                        "Iceberg pointer mismatch for " + catalog);
                fact.put("table_type", params.get("table_type"));
                fact.put("metadata_location", params.get("metadata_location"));
                fact.set("table_uuid", refund.get("table_uuid"));
                fact.set("snapshot_id", refund.get("snapshot_id"));
            }
            if (name.equals("orders")) {
                require(table.getPartitionKeys().equals(singletonList(field("ds", "date"))), "Expected ds DATE");
                List<String> names = client.listPartitionNames(catalog, database, name, -1);
                require(names.size() == dates().size(), "Unexpected partition count");
                ObjectNode partitions = fact.putObject("partitions");
                for (String date : dates()) {
                    Partition p = client.getPartition(catalog, database, name, singletonList(date));
                    require(names.contains("ds=" + date) && singletonList(date).equals(p.getValues())
                            && catalog.equals(p.getCatName()) && database.equals(p.getDbName())
                            && name.equals(p.getTableName()), "Partition identity mismatch");
                    ObjectNode value = readStorage(date, p.getSd());
                    value.putArray("values").add(p.getValues().get(0));
                    value.set("stats", readStats(date, p.getParameters()));
                    partitions.set("ds=" + date, value);
                }
            }
        }
        return result;
    }

    private void cleanup() throws Exception {
        if (!catalog.equals(DEFAULT_CATALOG)) {
            Catalog current;
            try {
                current = client.getCatalog(catalog);
            }
            catch (NoSuchObjectException absent) {
                return;
            }
            require((root + "/catalog").equals(current.getLocationUri()), "Unexpected catalog ownership");
        }
        boolean present = true;
        try {
            checkDatabase();
        }
        catch (NoSuchObjectException absent) {
            present = false;
        }
        if (present) {
            for (String name : Arrays.asList("orders", "flat_orders", "projected_orders", "refunds", "scalar_orders", "nested_orders")) {
                try {
                    table(name);
                }
                catch (NoSuchObjectException absent) {
                    continue;
                }
                client.dropTable(catalog, database, name, false, false, false);
            }
            client.dropDatabase(catalog, database, false, false, false);
            try {
                client.getDatabase(catalog, database);
                throw new IllegalStateException("Database still present after drop: " + database);
            }
            catch (NoSuchObjectException expected) {
                // The original database is gone. Only the named catalog belongs to this run.
            }
        }
        if (!catalog.equals(DEFAULT_CATALOG)) {
            client.dropCatalog(catalog);
            require(!client.getCatalogs().contains(catalog), "Catalog still present after drop: " + catalog);
        }
    }

    public static void main(String[] args) throws Exception {
        JsonNode input = JSON.readTree(new File(args[0]));
        Configuration conf = new Configuration();
        conf.set("hive.metastore.uris", input.get("endpoints").get("hms").asText());
        ObjectNode result = JSON.createObjectNode();
        ObjectNode removed = JSON.createObjectNode();
        IMetaStoreClient client = new HiveMetaStoreClient(conf, null, false);
        try {
            for (String alias : Arrays.asList("hive", "hive_named")) {
                Catalogs side = new Catalogs(client, input, alias);
                if (args[1].equals("cleanup")) {
                    side.cleanup();
                    continue;
                }
                JsonNode refund = input.get("physical").get(alias).get("refunds");
                if (args[1].equals("create") || args[1].equals("create-protocol")) {
                    side.create(refund);
                    if (args[1].equals("create-protocol")) {
                        removed.put(alias, side.removeProbe());
                    }
                }
                result.set(alias, side.verify(refund));
            }
        }
        finally {
            client.close();
        }
        if (args[1].equals("create-protocol")) {
            result.set("removed", removed);
        }
        System.out.println("HIVE_FACTS=" + result);
    }
}
