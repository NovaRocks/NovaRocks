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

/** External HMS fixture admin only. The Paimon writer supplies the files and expected rows. */
public final class Catalogs {
    private static final String OWNER = "novarocks.fixture.run";
    private static final String PREFIX = "org.apache.paimon.hive.";
    private static final String IN = PREFIX + "mapred.PaimonInputFormat";
    private static final String OUT = PREFIX + "mapred.PaimonOutputFormat";

    private static void register(IMetaStoreClient hms, String catalog, String name,
            String root, String owner) throws Exception {
        StorageDescriptor sd = new StorageDescriptor();
        sd.setCols(Arrays.asList(new FieldSchema("order_id", "int", null),
                new FieldSchema("dt", "string", null)));
        sd.setLocation(root);
        sd.setInputFormat(IN);
        sd.setOutputFormat(OUT);
        sd.setSerdeInfo(new SerDeInfo(null, PREFIX + "PaimonSerDe", new HashMap<>()));
        sd.setParameters(new HashMap<>());
        sd.setBucketCols(new ArrayList<>());
        sd.setSortCols(new ArrayList<>());
        Table table = new Table();
        table.setCatName(catalog);
        table.setDbName("sales");
        table.setTableName(name);
        table.setOwner("hive");
        table.setTableType("EXTERNAL_TABLE");
        table.setSd(sd);
        table.setPartitionKeys(new ArrayList<>());
        Map<String, String> params = new HashMap<>();
        params.put(OWNER, owner);
        params.put("EXTERNAL", "TRUE");
        params.put("table_type", "PAIMON");
        table.setParameters(params);
        hms.createTable(table);
    }

    private static void check(Table t, String catalog, String owner, String location) {
        if (!catalog.equals(t.getCatName()) || !owner.equals(t.getParameters().get(OWNER))
                || !location.equals(t.getSd().getLocation()) || !IN.equals(t.getSd().getInputFormat())
                || !OUT.equals(t.getSd().getOutputFormat()) || !"EXTERNAL_TABLE".equals(t.getTableType())) {
            throw new IllegalStateException("Unexpected Paimon registration");
        }
    }

    public static void main(String[] args) throws Exception {
        ObjectMapper json = new ObjectMapper();
        JsonNode input = json.readTree(new File(args[0]));
        String root = input.get("root").asText();
        String run = input.get("run").asText();
        String action = args[1];
        Configuration conf = new Configuration();
        conf.set("hive.metastore.uris", "thrift://127.0.0.1:9083");
        IMetaStoreClient hms = new HiveMetaStoreClient(conf, null, false);
        ObjectNode facts = json.createObjectNode();
        try {
            for (String catalog : Arrays.asList("hive", "eu")) {
                boolean named = catalog.equals("eu");
                String path = root + (named ? "/allowed/imports" : "/allowed/default") + "/sales.db/orders";
                if (action.equals("create")) {
                    if (named) {
                        Catalog cat = new Catalog();
                        cat.setName(catalog);
                        cat.setLocationUri("file:///opt/hive/data/eu");
                        hms.createCatalog(cat);
                    }
                    Database db = new Database("sales", "Paimon test",
                            "file:///opt/hive/data/" + catalog + "/sales.db",
                            Collections.singletonMap(OWNER, run));
                    db.setCatalogName(catalog);
                    hms.createDatabase(db);
                    register(hms, catalog, "orders", path, run);
                    if (named) {
                        register(hms, catalog, "outside", root + "/outside/sales.db/orders", run);
                        register(hms, catalog, "missing", root + "/allowed/missing/sales.db/orders", run);
                    }
                } else if (named && action.equals("redirect")) {
                    check(hms.getTable(catalog, "sales", "orders"), catalog, run, path);
                    hms.dropTable(catalog, "sales", "orders", false, false, false);
                    path = root + "/allowed/replacement/sales.db/orders";
                    register(hms, catalog, "orders", path, run);
                }
                Table table = hms.getTable(catalog, "sales", "orders");
                check(table, catalog, run, path);
                ObjectNode row = facts.putObject(catalog);
                row.put("location", table.getSd().getLocation());
                row.put("catalog", table.getCatName());
                row.put("input", table.getSd().getInputFormat());
                row.put("output", table.getSd().getOutputFormat());
                row.put("type", table.getTableType());
            }
        } finally {
            hms.close();
        }
        System.out.println("HIVE_FACTS=" + facts);
    }
}
