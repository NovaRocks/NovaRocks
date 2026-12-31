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


import java.util.List;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;

import static java.util.Collections.singletonList;

final class Statistics {
    static final String ENGINE = "hive";

    static boolean write(IMetaStoreClient client, ColumnStatistics stats, boolean table) throws Exception {
        stats.setEngine(ENGINE);
        return table ? client.updateTableColumnStatistics(stats) : client.updatePartitionColumnStatistics(stats);
    }

    static List<ColumnStatisticsObj> read(IMetaStoreClient client, String catalog, String database,
                                           String date) throws Exception {
        List<String> columns = singletonList("amount");
        String part = "ds=" + date;
        return date == null
                ? client.getTableColumnStatistics(catalog, database, "flat_orders", columns, ENGINE)
                : client.getPartitionColumnStatistics(catalog, database, "orders", singletonList(part), columns, ENGINE).get(part);
    }
}
