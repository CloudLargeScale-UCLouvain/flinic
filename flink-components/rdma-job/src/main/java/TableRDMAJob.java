/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.types.logical.RowType;

public class TableRDMAJob {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);

        String address = params.get("address", "localhost");
        int firstPort = params.getInt("firstPort", 8061);
        int batchSize = params.getInt("batchSize", 1024);
        int objectSize = params.getInt("objectSize", 28);
        int smartNicThreads = params.getInt("smartNicThreads", 1);
        boolean execute = params.getBoolean("execute", false);

        TableEnvironment tEnv = TableEnvironment.create(
            EnvironmentSettings.newInstance().inStreamingMode().build()
        );

        String escapedAddress = address.replace("'", "''");
        String sourceDdl = String.format(
            "CREATE TABLE rdma_src (\n" +
            "  fruit CHAR,\n" +
            "  quantity INT\n" +
            ") WITH (\n" +
            "  'connector' = 'rdma',\n" +
            "  'address' = '%s',\n" +
            "  'first-port' = '%d',\n" +
            "  'batch-size' = '%d',\n" +
            "  'object-size' = '%d',\n" +
            "  'nthreads' = '%d'\n" +
            ")",
            escapedAddress,
            firstPort,
            batchSize,
            objectSize,
            smartNicThreads
        );
        tEnv.executeSql(sourceDdl);

        Table table = tEnv.from("rdma_src");
        ResolvedSchema resolvedSchema = table.getResolvedSchema();
        RowType rowType = (RowType) resolvedSchema.toPhysicalRowDataType().getLogicalType();
        rowType.getFields().forEach(field -> {
            System.out.println("Field Name: " + field.getName());
            System.out.println("Logical Type: " + field.getType());
            System.out.println("Is Variable Length: " + !field.getType().isNullable());
        });


        String query = "SELECT fruit, quantity FROM rdma_src";
        if (!execute) {
            System.out.println(tEnv.explainSql(query));
            return;
        }

        tEnv.executeSql(query).print();
    }
}
