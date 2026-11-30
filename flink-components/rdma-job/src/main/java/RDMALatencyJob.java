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

import be.uclouvain.flink.connector.rdma.mapper.ProtobufMapperUtils;
import be.uclouvain.flink.connector.rdma.source.RDMASource;

import java.nio.ByteBuffer;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** End-to-end latency over the SmartNIC path: reads [len][protobuf][8-byte Kafka ts] and emits now - ts (ms) to Kafka. */
public class RDMALatencyJob {

    private static final Logger LOG = LoggerFactory.getLogger(RDMALatencyJob.class);

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);

        // RDMA source parameters (must match the ingestion configuration).
        String address = params.get("address", "localhost");
        int firstPort = params.getInt("firstPort", 8061);
        int batchSize = params.getInt("batchSize", 1024);
        // >= the ingestion's RDMA_OBJECT_SIZE (protobuf + 8-byte timestamp)
        int objectSize = params.getInt("objectSize", 32);
        int smartNicThreads = params.getInt("smartNicThreads", 1);

        // Kafka sink parameters.
        String bootstrapServers = params.get("bootstrapServers", "localhost:9092");
        String outputTopic = params.get("outputTopic", "latency");
        boolean print = params.getBoolean("print", false);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Read [length prefix][protobuf][8-byte Kafka ts], keep only the latency.
        MapFunction<ByteBuffer, Long> mapper = buf -> {
            int messageLength = ProtobufMapperUtils.readLengthPrefix(buf);
            if (messageLength > buf.remaining()) {
                throw new IllegalArgumentException(
                    "RDMALatencyJob: message length " + messageLength
                        + " exceeds remaining bytes " + buf.remaining());
            }
            // Skip the protobuf payload; the appended timestamp follows it.
            buf.position(buf.position() + messageLength);
            long kafkaTs = buf.getLong();
            return System.currentTimeMillis() - kafkaTs;
        };

        var source = new RDMASource<>(address, firstPort, batchSize, objectSize, smartNicThreads, mapper);
        SingleOutputStreamOperator<Long> latencies =
            env.fromSource(source, WatermarkStrategy.noWatermarks(), "RDMA source").returns(Long.class);

        if (print) {
            latencies.print();
        }

        // Emit the latency (in ms) as a plain decimal string to the output topic.
        KafkaSink<String> sink = KafkaSink.<String>builder()
            .setBootstrapServers(bootstrapServers)
            .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                .setTopic(outputTopic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
            .build();
        latencies.map(String::valueOf).sinkTo(sink);

        env.execute("RDMA -> Flink end-to-end latency (Kafka append time)");
    }
}
