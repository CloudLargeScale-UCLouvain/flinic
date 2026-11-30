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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** End-to-end latency over the vanilla Kafka path: emits now - record.timestamp() (ms) to Kafka. */
public class LatencyJob {

    private static final Logger LOG = LoggerFactory.getLogger(LatencyJob.class);

    /** Discards the payload and emits the latency derived from the Kafka record timestamp. */
    private static class RecordLatencyDeserializer implements KafkaRecordDeserializationSchema<Long> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Long> out) {
            long now = System.currentTimeMillis();
            out.collect(now - record.timestamp());
        }

        @Override
        public TypeInformation<Long> getProducedType() {
            return TypeInformation.of(Long.class);
        }
    }

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);

        String bootstrapServers = params.get("bootstrapServers", "localhost:9092");
        String inputTopic = params.get("inputTopic", params.get("topic", "test-ingestion-16"));
        String outputTopic = params.get("outputTopic", "latency");
        String groupId = params.get("groupId", "latency-probe");
        // Keep reading live by default; set bounded=true to stop at current end of topic
        boolean bounded = params.getBoolean("bounded", false);
        boolean print = params.getBoolean("print", false);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        var sourceBuilder = KafkaSource.<Long>builder()
            .setBootstrapServers(bootstrapServers)
            .setTopics(inputTopic)
            .setGroupId(groupId)
            .setStartingOffsets(OffsetsInitializer.latest())
            .setDeserializer(new RecordLatencyDeserializer());
        if (bounded) {
            sourceBuilder.setBounded(OffsetsInitializer.latest());
        }
        // Optional fetch.min.bytes / fetch.max.wait.ms; raise the fetch size caps so they do not cap fetch.min.bytes
        sourceBuilder.setProperty("max.partition.fetch.bytes", "1000000000");
        sourceBuilder.setProperty("fetch.max.bytes", "2147483135");
        if (params.has("fetchMinBytes")) {
            sourceBuilder.setProperty("fetch.min.bytes", params.get("fetchMinBytes"));
        }
        if (params.has("fetchMaxWaitMs")) {
            sourceBuilder.setProperty("fetch.max.wait.ms", params.get("fetchMaxWaitMs"));
        }
        KafkaSource<Long> source = sourceBuilder.build();

        SingleOutputStreamOperator<Long> latencies =
            env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka source");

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

        env.execute("Kafka -> Flink end-to-end latency");
    }
}
