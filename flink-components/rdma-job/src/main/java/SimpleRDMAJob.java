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

import be.uclouvain.flink.connector.rdma.protobuf.Legacy.FruitQuantityReduced;
import be.uclouvain.flink.connector.rdma.mapper.ProtobufMapperUtils;
import be.uclouvain.flink.connector.rdma.source.RDMASource;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Objects;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.DataStreamUtils;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import shared.FruitQuantity;
import shared.SensorEvent;
import shared.SensorEvent.SensorMessage;

/**
 * This Simple RDMA Job will simply read and discard all events, using or not Smart Ingestion using the SmartNIC.
 */
public class SimpleRDMAJob {

    private static final Logger LOG = LoggerFactory.getLogger(SimpleRDMAJob.class);
    private static final int REDUCED_FRUIT_OBJECT_SIZE = 32;
    private static final int FULL_FRUIT_OBJECT_SIZE = 512;

    /** Burns CPU by repeatedly hashing each event, to create backpressure. */
    private static class CpuSaturationMapper<T> implements MapFunction<T, T> {
        private final int iterations;

        public CpuSaturationMapper(int iterations) {
            this.iterations = iterations;
        }

        @Override
        public T map(T event) throws Exception {
            // Repeatedly compute hash to saturate CPU
            for (int i = 0; i < iterations; i++) {
                event.hashCode();
            }
            return event;
        }
    }

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        // Kafka or RDMA?
        boolean rdma = params.getBoolean("rdma", false);
        boolean noProjection = params.getBoolean("noProjection", false);
        // Kafka parameters
        String bootstrapServers = params.get("bootstrapServers", "10.100.0.1:9094");
        String topic = params.get("topic", "test-ingestion-16");
        // RDMA parameters
        String address = params.get("address", "localhost");
        int firstPort = params.getInt("firstPort", 8061);
        int batchSize = params.getInt("batchSize", 1024);
        int smartNicThreads = params.getInt("smartNicThreads", 1);
        //Stream parameters
        boolean print = params.getBoolean("print", false);
        //type of events
        String type = params.get("type", "sensors");
        // CPU saturation parameter (for fruits pipeline)
        int cpuIterations = params.getInt("cpuIterations", 0);
        boolean disableOperatorChaining = params.getBoolean("disableOperatorChaining", false);

        if (Objects.equals(type, "sensors")) {
            launchSensorsPipeline(rdma, address, firstPort, batchSize, smartNicThreads, bootstrapServers, topic, print);
        } else if (Objects.equals(type, "fruits")) {
            launchFruitsPipeline(rdma, noProjection, address, firstPort, batchSize, smartNicThreads, bootstrapServers, topic, print, cpuIterations, disableOperatorChaining);
        }
    }

    private static void launchSensorsPipeline(boolean rdma, String address, int firstPort, int batchSize, int smartNicThreads, String bootstrapServers, String topic, boolean print) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SingleOutputStreamOperator<SensorEvent> stream;
        if (rdma) {
            MapFunction<ByteBuffer, SensorEvent> mapper = buf -> {
                byte[] arr_message_id = new byte[36];
                buf.get(arr_message_id);
                String messageId = new String(arr_message_id);

                int sensorId = buf.getInt();

                double temperature = buf.getDouble();
                double pressure = buf.getDouble();
                double vibration = buf.getDouble();
                SensorMessage message = new SensorMessage(temperature, pressure, vibration);

                byte[] arr_timestamp = new byte[30];
                buf.get(arr_timestamp);
                String timestamp = new String(arr_timestamp);

                return new SensorEvent(messageId, sensorId, message, timestamp);
            };
            var source = new RDMASource<SensorEvent>(address, firstPort, batchSize, 200, smartNicThreads, mapper);
            stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "RDMA source").returns(SensorEvent.class);
        } else {
            var source = KafkaSource.<SensorEvent>builder().setBootstrapServers(bootstrapServers).setTopics(topic).setGroupId("iot-sensors").setStartingOffsets(OffsetsInitializer.earliest()).setValueOnlyDeserializer(new JsonDeserializationSchema<>(SensorEvent.class)).setBounded(OffsetsInitializer.latest()).build();
            stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka source");
        }

        if (print) stream.print();
        else stream.sinkTo(new DiscardingSink<>());

        env.disableOperatorChaining();
        env.execute("RDMA Job");
    }

    private static void launchFruitsPipeline(boolean rdma, boolean noProjection, String address, int firstPort, int batchSize, int smartNicThreads, String bootstrapServers, String topic, boolean print, int cpuIterations, boolean disableOperatorChaining) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        if (rdma) {
            if (noProjection) {
                MapFunction<ByteBuffer, FruitQuantity> mapper = buf -> {
                    int messageLength = ProtobufMapperUtils.readLengthPrefix(buf);
                    if (messageLength > buf.remaining()) {
                        throw new IllegalArgumentException(
                            "LegacyFruitMapper: message length " + messageLength + " exceeds remaining bytes " + buf.remaining()
                        );
                    }
                    ByteBuffer messageBuffer = buf.slice();
                    messageBuffer.limit(messageLength);
                    be.uclouvain.flink.connector.rdma.protobuf.Legacy.FruitQuantity event =
                        be.uclouvain.flink.connector.rdma.protobuf.Legacy.FruitQuantity.parseFrom(messageBuffer);
                    FruitQuantity fq = new FruitQuantity();
                    fq.fruit = event.getFruit();
                    fq.quantity = event.getQuantity();
                    fq.location = event.getLocation();
                    fq.supplier = event.getSupplier();
                    fq.batchId = event.getBatchId();
                    fq.timestamp = event.getTimestamp();
                    fq.unit = event.getUnit();
                    fq.weight = event.getWeight();
                    fq.qualityGrade = event.getQualityGrade();
                    fq.packaging = event.getPackaging();
                    buf.position(buf.position() + messageLength);
                    return fq;
                };
                var source = new RDMASource<>(address, firstPort, batchSize, FULL_FRUIT_OBJECT_SIZE, smartNicThreads, mapper);
                SingleOutputStreamOperator<FruitQuantity> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "RDMA source").returns(FruitQuantity.class);

                if (cpuIterations > 0) {
                    stream = stream.map(new CpuSaturationMapper<>(cpuIterations));
                }

                if (print) {
                    stream.print();
                } else {
                    stream.map(fq -> fq.quantity).sinkTo(new DiscardingSink<>());
                }
            } else {
                // Here we only need to parse two needed fields and aggregate
                MapFunction<ByteBuffer, FruitQuantity.Reduced> mapper = buf -> {
                    int messageLength = ProtobufMapperUtils.readLengthPrefix(buf);
                    if (messageLength > buf.remaining()) {
                        throw new IllegalArgumentException(
                            "Q2BidMapper: message length " + messageLength + " exceeds remaining bytes " + buf.remaining()
                        );
                    }
                    ByteBuffer messageBuffer = buf.slice();
                    messageBuffer.limit(messageLength);
                    FruitQuantityReduced event = FruitQuantityReduced.parseFrom(messageBuffer);
                    FruitQuantity.Reduced fq = new FruitQuantity.Reduced();
                    fq.fruit = event.getFruit();
                    fq.quantity = event.getQuantity();
                    buf.position(buf.position() + messageLength);
                    return fq;
                };
                var source = new RDMASource<>(address, firstPort, batchSize, REDUCED_FRUIT_OBJECT_SIZE, smartNicThreads, mapper);
                SingleOutputStreamOperator<FruitQuantity.Reduced> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "RDMA source").returns(FruitQuantity.Reduced.class);
                // Apply CPU saturation if cpuIterations > 0
                if (cpuIterations > 0) {
                    stream = stream.map(new CpuSaturationMapper<>(cpuIterations));
                }

                if (print) {
                    stream.print();
                } else {
                    stream.map(fq -> fq.quantity).sinkTo(new DiscardingSink<>());
                }
            }
        } else {
            // Here we process all the JSON even if fields are not needed, then we need to filter and aggregate
            var source = KafkaSource.<FruitQuantity>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId("iot-sensors")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(FruitQuantity.class))
                .setBounded(OffsetsInitializer.latest())
                .setProperty("max.partition.fetch.bytes", "1000000000")
                .setProperty("fetch.max.bytes", "2147483135")
                .build();
            SingleOutputStreamOperator<FruitQuantity> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka source");

            // Apply CPU saturation if cpuIterations > 0
            if (cpuIterations > 0) {
                stream = stream.map(new CpuSaturationMapper<>(cpuIterations));
            }

            if (print) {
                stream.print();
            } else {
                stream.keyBy(fq -> fq.fruit).map(fq -> fq.quantity).sinkTo(new DiscardingSink<>());
            }
        }

        if (disableOperatorChaining)
            env.disableOperatorChaining();
        var ep = env.getExecutionPlan();
        System.out.println(ep );
        env.execute("RDMA Job");
    }
}
