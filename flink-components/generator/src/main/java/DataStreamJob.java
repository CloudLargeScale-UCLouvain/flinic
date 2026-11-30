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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import java.util.Properties;
import shared.FruitQuantity;
import shared.SensorEvent;
import shared.SensorEvent.SensorMessage;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.UUID;

public class DataStreamJob {

	private static SensorEvent generateSensorEvent(Long dontcare) {
		Random rand = new Random();

		int sensorId;
		if (rand.nextDouble() < 0.5) {
			sensorId = rand.nextInt();
		} else {
			sensorId = 42;
		}

		double temperature = 15 + (35 - 15) * rand.nextDouble();
		double pressure = 950 + (1050 - 950) * rand.nextDouble();
		double vibration = 10 * rand.nextDouble();

		String timestamp = DateTimeFormatter.ISO_INSTANT.format(Instant.now().atOffset(ZoneOffset.UTC));

		SensorMessage message = new SensorMessage (
				Math.round(temperature * 100.0) / 100.0,
				Math.round(pressure * 100.0) / 100.0,
				Math.round(vibration * 100.0) / 100.0
		);

		return new SensorEvent(UUID.randomUUID().toString(), sensorId, message, timestamp);
	}


	public static void main(String[] args) throws Exception {
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

		final ParameterTool params = ParameterTool.fromArgs(args);
		String bootstrapServers = params.get("host", "localhost:9092");
		String topic = params.get("topic", "test-ingestion-16");
		long count = params.getLong("count", 100000000);
		String type = params.get("type", "sensors");
		boolean skew = params.getBoolean("skew", false);
		double zipfExponent = params.getDouble("zipfExponent", 0.0);
		// Total records/s across subtasks, <= 0 for unbounded
		double rate = params.getDouble("rate", 0.0);
		RateLimiterStrategy rateLimiter =
				rate > 0 ? RateLimiterStrategy.perSecond(rate) : RateLimiterStrategy.noOp();

		// Optional producer batching (linger.ms=0 and batch.size=0 disable it)
		Properties producerProps = new Properties();
		if (params.has("lingerMs")) {
			producerProps.setProperty("linger.ms", params.get("lingerMs"));
		}
		if (params.has("batchSize")) {
			producerProps.setProperty("batch.size", params.get("batchSize"));
		}

		if (type.equals("sensors")) {
			 DataGeneratorSource<SensorEvent> source = new DataGeneratorSource<>(
                     DataStreamJob::generateSensorEvent,
                     count,
                     rateLimiter,
                     TypeInformation.of(SensorEvent.class)
             );
			 KafkaSink<SensorEvent> sink = KafkaSink.<SensorEvent>builder()
					.setBootstrapServers(bootstrapServers)
					.setKafkaProducerConfig(producerProps)
					.setRecordSerializer(KafkaRecordSerializationSchema.builder()
							.setTopic(topic)
							.setValueSerializationSchema(new JsonSerializationSchema<SensorEvent>())
							.build())
					.build();
			env.fromSource(source, WatermarkStrategy.noWatermarks(), "generator").sinkTo(sink);
		} else if (type.equals("fruits")) {
			DataGeneratorSource<FruitQuantity> source = new DataGeneratorSource<>(
					new FruitQuantityGenerator(skew, zipfExponent),
					count,
					rateLimiter,
					TypeInformation.of(FruitQuantity.class)
			);
			KafkaSink<FruitQuantity> sink = KafkaSink.<FruitQuantity>builder()
					.setBootstrapServers(bootstrapServers)
					.setKafkaProducerConfig(producerProps)
					.setRecordSerializer(KafkaRecordSerializationSchema.builder()
							.setTopic(topic)
							.setValueSerializationSchema(new JsonSerializationSchema<FruitQuantity>())
							.build())
					.build();
			env.fromSource(source, WatermarkStrategy.noWatermarks(), "generator").sinkTo(sink);
		}

		env.execute("Flink Generator To Kafka");
	}
}
