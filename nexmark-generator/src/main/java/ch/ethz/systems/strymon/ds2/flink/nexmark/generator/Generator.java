package ch.ethz.systems.strymon.ds2.flink.nexmark.generator;

import java.util.Properties;

import org.apache.beam.sdk.nexmark.NexmarkUtils;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.model.Person;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.MultipleParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.BidSourceFunction;
import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.AuctionSourceFunction;
import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.PersonSourceFunction;
import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.generator.SkewedBidGenerator;
import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.generator.SkewedAuctionGenerator;
public class Generator {
    public static void main(String[] args) throws Exception {
        final MultipleParameterTool params = MultipleParameterTool.fromArgs(args);
        StreamExecutionEnvironment env;
        String remoteAddress = params.get("jobmanager.rpc.address");
        if (remoteAddress == null) {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
        } else {
            env = StreamExecutionEnvironment.createRemoteEnvironment(remoteAddress.split(":")[0], Integer.parseInt(remoteAddress.split(":")[1]), "flink-examples/target/flink-examples-1.0-SNAPSHOT.jar");
        }
        String kafkaProducerAddress = params.get("kafkaProducerAddress", "kafka-edge1:9092,localhost:9094");

        final int bidRate = params.getInt("bidRate", 0);
        final int auctionRate = params.getInt("auctionRate", 0);
        final int personRate = params.getInt("personRate", 0);

        // --- Skew knobs ---------------------------------------------------------------------
        // *Ratio = probability a record hits the hot key: P(hot) = 1 - 1/ratio (bigger => more hot records).
        // *Batch = number of consecutive ids that share one hot key (the "moving window size"). Measured
        //          in records, so size it to the run length, not the ingestion rate. Bigger => the hotspot
        //          dwells on one partition longer => persistent skew on keyBy(auction|bidder|seller).
        //          Set a batch above the total ids generated to pin a single hot key for the whole run.
        // Defaults reproduce stock Nexmark (no extra skew).
        final int hotAuctionRatio = params.getInt("hotAuctionRatio", NexmarkConfiguration.DEFAULT.hotAuctionRatio);
        final int hotBidderRatio = params.getInt("hotBidderRatio", NexmarkConfiguration.DEFAULT.hotBiddersRatio);
        final int hotSellerRatio = params.getInt("hotSellerRatio", NexmarkConfiguration.DEFAULT.hotSellersRatio);
        final long hotAuctionBatch = params.getLong("hotAuctionBatch", SkewedBidGenerator.DEFAULT_HOT_AUCTION_BATCH);
        final long hotBidderBatch = params.getLong("hotBidderBatch", SkewedBidGenerator.DEFAULT_HOT_BIDDER_BATCH);
        final long hotSellerBatch = params.getLong("hotSellerBatch", SkewedAuctionGenerator.DEFAULT_HOT_SELLER_BATCH);


        Integer parallelism = params.getInt("parallelism", 1);
        env.setParallelism(parallelism);
        //env.disableOperatorChaining();
        
        KafkaSink<Bid> bidSink = KafkaSink.<Bid>builder()
            .setBootstrapServers(kafkaProducerAddress)
            .setProperty("properties.retries", "5")
            .setProperty("metadata.max.age.ms", "3600000")
            .setRecordSerializer(KafkaRecordSerializationSchema.<Bid>builder()
                .setTopic("bid")
                // No message key: Kafka's default partitioner spreads records evenly across partitions.
                // Skew is produced by the generator and only materializes after the reader's keyBy.
                .setValueSerializationSchema(new JsonSerializationSchema<>())
                .build())
            .build();    
    
        // Define KafkaSink for Auction
        KafkaSink<Auction> auctionSink = KafkaSink.<Auction>builder()
            .setBootstrapServers(kafkaProducerAddress)
            .setProperty("properties.retries", "5")
            .setProperty("metadata.max.age.ms", "3600000")
            .setRecordSerializer(KafkaRecordSerializationSchema.<Auction>builder()
                .setTopic("auction")
                // No message key: Kafka's default partitioner spreads records evenly across partitions.
                .setValueSerializationSchema(new JsonSerializationSchema<>())
                .build())
            .build();
        KafkaSink<Person> personSink = KafkaSink.<Person>builder()
            .setBootstrapServers(kafkaProducerAddress)
            .setProperty("properties.retries", "5")
            .setProperty("metadata.max.age.ms", "3600000")
            .setRecordSerializer(KafkaRecordSerializationSchema.<Person>builder()
                .setTopic("person")
                // No message key: Kafka's default partitioner spreads records evenly across partitions.
                .setValueSerializationSchema(new JsonSerializationSchema<>())
                .build())
            .build();    

        if (bidRate > 0) {
            DataStream<Bid> bidStream = env.addSource(new BidSourceFunction(
                    bidRate, hotAuctionRatio, hotBidderRatio, hotAuctionBatch, hotBidderBatch))
                .setParallelism(params.getInt("p-bid-source", 1))
                .name("Bids Source")
                .uid("Bids-Source")
                .slotSharingGroup("bid");

            bidStream.sinkTo(bidSink).setParallelism(params.getInt("p-bid-source", 1));
        }

        if (auctionRate > 0) {
            DataStream<Auction> auctionStream = env.addSource(new AuctionSourceFunction(
                    auctionRate, hotSellerRatio, hotSellerBatch))
                .name("Custom Source: Auctions")
                .setParallelism(params.getInt("p-auction-source", 1))
                .slotSharingGroup("auction");

            auctionStream.sinkTo(auctionSink).setParallelism(params.getInt("p-auction-source", 1));
        }

        if (personRate > 0) {
            DataStream<Person> personStream = env.addSource(new PersonSourceFunction(personRate))
                .name("Persons source")
                .setParallelism(params.getInt("p-person-source", 1))
                .slotSharingGroup("person");
            personStream.sinkTo(personSink).setParallelism(params.getInt("p-person-source", 1));
        }



        env.execute("Nexmark Kafka generator");
    }
}
