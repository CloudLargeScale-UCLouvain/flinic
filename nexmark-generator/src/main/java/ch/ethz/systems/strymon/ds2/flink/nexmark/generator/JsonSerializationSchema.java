package ch.ethz.systems.strymon.ds2.flink.nexmark.generator;

import org.apache.flink.api.common.serialization.SerializationSchema;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.model.Person;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/** Serializes Nexmark bids, auctions and persons to JSON in one pass, timestamps as "yyyy-MM-dd HH:mm:ss" UTC. */
public class JsonSerializationSchema<T> implements SerializationSchema<T> {

    private static final DateTimeFormatter SQL_TIMESTAMP_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final ObjectMapper mapper = buildMapper();

    private static ObjectMapper buildMapper() {
        SimpleModule module = new SimpleModule();
        module.addSerializer(Bid.class, new BidSerializer());
        module.addSerializer(Auction.class, new AuctionSerializer());
        module.addSerializer(Person.class, new PersonSerializer());
        return new ObjectMapper().registerModule(module);
    }

    public JsonSerializationSchema() {
    }

    @Override
    public byte[] serialize(T element) {
        try {
            return mapper.writeValueAsBytes(element);
        } catch (Exception e) {
            throw new RuntimeException("Could not serialize object of type " + element.getClass().toString(), e);
        }
    }

    /** Epoch millis as "yyyy-MM-dd HH:mm:ss" UTC (millis dropped). */
    private static String formatTimestamp(long epochMillis) {
        return LocalDateTime.ofEpochSecond(Math.floorDiv(epochMillis, 1000L), 0, ZoneOffset.UTC)
            .format(SQL_TIMESTAMP_FORMATTER);
    }

    private static final class BidSerializer extends JsonSerializer<Bid> {
        @Override
        public void serialize(Bid b, JsonGenerator gen, SerializerProvider provider) throws IOException {
            gen.writeStartObject();
            gen.writeNumberField("auction", b.auction);
            gen.writeNumberField("bidder", b.bidder);
            gen.writeNumberField("price", b.price);
            gen.writeStringField("dateTime", formatTimestamp(b.dateTime));
            gen.writeStringField("extra", b.extra);
            gen.writeEndObject();
        }
    }

    private static final class AuctionSerializer extends JsonSerializer<Auction> {
        @Override
        public void serialize(Auction a, JsonGenerator gen, SerializerProvider provider) throws IOException {
            gen.writeStartObject();
            gen.writeNumberField("id", a.id);
            gen.writeStringField("itemName", a.itemName);
            gen.writeStringField("description", a.description);
            gen.writeNumberField("initialBid", a.initialBid);
            gen.writeNumberField("reserve", a.reserve);
            gen.writeStringField("dateTime", formatTimestamp(a.dateTime));
            gen.writeStringField("expires", formatTimestamp(a.expires));
            gen.writeNumberField("seller", a.seller);
            gen.writeNumberField("category", a.category);
            gen.writeStringField("extra", a.extra);
            gen.writeEndObject();
        }
    }

    private static final class PersonSerializer extends JsonSerializer<Person> {
        @Override
        public void serialize(Person p, JsonGenerator gen, SerializerProvider provider) throws IOException {
            gen.writeStartObject();
            gen.writeNumberField("id", p.id);
            gen.writeStringField("name", p.name);
            gen.writeStringField("emailAddress", p.emailAddress);
            gen.writeStringField("creditCard", p.creditCard);
            gen.writeStringField("city", p.city);
            gen.writeStringField("state", p.state);
            gen.writeStringField("dateTime", formatTimestamp(p.dateTime));
            gen.writeStringField("extra", p.extra);
            gen.writeEndObject();
        }
    }
}
