package be.uclouvain.flink.connector.rdma.mapper;

import be.uclouvain.flink.connector.rdma.protobuf.Q1Bid;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.formats.common.TimeFormats;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;

/** Deserializes Query 1 Bid protobufs into RowData. */
public class Q1BidMapper implements MapFunction<ByteBuffer, RowData> {

    @Override
    public RowData map(ByteBuffer buffer) throws Exception {
        int messageLength = ProtobufMapperUtils.readLengthPrefix(buffer);
        if (messageLength > buffer.remaining()) {
            throw new IllegalArgumentException(
                "Q1BidMapper: message length " + messageLength + " exceeds remaining bytes " + buffer.remaining()
            );
        }

        ByteBuffer messageBuffer = buffer.slice();
        messageBuffer.limit(messageLength);
        Q1Bid.Q1BidEvent event = Q1Bid.Q1BidEvent.parseFrom(messageBuffer);

        buffer.position(buffer.position() + messageLength);

        BinaryRowData row = new BinaryRowData(5);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeLong(0, event.getAuction());
        writer.writeLong(1, event.getBidder());
        writer.writeLong(2, event.getPrice());

        LocalDateTime ldt = LocalDateTime.parse(event.getDateTime(), TimeFormats.SQL_TIMESTAMP_FORMAT);
        writer.writeTimestamp(3, TimestampData.fromLocalDateTime(ldt), 3);

        writer.writeString(4, StringData.fromString(event.getExtra()));
        writer.complete();

        return row;
    }
}
