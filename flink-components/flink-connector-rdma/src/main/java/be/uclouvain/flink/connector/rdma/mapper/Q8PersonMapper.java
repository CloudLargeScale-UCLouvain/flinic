package be.uclouvain.flink.connector.rdma.mapper;

import be.uclouvain.flink.connector.rdma.protobuf.Q8Person;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.formats.common.TimeFormats;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;

/** Deserializes Query 8 Person protobufs into RowData. */
public class Q8PersonMapper implements MapFunction<ByteBuffer, RowData> {

    @Override
    public RowData map(ByteBuffer buffer) throws Exception {
        int messageLength = ProtobufMapperUtils.readLengthPrefix(buffer);
        if (messageLength > buffer.remaining()) {
            throw new IllegalArgumentException(
                "Q8PersonMapper: message length " + messageLength + " exceeds remaining bytes " + buffer.remaining()
            );
        }

        ByteBuffer messageBuffer = buffer.slice();
        messageBuffer.limit(messageLength);
        Q8Person.Q8PersonEvent event = Q8Person.Q8PersonEvent.parseFrom(messageBuffer);

        buffer.position(buffer.position() + messageLength);

        BinaryRowData row = new BinaryRowData(3);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeLong(0, event.getId());
        writer.writeString(1, StringData.fromString(event.getName()));

        LocalDateTime ldt = LocalDateTime.parse(event.getDateTime(), TimeFormats.SQL_TIMESTAMP_FORMAT);
        writer.writeTimestamp(2, TimestampData.fromLocalDateTime(ldt), 3);

        writer.complete();
        return row;
    }
}
