package be.uclouvain.flink.connector.rdma.mapper;

import be.uclouvain.flink.connector.rdma.protobuf.Q3Person;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.nio.ByteBuffer;

/** Deserializes Query 3 Person protobufs into RowData. */
public class Q3PersonMapper implements MapFunction<ByteBuffer, RowData> {

    @Override
    public RowData map(ByteBuffer buffer) throws Exception {
        int messageLength = ProtobufMapperUtils.readLengthPrefix(buffer);
        if (messageLength > buffer.remaining()) {
            throw new IllegalArgumentException(
                "Q3PersonMapper: message length " + messageLength + " exceeds remaining bytes " + buffer.remaining()
            );
        }

        ByteBuffer messageBuffer = buffer.slice();
        messageBuffer.limit(messageLength);
        Q3Person.Q3PersonEvent event = Q3Person.Q3PersonEvent.parseFrom(messageBuffer);

        buffer.position(buffer.position() + messageLength);

        GenericRowData row = new GenericRowData(4);
        row.setField(0, event.getId());
        row.setField(1, StringData.fromString(event.getName()));
        row.setField(2, StringData.fromString(event.getCity()));
        row.setField(3, StringData.fromString(event.getState()));
        return row;
    }
}
