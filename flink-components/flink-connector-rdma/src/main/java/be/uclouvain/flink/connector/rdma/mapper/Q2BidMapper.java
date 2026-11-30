package be.uclouvain.flink.connector.rdma.mapper;

import be.uclouvain.flink.connector.rdma.protobuf.Q2Bid;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;

import java.nio.ByteBuffer;

/** Deserializes Query 2 Bid protobufs into RowData. */
public class Q2BidMapper implements MapFunction<ByteBuffer, RowData> {

    @Override
    public RowData map(ByteBuffer buffer) throws Exception {
        int messageLength = ProtobufMapperUtils.readLengthPrefix(buffer);
        if (messageLength > buffer.remaining()) {
            throw new IllegalArgumentException(
                "Q2BidMapper: message length " + messageLength + " exceeds remaining bytes " + buffer.remaining()
            );
        }

        ByteBuffer messageBuffer = buffer.slice();
        messageBuffer.limit(messageLength);
        Q2Bid.Q2BidEvent event = Q2Bid.Q2BidEvent.parseFrom(messageBuffer);

        buffer.position(buffer.position() + messageLength);

        GenericRowData row = new GenericRowData(2);
        row.setField(0, event.getAuction());
        row.setField(1, event.getPrice());
        return row;
    }
}
