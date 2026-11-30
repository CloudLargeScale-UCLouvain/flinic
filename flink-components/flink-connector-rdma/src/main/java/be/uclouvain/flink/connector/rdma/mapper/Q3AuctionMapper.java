package be.uclouvain.flink.connector.rdma.mapper;

import be.uclouvain.flink.connector.rdma.protobuf.Q3Auction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;

import java.nio.ByteBuffer;

/** Deserializes Query 3 Auction protobufs into RowData. */
public class Q3AuctionMapper implements MapFunction<ByteBuffer, RowData> {

    @Override
    public RowData map(ByteBuffer buffer) throws Exception {
        int messageLength = ProtobufMapperUtils.readLengthPrefix(buffer);
        if (messageLength > buffer.remaining()) {
            throw new IllegalArgumentException(
                "Q3AuctionMapper: message length " + messageLength + " exceeds remaining bytes " + buffer.remaining()
            );
        }

        ByteBuffer messageBuffer = buffer.slice();
        messageBuffer.limit(messageLength);
        Q3Auction.Q3AuctionEvent event = Q3Auction.Q3AuctionEvent.parseFrom(messageBuffer);

        buffer.position(buffer.position() + messageLength);

        GenericRowData row = new GenericRowData(2);
        row.setField(0, event.getId());
        row.setField(1, event.getSeller());
        return row;
    }
}
