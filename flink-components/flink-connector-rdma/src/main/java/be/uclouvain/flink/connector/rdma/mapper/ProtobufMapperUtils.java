package be.uclouvain.flink.connector.rdma.mapper;

import java.nio.ByteBuffer;

public final class ProtobufMapperUtils {

    private static final int MESSAGE_LENGTH_BYTES = Integer.BYTES;

    private ProtobufMapperUtils() {}

    public static int readLengthPrefix(ByteBuffer buffer) {
        if (buffer.remaining() < MESSAGE_LENGTH_BYTES) {
            throw new IllegalArgumentException("Malformed protobuf fixed length prefix (truncated)");
        }

        int messageLength = buffer.getInt();
        if (messageLength < 0) {
            throw new IllegalArgumentException("Protobuf length prefix is negative: " + messageLength);
        }
        return messageLength;
    }
}
