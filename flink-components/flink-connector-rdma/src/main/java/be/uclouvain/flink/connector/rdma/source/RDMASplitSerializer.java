package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.*;
import java.util.HashMap;
import java.util.Map;

public class RDMASplitSerializer implements SimpleVersionedSerializer<RDMASplit> {

    // v1: address, port. v2: + checkpointed Kafka offsets.
    private static final int VERSION = 2;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(RDMASplit split) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(baos)) {
            out.writeUTF(split.getAddress());
            out.writeInt(split.getPort());
            out.writeInt(split.getOffsets().size());
            for (Map.Entry<Integer, Long> e : split.getOffsets().entrySet()) {
                out.writeInt(e.getKey());
                out.writeLong(e.getValue());
            }
        }
        return baos.toByteArray();
    }

    @Override
    public RDMASplit deserialize(int version, byte[] bytes) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            String address = in.readUTF();
            int port = in.readInt();
            Map<Integer, Long> offsets = new HashMap<>();
            if (version >= 2) {
                int n = in.readInt();
                for (int i = 0; i < n; i++) {
                    offsets.put(in.readInt(), in.readLong());
                }
            }
            return new RDMASplit(address, port, offsets);
        }
    }
}
