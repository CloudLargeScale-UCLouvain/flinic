package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.nio.charset.StandardCharsets;

/** The enumerator holds no real state (offsets live in the reader splits), but Flink needs a serializer. */
public class RDMAEnumeratorStateSerializer implements SimpleVersionedSerializer<String> {

    @Override
    public int getVersion() {
        return 1;
    }

    @Override
    public byte[] serialize(String state) {
        return (state == null ? "" : state).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public String deserialize(int version, byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
