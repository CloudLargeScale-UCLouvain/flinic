package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.api.connector.source.SourceSplit;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

public class RDMASplit implements SourceSplit {

    private final String address;
    private final int port;
    // Kafka partition -> next offset to read, from the last aligned checkpoint marker (empty: fresh start).
    private final Map<Integer, Long> offsets;

    public RDMASplit(String address, int port) {
        this(address, port, Collections.emptyMap());
    }

    public RDMASplit(String address, int port, Map<Integer, Long> offsets) {
        this.address = address;
        this.port = port;
        this.offsets = Collections.unmodifiableMap(new TreeMap<>(offsets));
    }

    public String getAddress() {
        return address;
    }

    public int getPort() {
        return port;
    }

    public Map<Integer, Long> getOffsets() {
        return offsets;
    }

    public RDMASplit withOffsets(Map<Integer, Long> newOffsets) {
        return new RDMASplit(address, port, newOffsets);
    }

    @Override
    public String splitId() {
        return getAddress() + ":" + getPort();
    }

    @Override
    public String toString() {
        return "RDMASplit{" + splitId() + ", offsets=" + offsets + "}";
    }
}
