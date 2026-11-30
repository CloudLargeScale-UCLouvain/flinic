package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.api.connector.source.SourceEvent;

import java.util.HashMap;
import java.util.Map;

/** Reader -> enumerator: about to accept the NIC connections, resuming from these offsets (empty: fresh). */
public class RDMAReaderReadyEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final HashMap<Integer, Long> offsets;

    public RDMAReaderReadyEvent(Map<Integer, Long> offsets) {
        this.offsets = new HashMap<>(offsets);
    }

    public Map<Integer, Long> getOffsets() {
        return offsets;
    }
}
