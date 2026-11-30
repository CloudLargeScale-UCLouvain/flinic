package be.uclouvain.flink.connector.rdma.source;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.nio.ByteBuffer;

public class RDMASource<T> implements Source<T, RDMASplit, String> {

    private final String address;
    private final int firstPort;
    private final int batchSize;
    private final int objectSize;
    private final int nthreads;
    private final int controlPort;  // <= 0: no fault tolerance
    private final MapFunction<ByteBuffer, T> mapper;

    public RDMASource(String address, int firstPort, int batchSize, int objectSize, int nthreads, MapFunction<ByteBuffer, T> mapper) {
        this(address, firstPort, batchSize, objectSize, nthreads, -1, mapper);
    }

    public RDMASource(String address, int firstPort, int batchSize, int objectSize, int nthreads, int controlPort, MapFunction<ByteBuffer, T> mapper) {
        this.address = address;
        this.controlPort = controlPort;
        this.firstPort = firstPort;
        this.batchSize = batchSize;
        this.objectSize = objectSize;
        this.nthreads = nthreads;
        this.mapper = mapper;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SplitEnumerator<RDMASplit, String> createEnumerator(SplitEnumeratorContext<RDMASplit> context) {
        return new RDMASplitEnumerator(context, address, firstPort, controlPort);
    }

    @Override
    public SplitEnumerator<RDMASplit, String> restoreEnumerator(SplitEnumeratorContext<RDMASplit> splitEnumeratorContext, String checkpoint) {
        // Offsets live in the reader splits; the enumerator only re-drives the NIC session.
        return new RDMASplitEnumerator(splitEnumeratorContext, address, firstPort, controlPort);
    }

    @Override
    public SimpleVersionedSerializer<RDMASplit> getSplitSerializer() {
        return new RDMASplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<String> getEnumeratorCheckpointSerializer() {
        return new RDMAEnumeratorStateSerializer();
    }

    @Override
    public SourceReader<T, RDMASplit> createReader(SourceReaderContext sourceReaderContext) {
        return new RDMAReader<>(sourceReaderContext, batchSize, objectSize, nthreads, mapper);
    }
}
