package be.uclouvain.flink.connector.rdma.table;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import be.uclouvain.flink.connector.rdma.source.RDMAReader;
import be.uclouvain.flink.connector.rdma.source.RDMASplit;
import be.uclouvain.flink.connector.rdma.source.RDMASplitEnumerator;
import be.uclouvain.flink.connector.rdma.source.RDMASplitSerializer;
import be.uclouvain.flink.connector.rdma.source.RDMAEnumeratorStateSerializer;

public class RDMARowDataSource implements Source<RowData, RDMASplit, String> {

    private final String address;
    private final int firstPort;
    private final int batchSize;
    private final int objectSize;
    private final int nthreads;
    private final int controlPort;  // <= 0: no fault tolerance
    private final String query;
    private final String tableName;
    private final RowType rowType;

    public RDMARowDataSource(
        String address,
        int firstPort,
        int batchSize,
        int objectSize,
        int nthreads,
        int controlPort,
        String query,
        String tableName,
        RowType rowType
    ) {
        this.address = address;
        this.controlPort = controlPort;
        this.firstPort = firstPort;
        this.batchSize = batchSize;
        this.objectSize = objectSize;
        this.nthreads = nthreads;
        this.query = query;
        this.tableName = tableName;
        this.rowType = rowType;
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
    public SplitEnumerator<RDMASplit, String> restoreEnumerator(
        SplitEnumeratorContext<RDMASplit> splitEnumeratorContext,
        String checkpoint
    ) {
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
    public SourceReader<RowData, RDMASplit> createReader(SourceReaderContext sourceReaderContext) {
        return new RDMAReader<>(
            sourceReaderContext,
            batchSize,
            objectSize,
            nthreads,
            new RDMARowDataMapper(query, tableName, rowType)
        );
    }
}
