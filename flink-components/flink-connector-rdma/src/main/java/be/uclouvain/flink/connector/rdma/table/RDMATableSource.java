package be.uclouvain.flink.connector.rdma.table;

import java.util.Objects;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import be.uclouvain.flink.connector.rdma.source.RDMASplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RDMATableSource implements ScanTableSource, SupportsWatermarkPushDown {

    private static final Logger LOG = LoggerFactory.getLogger(RDMATableSource.class);

    private final String address;
    private final int firstPort;
    private final int batchSize;
    private final int objectSize;
    private final int nthreads;
    private final int controlPort;
    private final String query;
    private final String tableName;
    private final DataType producedDataType;
    // Pushed down by the planner when the table declares a WATERMARK (event-time windows)
    private WatermarkStrategy<RowData> watermarkStrategy;

    public RDMATableSource(
        String address,
        int firstPort,
        int batchSize,
        int objectSize,
        int nthreads,
        int controlPort,
        String query,
        String tableName,
        DataType producedDataType
    ) {
        this.address = address;
        this.controlPort = controlPort;
        this.firstPort = firstPort;
        this.batchSize = batchSize;
        this.objectSize = objectSize;
        this.nthreads = nthreads;
        this.query = query;
        this.tableName = tableName;
        this.producedDataType = producedDataType;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
        RowType rowType = (RowType) producedDataType.getLogicalType();
        LOG.info("RDMA source row type (table={}, query={}): {}", tableName, query, rowType);
        System.out.println("RDMA source row type (table=" + tableName + ", query=" + query + "): " + rowType);
        Source<RowData, RDMASplit, String> source = new RDMARowDataSource(
            address,
            firstPort,
            batchSize,
            objectSize,
            nthreads,
            controlPort,
            query,
            tableName,
            rowType
        );
        // fromSource with the pushed-down strategy: SourceProvider would always use noWatermarks()
        WatermarkStrategy<RowData> strategy = watermarkStrategy != null ? watermarkStrategy : WatermarkStrategy.noWatermarks();
        TypeInformation<RowData> typeInfo = runtimeProviderContext.<RowData>createTypeInformation(producedDataType);
        return new DataStreamScanProvider() {
            @Override
            public DataStream<RowData> produceDataStream(ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
                return execEnv.fromSource(source, strategy, "RDMASource-" + tableName, typeInfo);
            }

            @Override
            public boolean isBounded() {
                return false;
            }
        };
    }

    @Override
    public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {
        this.watermarkStrategy = watermarkStrategy;
    }

    @Override
    public DynamicTableSource copy() {
        RDMATableSource copy = new RDMATableSource(address, firstPort, batchSize, objectSize, nthreads, controlPort, query, tableName, producedDataType);
        copy.watermarkStrategy = watermarkStrategy;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "RDMA Table Source";
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof RDMATableSource)) {
            return false;
        }
        RDMATableSource that = (RDMATableSource) obj;
        return firstPort == that.firstPort
            && batchSize == that.batchSize
            && objectSize == that.objectSize
            && nthreads == that.nthreads
            && controlPort == that.controlPort
            && Objects.equals(address, that.address)
            && Objects.equals(query, that.query)
            && Objects.equals(tableName, that.tableName)
            && Objects.equals(producedDataType, that.producedDataType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(address, firstPort, batchSize, objectSize, nthreads, controlPort, query, tableName, producedDataType);
    }
}
