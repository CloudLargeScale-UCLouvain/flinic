package be.uclouvain.flink.connector.rdma.table;

import java.nio.ByteBuffer;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import be.uclouvain.flink.connector.rdma.mapper.QueryMapperProvider;

public class RDMARowDataMapper implements MapFunction<ByteBuffer, RowData> {

    private final MapFunction<ByteBuffer, RowData> queryMapper;

    public RDMARowDataMapper(String query, String tableName, RowType rowType) {
        if (query == null || query.isEmpty()) {
            throw new IllegalArgumentException("QUERY parameter is required for RDMA deserialization");
        }
        this.queryMapper = QueryMapperProvider.getMapperForQuery(query, tableName);
    }

    @Override
    public RowData map(ByteBuffer value) throws Exception {
        return queryMapper.map(value);
    }
}
