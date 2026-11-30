package be.uclouvain.flink.connector.rdma.mapper;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.RowData;

import java.nio.ByteBuffer;

/** Picks the protobuf-to-RowData mapper for a query and topic. */
public class QueryMapperProvider {

    public static MapFunction<ByteBuffer, RowData> getMapperForQuery(String queryName, String topic) {
        switch (queryName.toLowerCase()) {
            case "q1":
                return new Q1BidMapper();
            case "q2":
                return new Q2BidMapper();
            case "q3":
                // Q3 has auction and person sources; select by topic
                if ("auction".equalsIgnoreCase(topic)) {
                    return new Q3AuctionMapper();
                } else if ("person".equalsIgnoreCase(topic)) {
                    return new Q3PersonMapper();
                }
                throw new IllegalArgumentException("Unknown topic '" + topic + "' for query q3");
            case "q5":
                return new Q5BidMapper();
            case "q8":
                // Q8 has auction and person sources; select by topic
                if ("auction".equalsIgnoreCase(topic)) {
                    return new Q8AuctionMapper();
                } else if ("person".equalsIgnoreCase(topic)) {
                    return new Q8PersonMapper();
                }
                throw new IllegalArgumentException("Unknown topic '" + topic + "' for query q8");
            case "q11":
                return new Q11BidMapper();
            default:
                throw new IllegalArgumentException("Unknown query: " + queryName);
        }
    }

    public static MapFunction<ByteBuffer, RowData> getMapperForQuery(String queryName) {
        return getMapperForQuery(queryName, null);
    }
}
