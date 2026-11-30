package be.uclouvain.flink.connector.rdma.table;

import java.util.HashSet;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.utils.DataTypeUtils;
import org.apache.flink.table.types.DataType;

public class RDMATableSourceFactory implements DynamicTableSourceFactory {

    public static final String IDENTIFIER = "rdma";

    public static final ConfigOption<String> ADDRESS = ConfigOptions
        .key("address")
        .stringType()
        .noDefaultValue();

    public static final ConfigOption<Integer> FIRST_PORT = ConfigOptions
        .key("first-port")
        .intType()
        .noDefaultValue();

    public static final ConfigOption<Integer> BATCH_SIZE = ConfigOptions
        .key("batch-size")
        .intType()
        .defaultValue(1024);

    public static final ConfigOption<Integer> OBJECT_SIZE = ConfigOptions
        .key("object-size")
        .intType()
        .defaultValue(28);

    public static final ConfigOption<Integer> NTHREADS = ConfigOptions
        .key("nthreads")
        .intType()
        .defaultValue(1);

    // Fault tolerance: port of the NIC control channel the enumerator listens on (<= 0 disables it).
    public static final ConfigOption<Integer> CONTROL_PORT = ConfigOptions
        .key("control-port")
        .intType()
        .defaultValue(-1);

    public static final ConfigOption<String> QUERY = ConfigOptions
        .key("query")
        .stringType()
        .noDefaultValue();

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();

        ReadableConfig options = helper.getOptions();
        DataType logicalPhysicalType = context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType();
        DataType producedDataType = DataTypeUtils.removeTimeAttribute(logicalPhysicalType);

        // Extract table name from the catalog table identifier
        String tableName = context.getObjectIdentifier().getObjectName();

        return new RDMATableSource(
            options.get(ADDRESS),
            options.get(FIRST_PORT),
            options.get(BATCH_SIZE),
            options.get(OBJECT_SIZE),
            options.get(NTHREADS),
            options.get(CONTROL_PORT),
            options.get(QUERY),
            tableName,
            producedDataType
        );
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(ADDRESS);
        options.add(FIRST_PORT);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(BATCH_SIZE);
        options.add(OBJECT_SIZE);
        options.add(NTHREADS);
        options.add(QUERY);
        options.add(CONTROL_PORT);
        return options;
    }
}
