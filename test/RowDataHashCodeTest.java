import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;

// Test vectors for rowdata_long_hashcode and rowdata_long_string_hashcode (src/kafka_hashcode.cpp), computed by Flink's own classes
public class RowDataHashCodeTest {

    static long[] keys() {
        long[] extremes = {
            Long.MIN_VALUE, Long.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE,
            1L << 32, -(1L << 32), (1L << 32) + 1, 1000000007L, 123456789012345L
        };
        long[] keys = new long[1100 + extremes.length];
        for (int i = 0; i < 1100; i++) {
            keys[i] = i - 100;
        }
        System.arraycopy(extremes, 0, keys, 1100, extremes.length);
        return keys;
    }

    static final String[] FIRST_NAMES =
        "Peter,Paul,Luke,John,Saul,Vicky,Kate,Julie,Sarah,Deiter,Walter".split(",");
    static final String[] LAST_NAMES =
        "Shultz,Abrams,Spencer,White,Bartels,Walton,Smith,Jones,Noris".split(",");

    // Must be the same strings, in the same order, as names() in rowdata_hashcode_test.c
    static String[] names() {
        String[] edge = {
            "", "a", "abcdef", "abcdefg", "abcdefgh", "abcdefghi",
            "abcdefghijklmno", "abcdefghijklmnop", "abcdefghijklmnopq",
            "Zo\u00eb", "\u00c5ngstr\u00f6m \u00dc"  // non-ASCII: inline (4 bytes) and var-length (13 bytes)
        };
        String[] names = new String[FIRST_NAMES.length * LAST_NAMES.length + edge.length];
        int n = 0;
        for (String f : FIRST_NAMES) {
            for (String l : LAST_NAMES) {
                names[n++] = f + " " + l;  // Beam PersonGenerator.nextPersonName
            }
        }
        System.arraycopy(edge, 0, names, n, edge.length);
        return names;
    }

    static final long[] STRING_KEY_IDS = {0L, 1L, -1L, 1000L, Long.MIN_VALUE, 123456789012345L};

    public static void main(String[] args) {
        int parallelism = Integer.parseInt(args[0]);
        int maxParallelism = Integer.parseInt(args[1]);

        BinaryRowData row = new BinaryRowData(1);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        int legacyMismatches = 0;
        long[] keys = keys();
        for (long key : keys) {
            writer.reset();
            writer.writeLong(0, key);
            writer.complete();

            int hashcode = row.hashCode();
            int kg = KeyGroupRangeAssignment.assignToKeyGroup(row, maxParallelism);
            int op = KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(maxParallelism, parallelism, kg);
            System.out.println(String.format("Key %d rowhash 0x%x kg %d op %d", key, hashcode, kg, op));

            // Long.hashCode, for comparison
            if (KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism) != kg) {
                legacyMismatches++;
            }
        }
        System.err.println(String.format(
            "Long.hashCode-based key group differs from the SQL key group for %d/%d keys",
            legacyMismatches, keys.length));

        // (BIGINT, VARCHAR) key rows, as built for q8's GROUP BY id, name
        BinaryRowData row2 = new BinaryRowData(2);
        BinaryRowWriter writer2 = new BinaryRowWriter(row2);
        String[] names = names();
        for (long id : STRING_KEY_IDS) {
            for (int i = 0; i < names.length; i++) {
                writer2.reset();
                writer2.writeLong(0, id);
                writer2.writeString(1, StringData.fromString(names[i]));
                writer2.complete();

                int hashcode = row2.hashCode();
                int kg = KeyGroupRangeAssignment.assignToKeyGroup(row2, maxParallelism);
                int op = KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(maxParallelism, parallelism, kg);
                System.out.println(String.format("Key2 %d name#%d rowhash 0x%x kg %d op %d", id, i, hashcode, kg, op));
            }
        }
    }
}
