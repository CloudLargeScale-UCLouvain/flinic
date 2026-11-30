public class HashCodeTest {
    private static final String[] fruits = {
            "Apple", "Banana", "Cherry", "Date", "Elderberry", "Fig", "Grape", "Honeydew",
            "Indian Plum", "Jackfruit", "Kiwi", "Lemon", "Mango", "Nectarine", "Orange",
            "Papaya", "Quince", "Raspberry", "Strawberry", "Tangerine", "Ugli Fruit",
            "Victoria Plum", "Watermelon", "Xigua", "Yellow Passionfruit", "Zucchini"
    };

    public static int bitMix(int in) {
        in ^= in >>> 16;
        in *= 0x85ebca6b;
        in ^= in >>> 13;
        in *= 0xc2b2ae35;
        in ^= in >>> 16;
        return in;
    }
    public static int murmurHash(int code) {
        code *= 0xcc9e2d51;
        code = Integer.rotateLeft(code, 15);
        code *= 0x1b873593;

        code = Integer.rotateLeft(code, 13);
        code = code * 5 + 0xe6546b64;

        code ^= 4;
        code = bitMix(code);

        if (code >= 0) {
            return code;
        } else if (code != Integer.MIN_VALUE) {
            return -code;
        } else {
            return 0;
        }
    }
    public static int computeKeyGroupForKeyHash(int keyHash, int maxParallelism) {
        return murmurHash(keyHash) % maxParallelism;
    }

    public static void main(String[] args) {
        int parallelism = Integer.parseInt(args[0]);
        int maxParallelism = Integer.parseInt(args[1]);
        for (String fruit : fruits) {
            int hashcode = fruit.hashCode();
            System.out.println(String.format("Hash of %s is 0x%x", fruit, hashcode));
            System.out.println(String.format("KG of %s is %d", fruit, computeKeyGroupForKeyHash(hashcode, maxParallelism) * parallelism / maxParallelism));
        }
    }
}
