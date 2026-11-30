import org.apache.flink.connector.datagen.source.GeneratorFunction;
import shared.FruitQuantity;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ThreadLocalRandom;

public class FruitQuantityGenerator implements GeneratorFunction<Long, FruitQuantity> {
    private static final String[] fruits = {
            "Apple", "Banana", "Cherry", "Date", "Elderberry", "Fig", "Grape", "Honeydew",
            "Indian Plum", "Jackfruit", "Kiwi", "Lemon", "Mango", "Nectarine", "Orange",
            "Papaya", "Quince", "Raspberry", "Strawberry", "Tangerine", "Ugli Fruit",
            "Victoria Plum", "Watermelon", "Xigua", "Yellow Passionfruit", "Zucchini"
    };
    private static final String[] locations = {"Warehouse A", "Warehouse B", "Warehouse C"};
    private static final String[] suppliers = {"Supplier X", "Supplier Y", "Supplier Z"};
    private static final String[] batchIds = {"B123", "B456", "B789"};
    private static final String[] units = {"pieces", "g", "oz", "lb"};
    private static final String[] qualityGrades = {"High", "Medium", "Low"};
    private static final String[] packaging = {"Box", "Bag"};

    private boolean isSkewed;
    private double[] weights;
    private double weightSum;

    FruitQuantityGenerator(boolean activateSkew, double zipfExponent) {
        this.isSkewed = activateSkew;
        if (activateSkew) {
            if (zipfExponent == 0) {
                throw new RuntimeException("Provide a zipf exponent");
            }
            initZipfianWeights(fruits.length, zipfExponent);
        }
    }

    // higher exponent = more skewed
    void initZipfianWeights(int length, double exponent) {
        weights = new double[length];
        weightSum = 0;

        for (int i = 0; i < length; i++) {
            weights[i] = 1.0 / Math.pow(i + 1, exponent);
            weightSum += weights[i];
        }
    }

    private int zipfianSample(ThreadLocalRandom random) {
        double random_value = random.nextDouble() * weightSum;
        double cumulative = 0;

        for (int i = 0; i < weights.length; i++) {
            cumulative += weights[i];
            if (random_value < cumulative) {
                return i;
            }
        }
        return weights.length - 1;
    }

    @Override
    public FruitQuantity map(Long aLong) throws Exception {
        final ThreadLocalRandom random = ThreadLocalRandom.current();
        FruitQuantity fruitQuantity = new FruitQuantity();
        int fruitsIndex = isSkewed ? zipfianSample(random) : random.nextInt(fruits.length);
        fruitQuantity.fruit = fruits[fruitsIndex];
        fruitQuantity.quantity = random.nextInt(1000) + 1; // range is [1, 1000]
        fruitQuantity.location = locations[random.nextInt(locations.length)];
        fruitQuantity.supplier = suppliers[random.nextInt(suppliers.length)];
        fruitQuantity.batchId = batchIds[random.nextInt(batchIds.length)];
        fruitQuantity.timestamp = DateTimeFormatter.ISO_INSTANT.format(Instant.now());
        fruitQuantity.unit = units[random.nextInt(units.length)];
        fruitQuantity.weight = random.nextDouble() * 100;
        fruitQuantity.qualityGrade = qualityGrades[random.nextInt(qualityGrades.length)];
        fruitQuantity.packaging = packaging[random.nextInt(packaging.length)];
        return fruitQuantity;
    }
}
