package shared;

public class FruitQuantity {

    public String fruit;
    public int quantity;
    public String location;
    public String supplier;
    public String batchId;
    public String timestamp;
    public String unit;
    public double weight;
    public String qualityGrade;
    public String packaging;

    public FruitQuantity() {}

    public static class Reduced {

        public String fruit;
        public int quantity;

        @Override
        public String toString() {
            return (
                "FruitQuantity.Reduced{" +
                "fruit='" +
                fruit +
                '\'' +
                ", quantity=" +
                quantity +
                '}'
            );
        }
    }
}
