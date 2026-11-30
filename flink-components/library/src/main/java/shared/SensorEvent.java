package shared;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;


// POJO for the full message
public class SensorEvent implements Serializable {

    // POJO for the inner "message" field
    public static class SensorMessage implements Serializable {
        public double temperature;
        public double pressure;
        public double vibration;

        public SensorMessage() {
        }

        public SensorMessage(double temperature, double pressure, double vibration) {
            this.temperature = temperature;
            this.pressure = pressure;
            this.vibration = vibration;
        }

        @Override
        public String toString() {
            return "SensorMessage{" +
                    "temperature=" + temperature +
                    ", pressure=" + pressure +
                    ", vibration=" + vibration +
                    '}';
        }
    }

    @JsonProperty("message_id")
    public String messageId;

    @JsonProperty("sensor_id")
    public int sensorId;

    public SensorMessage message;

    public String timestamp;

    public SensorEvent() {
    }

    public SensorEvent(String messageId, int sensorId, SensorMessage message, String timestamp) {
        this.messageId = messageId;
        this.sensorId = sensorId;
        this.message = message;
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "SensorEvent{" +
                "messageId='" + messageId + '\'' +
                ", sensorId=" + sensorId +
                ", message=" + message +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
