import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import java.util.Properties;

@Slf4j
public class MqttToKafkaBridge {
    private static final String MQTT_BROKER = System.getenv().getOrDefault("MQTT_BROKER", "tcp://localhost:1883");
    private static final String MQTT_TOPIC = System.getenv().getOrDefault("MQTT_TOPIC", "weightshelf");
    private static final String KAFKA_BOOTSTRAP_SERVERS = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String KAFKA_TOPIC = System.getenv().getOrDefault("KAFKA_TOPIC", "weightshelf");

    public static void main(String[] args) {
        // 1. Configure Kafka Producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Improved Reliability: ensure the message actually reaches the broker
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        KafkaProducer<String, String> kafkaProducer = new KafkaProducer<>(props);

        try {
            // 2. Configure MQTT Client
            MqttClient mqttClient = new MqttClient(MQTT_BROKER, "JavaBridgeClient", new MemoryPersistence());
            MqttConnectOptions connOpts = new MqttConnectOptions();
            connOpts.setCleanSession(true);
            connOpts.setAutomaticReconnect(true); // Improvement: auto-reconnect

            mqttClient.setCallback(new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    log.info("MQTT Connection lost: " + cause.getMessage());
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String payload = new String(message.getPayload());
                    log.info("Received MQTT: " + payload);

                    // 3. Forward to Kafka
                    ProducerRecord<String, String> record = new ProducerRecord<>(KAFKA_TOPIC, payload);
                    kafkaProducer.send(record, (metadata, exception) -> {
                        if (exception == null) {
                            log.info("KAFKA: Published to " + metadata.topic() + " at offset " + metadata.offset());
                        } else {
                            exception.printStackTrace();
                        }
                    });
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {}
            });

            log.info("Connecting to MQTT broker...");
            mqttClient.connect(connOpts);

            if (mqttClient.isConnected()) {
                log.info("Successfully connected to MQTT Broker at: " + MQTT_BROKER);
            } else {
                log.error("Failed to connect to MQTT Broker!");
            }

            mqttClient.subscribe(MQTT_TOPIC);
            log.info("Bridge is active. Press Ctrl+C to stop.");

            // Keep the application running
            Thread.currentThread().join();

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            kafkaProducer.close();
        }
    }
}