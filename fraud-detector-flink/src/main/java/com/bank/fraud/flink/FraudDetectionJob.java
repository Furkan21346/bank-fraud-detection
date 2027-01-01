package com.bank.fraud.flink;

import com.bank.fraud.model.FraudAlert;
import com.bank.fraud.model.TransactionEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class FraudDetectionJob {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String INPUT_TOPIC = "transactions";
    private static final String OUTPUT_TOPIC = "fraud-alerts";
    private static final String CONSUMER_GROUP = "fraud-detector-group";

    // Rule 1 config: single transaction above $1,000
    private static final BigDecimal HIGH_AMOUNT_THRESHOLD = new BigDecimal("1000.00");

    // Rule 2 config: more than 3 transactions within 2 minutes (alerts on the 4th)
    private static final int VELOCITY_MAX_TX = 3;
    private static final long VELOCITY_WINDOW_MS = Duration.ofMinutes(2).toMillis();

    // Rule 3 config: transactions more than 500 km apart within 30 minutes
    private static final double IMPOSSIBLE_TRAVEL_MAX_DISTANCE_KM = 500.0;
    private static final long IMPOSSIBLE_TRAVEL_MAX_TIME_MS = Duration.ofMinutes(30).toMillis();

    public static void main(String[] args) throws Exception {

        // 1. Create Flink execution environment and enable checkpointing
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5000);

        // 2. Configure Kafka Source to read from the transactions topic
        KafkaSource<TransactionEvent> kafkaSource = KafkaSource.<TransactionEvent>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics(INPUT_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new TransactionDeserializationSchema())
                .build();

        // 3. Define Event Time extraction and Watermark strategy
        WatermarkStrategy<TransactionEvent> watermarkStrategy = WatermarkStrategy
                .<TransactionEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, recordTimestamp) -> event.getEventTimeMs())
                .withIdleness(Duration.ofSeconds(10));

        // 4. Create the main transaction DataStream
        DataStream<TransactionEvent> transactions = env.fromSource(
                kafkaSource,
                watermarkStrategy,
                "Kafka Transactions Source"
        );

        // 5. Rule 1 (Stateless): high amount detection
        DataStream<FraudAlert> highAmountAlerts = transactions
                .flatMap(new HighAmountDetector(HIGH_AMOUNT_THRESHOLD))
                .name("High Amount Fraud Rule");

        // 6. Rule 2 (Stateful): card-level transaction velocity detection
        DataStream<FraudAlert> velocityAlerts = transactions
                .keyBy(TransactionEvent::getCcNum)
                .process(new VelocityDetector(VELOCITY_MAX_TX, VELOCITY_WINDOW_MS))
                .name("Velocity Fraud Rule");

        // 7. Rule 3 (Stateful): card-level impossible travel detection
        DataStream<FraudAlert> impossibleTravelAlerts = transactions
                .keyBy(TransactionEvent::getCcNum)
                .process(new ImpossibleTravelDetector(
                        IMPOSSIBLE_TRAVEL_MAX_DISTANCE_KM,
                        IMPOSSIBLE_TRAVEL_MAX_TIME_MS))
                .name("Impossible Travel Fraud Rule");

        // 8. Merge alerts from all rules into a single output stream
        DataStream<FraudAlert> fraudAlerts = highAmountAlerts.union(
                velocityAlerts,
                impossibleTravelAlerts
        );

        // 9. Configure Kafka Sink to publish alerts to the fraud-alerts topic
        KafkaSink<FraudAlert> kafkaSink = KafkaSink.<FraudAlert>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<FraudAlert>builder()
                                .setTopic(OUTPUT_TOPIC)
                                .setKeySerializationSchema(alert ->
                                        alert.getCcNum() == null
                                                ? null
                                                : alert.getCcNum().getBytes(StandardCharsets.UTF_8))
                                .setValueSerializationSchema(new FraudAlertSerializationSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        // 10. Print alerts to stdout and write them to Kafka
        fraudAlerts.print("FRAUD_ALERT");
        fraudAlerts.sinkTo(kafkaSink).name("Kafka Fraud Alerts Sink");

        // 11. Trigger Flink job execution
        env.execute("Bank Credit Card Fraud Detection Job");
    }
}