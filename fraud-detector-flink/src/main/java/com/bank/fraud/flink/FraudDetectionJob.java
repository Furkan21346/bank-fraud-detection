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

    // Fraud detection alert rule 1 setting: Over 1000$ amount of transaction(Stateless rule)
    private static final BigDecimal HIGH_AMOUNT_THRESHOLD = new BigDecimal("1000.00");

    // Fraud detection alert rule 2 setting: more than 3 transactions in 2 minutes
    private static final int VELOCITY_MAX_TX = 3;
    private static final long VELOCITY_WINDOW_MS = Duration.ofMinutes(2).toMillis();

    public static void main(String[] args) throws Exception {

        // 1. Flink calisma ortami ve checkpoint ayari
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5000);

        // 2. Kafka Source: transactions topic'inden oku
        KafkaSource<TransactionEvent> kafkaSource = KafkaSource.<TransactionEvent>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics(INPUT_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new TransactionDeserializationSchema())
                .build();

        // 3. Event Time ve Watermark stratejisi
        WatermarkStrategy<TransactionEvent> watermarkStrategy = WatermarkStrategy
                .<TransactionEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, recordTimestamp) -> event.getEventTimeMs())
                .withIdleness(Duration.ofSeconds(10));

        // 4. Ana islem akisini olustur
        DataStream<TransactionEvent> transactions = env.fromSource(
                kafkaSource,
                watermarkStrategy,
                "Kafka Transactions Source"
        );

        // 5. Kural 1 (Stateless): Yuksek tutar kontrolu
        DataStream<FraudAlert> highAmountAlerts = transactions
                .flatMap(new HighAmountDetector(HIGH_AMOUNT_THRESHOLD))
                .name("High Amount Fraud Rule");

        // 6. Kural 2 (Stateful): Kart bazli islem hizi (Velocity) kontrolu
        DataStream<FraudAlert> velocityAlerts = transactions
                .keyBy(TransactionEvent::getCcNum)
                .process(new VelocityDetector(VELOCITY_MAX_TX, VELOCITY_WINDOW_MS))
                .name("Velocity Fraud Rule");

        // 7. Tum kurallardan cikan alarmlari tek bir akista birlestir
        DataStream<FraudAlert> fraudAlerts = highAmountAlerts.union(velocityAlerts);

        // 8. Kafka Sink: fraud-alerts topic'ine yaz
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

        // 9. Birlesmis alarmlari hem konsola yazdir hem Kafka'ya gonder
        fraudAlerts.print("FRAUD_ALERT");
        fraudAlerts.sinkTo(kafkaSink).name("Kafka Fraud Alerts Sink");

        // 10. Flink isini baslat
        env.execute("Bank Credit Card Fraud Detection Job");
    }
}