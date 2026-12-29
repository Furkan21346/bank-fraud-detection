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
    private static final BigDecimal HIGH_AMOUNT_THRESHOLD = new BigDecimal("1000.00");

    public static void main(String[] args) throws Exception {

        // 1. Flink calisma ortamini olustur
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5000); // Her 5 saniyede bir durum kaydi al ve offsetleri Kafka'ya bildir

        // 2. Kafka kaynagini (Source) tanimla: transactions topic'inden oku
        KafkaSource<TransactionEvent> kafkaSource = KafkaSource.<TransactionEvent>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics(INPUT_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new TransactionDeserializationSchema())
                .build();

        // 3. Event Time ve Watermark stratejisini tanimla
        WatermarkStrategy<TransactionEvent> watermarkStrategy = WatermarkStrategy
                .<TransactionEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, recordTimestamp) -> event.getEventTimeMs())
                .withIdleness(Duration.ofSeconds(10));

        // 4. Kaynagi akisa (DataStream) cevir
        DataStream<TransactionEvent> transactions = env.fromSource(
                kafkaSource,
                watermarkStrategy,
                "Kafka Transactions Source"
        );

        // 5. Ilk kurali uygula (Transformation): Yuksek tutarli islemleri yakala
        DataStream<FraudAlert> fraudAlerts = transactions
                .flatMap(new HighAmountDetector(HIGH_AMOUNT_THRESHOLD))
                .name("High Amount Fraud Rule");

        // 6. Kafka cikisini (Sink) tanimla: fraud-alerts topic'ine yaz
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

        // 7. Alarmlari hem terminale yazdir hem Kafka'ya gonder
        fraudAlerts.print("FRAUD_ALERT");
        fraudAlerts.sinkTo(kafkaSink).name("Kafka Fraud Alerts Sink");

        // 8. Akis planini (Execution Graph) gercekten baslat
        env.execute("Bank Credit Card Fraud Detection Job");
    }
}