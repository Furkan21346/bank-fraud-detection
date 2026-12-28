package com.bank.fraud.producer;

import com.bank.fraud.model.TransactionEvent;
import jakarta.annotation.PreDestroy;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class CsvReplayService {

    private static final Logger log = LoggerFactory.getLogger(CsvReplayService.class);
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final KafkaTemplate<String, TransactionEvent> kafkaTemplate;
    private final ExecutorService executorService = Executors.newSingleThreadExecutor();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong sentCount = new AtomicLong(0);

    @Value("${app.kafka.topic}")
    private String topicName;

    @Value("${app.replay.csv-path}")
    private String csvPath;

    @Value("${app.replay.default-delay-ms}")
    private long defaultDelayMs;

    @Value("${app.replay.default-limit}")
    private int defaultLimit;

    public CsvReplayService(KafkaTemplate<String, TransactionEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public boolean startReplay(Long customDelayMs, Integer customLimit) {
        if (!running.compareAndSet(false, true)) {
            return false; // If already a running stream dont start new one
        }

        long delayMs = (customDelayMs != null && customDelayMs >= 0) ? customDelayMs : defaultDelayMs;
        int limit = (customLimit != null && customLimit > 0) ? customLimit : defaultLimit;
        sentCount.set(0);

        executorService.submit(() -> streamCsvToKafka(delayMs, limit));
        return true;
    }

    public boolean stopReplay() {
        return running.compareAndSet(true, false);
    }

    public boolean isRunning() {
        return running.get();
    }

    public long getSentCount() {
        return sentCount.get();
    }

    private void streamCsvToKafka(long delayMs, int limit) {
        log.info("Sparkov CSV  Stream is starting: file={}, delayMs={}, limit={}", csvPath, delayMs, limit);

        CSVFormat csvFormat = CSVFormat.DEFAULT.builder()
                .setHeader()
                .setSkipHeaderRecord(true)
                .setAllowMissingColumnNames(true)
                .setTrim(true)
                .build();

        ClassPathResource resource = new ClassPathResource(csvPath);

        try (Reader reader = new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8);
             CSVParser csvParser = new CSVParser(reader, csvFormat)) {

            for (CSVRecord record : csvParser) {
                if (!running.get() || sentCount.get() >= limit) {
                    break;
                }

                TransactionEvent event = mapRecordToEvent(record);

                //  We are giving ccNum(Credit Card Number) as a message key so that same card goes to same partition
                kafkaTemplate.send(topicName, event.getCcNum(), event);

                long current = sentCount.incrementAndGet();
                if (current % 100 == 0) {
                    log.info("{} transaction sent to the Kafka. Last Transaction: Card={}, Amount={}",
                            current, event.getCcNum(), event.getAmount());
                }

                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Stream thread has been stopped.");
        } catch (Exception e) {
            log.error("AN ERROR OCCURRED During the Csv Read or Kafka transmission", e);
        } finally {
            running.set(false);
            log.info("Stream Completed/Stop. Total Sent Transaction: {}", sentCount.get());
        }
    }

    private TransactionEvent mapRecordToEvent(CSVRecord record) {
        String dateText = record.get("trans_date_trans_time");
        long eventTimeMs = LocalDateTime.parse(dateText, DATE_FORMATTER)
                .toInstant(ZoneOffset.UTC)
                .toEpochMilli();

        return new TransactionEvent(
                record.get("trans_num"),
                record.get("cc_num"),
                eventTimeMs,
                record.get("merchant"),
                record.get("category"),
                new BigDecimal(record.get("amt")),
                Double.parseDouble(record.get("merch_lat")),
                Double.parseDouble(record.get("merch_long")),
                "1".equals(record.get("is_fraud"))
        );
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        executorService.shutdownNow();
    }
}