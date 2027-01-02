package com.bank.fraud.alert;

import com.bank.fraud.model.FraudAlert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// Listens to the Kafka fraud-alerts topic and persists each incoming alert to PostgreSQL
@Service
public class AlertConsumerService {

    private static final Logger log = LoggerFactory.getLogger(AlertConsumerService.class);

    private final FraudAlertRepository alertRepository;

    // Constructor injection: Spring automatically provides the FraudAlertRepository instance
    public AlertConsumerService(FraudAlertRepository alertRepository) {
        this.alertRepository = alertRepository;
    }

    // Automatically invoked by Spring Kafka whenever a new FraudAlert arrives on the topic
    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeAlert(FraudAlert alert) {
        if (alert == null) {
            log.warn("Received null FraudAlert message from Kafka, skipping.");
            return;
        }

        // Convert the Kafka message DTO (FraudAlert) into a database entity (FraudAlertEntity)
        FraudAlertEntity entity = new FraudAlertEntity(
                alert.getTransNum(),
                alert.getCcNum(),
                alert.getAmount(),
                alert.getMerchant(),
                alert.getRuleName(),
                alert.getReason(),
                alert.getEventTimeMs(),
                alert.getDetectedAtMs(),
                alert.isActualFraud()
        );

        // Save the entity to PostgreSQL; the returned object includes the auto-generated ID
        FraudAlertEntity saved = alertRepository.save(entity);

        log.info("Saved fraud alert to PostgreSQL: id={}, rule={}, card={}, amount={}, actualFraud={}",
                saved.getId(),
                saved.getRuleName(),
                saved.getCcNum(),
                saved.getAmount(),
                saved.isActualFraud());
    }
}