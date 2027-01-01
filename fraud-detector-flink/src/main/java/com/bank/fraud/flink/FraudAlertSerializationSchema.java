package com.bank.fraud.flink;

import com.bank.fraud.model.FraudAlert;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;

public class FraudAlertSerializationSchema implements SerializationSchema<FraudAlert> {
    //In java when a transient keyword used , that means the object will not serialize
    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public byte[] serialize(FraudAlert alert) {
        if (alert == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsBytes(alert);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize FraudAlert to JSON: " + alert, e);
        }
    }
}