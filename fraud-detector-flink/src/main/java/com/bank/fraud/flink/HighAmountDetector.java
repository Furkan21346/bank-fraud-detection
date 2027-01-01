package com.bank.fraud.flink;

import com.bank.fraud.model.FraudAlert;
import com.bank.fraud.model.TransactionEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;

public class HighAmountDetector implements FlatMapFunction<TransactionEvent, FraudAlert> {

    private final BigDecimal threshold;

    public HighAmountDetector(BigDecimal threshold) {
        this.threshold = threshold;
    }

    @Override
    public void flatMap(TransactionEvent tx, Collector<FraudAlert> out) {
        if (tx == null || tx.getAmount() == null) {
            return;
        }

        if (tx.getAmount().compareTo(threshold) > 0) {
            FraudAlert alert = new FraudAlert(
                    tx.getTransNum(),
                    tx.getCcNum(),
                    tx.getAmount(),
                    tx.getMerchant(),
                    "HIGH_AMOUNT",
                    "Transaction amount exceeded security threshold (" + threshold + "): " + tx.getAmount(),
                    tx.getEventTimeMs(),
                    System.currentTimeMillis(),
                    tx.isActualFraud()
            );
            out.collect(alert);
        }
    }
}