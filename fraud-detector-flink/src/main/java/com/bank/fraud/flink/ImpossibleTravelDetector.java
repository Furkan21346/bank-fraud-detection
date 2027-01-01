package com.bank.fraud.flink;

import com.bank.fraud.model.FraudAlert;
import com.bank.fraud.model.TransactionEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class ImpossibleTravelDetector extends KeyedProcessFunction<String, TransactionEvent, FraudAlert> {

    private static final double EARTH_RADIUS_KM = 6371.0;

    private final double maxDistanceKm;
    private final long maxTimeDiffMs;

    // Stores only the previous transaction for each credit card (ccNum) in keyed ValueState
    private transient ValueState<TransactionEvent> lastTransactionState;

    public ImpossibleTravelDetector(double maxDistanceKm, long maxTimeDiffMs) {
        this.maxDistanceKm = maxDistanceKm;
        this.maxTimeDiffMs = maxTimeDiffMs;
    }

    @Override
    public void open(OpenContext openContext) {
        ValueStateDescriptor<TransactionEvent> descriptor =
                new ValueStateDescriptor<>("last-transaction", TransactionEvent.class);
        this.lastTransactionState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(
            TransactionEvent tx,
            Context ctx,
            Collector<FraudAlert> out) throws Exception {

        if (tx == null) {
            return;
        }

        TransactionEvent lastTx = lastTransactionState.value();

        if (lastTx != null) {
            long timeDiffMs = Math.abs(tx.getEventTimeMs() - lastTx.getEventTimeMs());

            if (timeDiffMs <= maxTimeDiffMs) {
                double distanceKm = calculateDistanceKm(
                        lastTx.getMerchLat(), lastTx.getMerchLong(),
                        tx.getMerchLat(), tx.getMerchLong()
                );

                if (distanceKm > maxDistanceKm) {
                    long diffMinutes = timeDiffMs / 60_000;
                    String timeText = (diffMinutes < 1)
                            ? "in less than 1 minute"
                            : "within " + diffMinutes + " minute" + (diffMinutes == 1 ? "" : "s");

                    FraudAlert alert = new FraudAlert(
                            tx.getTransNum(),
                            tx.getCcNum(),
                            tx.getAmount(),
                            tx.getMerchant(),
                            "IMPOSSIBLE_TRAVEL",
                            "Transaction detected " + Math.round(distanceKm)
                                    + " km away from previous merchant (" + lastTx.getMerchant() + ") "
                                    + timeText + " (threshold: " + Math.round(maxDistanceKm) + " km)",
                            tx.getEventTimeMs(),
                            System.currentTimeMillis(),
                            tx.isActualFraud()
                    );
                    out.collect(alert);
                }
            }
        }

        // Do not overwrite a newer stored location if an out-of-order older transaction arrives
        if (lastTx == null || tx.getEventTimeMs() >= lastTx.getEventTimeMs()) {
            lastTransactionState.update(tx);
            ctx.timerService().registerEventTimeTimer(tx.getEventTimeMs() + maxTimeDiffMs);
        }
    }

    @Override
    public void onTimer(
            long timestamp,
            OnTimerContext ctx,
            Collector<FraudAlert> out) throws Exception {

        // Clear state if no newer transaction arrived within the configured time window
        TransactionEvent lastTx = lastTransactionState.value();
        if (lastTx != null && (timestamp - lastTx.getEventTimeMs()) >= maxTimeDiffMs) {
            lastTransactionState.clear();
        }
    }

    // Calculates great-circle distance in kilometers using the Haversine formula
    private double calculateDistanceKm(double lat1, double lon1, double lat2, double lon2) {
        double latDistance = Math.toRadians(lat2 - lat1);
        double lonDistance = Math.toRadians(lon2 - lon1);

        double a = Math.sin(latDistance / 2) * Math.sin(latDistance / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(lonDistance / 2) * Math.sin(lonDistance / 2);

        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return EARTH_RADIUS_KM * c;
    }
}