package com.bank.fraud.flink;

import com.bank.fraud.model.FraudAlert;
import com.bank.fraud.model.TransactionEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;

public class VelocityDetector extends KeyedProcessFunction<String, TransactionEvent, FraudAlert> {

    private final int maxTransactions;
    private final long windowSizeMs;

    // Keyed state holding recent transaction timestamps separately for each credit card (ccNum)
    private transient ListState<Long> recentTimestampsState;

    public VelocityDetector(int maxTransactions, long windowSizeMs) {
        this.maxTransactions = maxTransactions;
        this.windowSizeMs = windowSizeMs;
    }

    @Override
    public void open(OpenContext openContext) {
        ListStateDescriptor<Long> descriptor =
                new ListStateDescriptor<>("recent-tx-timestamps", Long.class);
        this.recentTimestampsState = getRuntimeContext().getListState(descriptor);
    }

    @Override
    public void processElement(
            TransactionEvent tx,
            Context ctx,
            Collector<FraudAlert> out) throws Exception {

        if (tx == null) {
            return;
        }

        long currentEventTime = tx.getEventTimeMs();
        long windowStart = currentEventTime - windowSizeMs;

        // 1. Read stored timestamps for this card and keep only those within the active window
        List<Long> activeTimestamps = new ArrayList<>();
        Iterable<Long> storedTimestamps = recentTimestampsState.get();
        if (storedTimestamps != null) {
            for (Long ts : storedTimestamps) {
                if (ts >= windowStart) {
                    activeTimestamps.add(ts);
                }
            }
        }

        // 2. Append the incoming transaction timestamp and update state
        activeTimestamps.add(currentEventTime);
        recentTimestampsState.update(activeTimestamps);

        // 3. Register an event-time timer to clean up state if the card goes inactive
        ctx.timerService().registerEventTimeTimer(currentEventTime + windowSizeMs);

        // 4. Emit an alert if the transaction count within the window exceeds the threshold
        if (activeTimestamps.size() > maxTransactions) {
            long windowMinutes = Math.max(1, windowSizeMs / 60_000);
            FraudAlert alert = new FraudAlert(
                    tx.getTransNum(),
                    tx.getCcNum(),
                    tx.getAmount(),
                    tx.getMerchant(),
                    "VELOCITY",
                    "Card performed " + activeTimestamps.size() + " transactions within the last "
                            + windowMinutes + " minute(s) (threshold: " + maxTransactions + ")",
                    currentEventTime,
                    System.currentTimeMillis(),
                    tx.isActualFraud()
            );
            out.collect(alert);
        }
    }

    @Override
    public void onTimer(
            long timestamp,
            OnTimerContext ctx,
            Collector<FraudAlert> out) throws Exception {

        long cutoff = timestamp - windowSizeMs;
        List<Long> remaining = new ArrayList<>();
        Iterable<Long> storedTimestamps = recentTimestampsState.get();

        if (storedTimestamps != null) {
            for (Long ts : storedTimestamps) {
                if (ts > cutoff) {
                    remaining.add(ts);
                }
            }
        }

        // Clear state completely if no active transactions remain in the window
        if (remaining.isEmpty()) {
            recentTimestampsState.clear();
        } else {
            recentTimestampsState.update(remaining);
        }
    }
}