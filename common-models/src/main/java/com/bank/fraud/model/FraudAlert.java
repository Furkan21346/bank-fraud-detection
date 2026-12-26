package com.bank.fraud.model;

import java.math.BigDecimal;

public class FraudAlert {

    private String transNum;
    private String ccNum;
    private BigDecimal amount;
    private String merchant;
    private String ruleName;
    private String reason;
    private long eventTimeMs;
    private long detectedAtMs;
    private boolean actualFraud;

    public FraudAlert() {
    }

    public FraudAlert(
            String transNum,
            String ccNum,
            BigDecimal amount,
            String merchant,
            String ruleName,
            String reason,
            long eventTimeMs,
            long detectedAtMs,
            boolean actualFraud) {
        this.transNum = transNum;
        this.ccNum = ccNum;
        this.amount = amount;
        this.merchant = merchant;
        this.ruleName = ruleName;
        this.reason = reason;
        this.eventTimeMs = eventTimeMs;
        this.detectedAtMs = detectedAtMs;
        this.actualFraud = actualFraud;
    }

    public String getTransNum() {
        return transNum;
    }

    public void setTransNum(String transNum) {
        this.transNum = transNum;
    }

    public String getCcNum() {
        return ccNum;
    }

    public void setCcNum(String ccNum) {
        this.ccNum = ccNum;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public String getMerchant() {
        return merchant;
    }

    public void setMerchant(String merchant) {
        this.merchant = merchant;
    }

    public String getRuleName() {
        return ruleName;
    }

    public void setRuleName(String ruleName) {
        this.ruleName = ruleName;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public long getEventTimeMs() {
        return eventTimeMs;
    }

    public void setEventTimeMs(long eventTimeMs) {
        this.eventTimeMs = eventTimeMs;
    }

    public long getDetectedAtMs() {
        return detectedAtMs;
    }

    public void setDetectedAtMs(long detectedAtMs) {
        this.detectedAtMs = detectedAtMs;
    }

    public boolean isActualFraud() {
        return actualFraud;
    }

    public void setActualFraud(boolean actualFraud) {
        this.actualFraud = actualFraud;
    }

    @Override
    public String toString() {
        return "FraudAlert{" +
                "ruleName='" + ruleName + '\'' +
                ", ccNum='" + ccNum + '\'' +
                ", amount=" + amount +
                ", reason='" + reason + '\'' +
                ", actualFraud=" + actualFraud +
                '}';
    }
}