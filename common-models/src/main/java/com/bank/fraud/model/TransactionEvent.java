package com.bank.fraud.model;
import java.math.BigDecimal;
//Used POJO instead of RECORD to benefit from Flink's own serializer 
public class TransactionEvent {

    private String transNum;
    private String ccNum;
    private long eventTimeMs;
    private String merchant;
    private String category;
    private BigDecimal amount;
    private double merchLat;
    private double merchLong;
    private boolean actualFraud;

   // Required no-args constructor for Flink PojoSerializer and Jackson deserialization
    public TransactionEvent() {
    }

    public TransactionEvent(
            String transNum,
            String ccNum,    //ccNum is string because we wont do any math operation on it
            long eventTimeMs,
            String merchant,
            String category,
            BigDecimal amount,
            double merchLat,
            double merchLong,
            boolean actualFraud) {
        this.transNum = transNum;
        this.ccNum = ccNum;
        this.eventTimeMs = eventTimeMs;
        this.merchant = merchant;
        this.category = category;
        this.amount = amount;
        this.merchLat = merchLat;
        this.merchLong = merchLong;
        this.actualFraud = actualFraud; // Only for Conformation Purpose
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

    public long getEventTimeMs() {
        return eventTimeMs;
    }

    public void setEventTimeMs(long eventTimeMs) {
        this.eventTimeMs = eventTimeMs;
    }

    public String getMerchant() {
        return merchant;
    }

    public void setMerchant(String merchant) {
        this.merchant = merchant;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public double getMerchLat() {
        return merchLat;
    }

    public void setMerchLat(double merchLat) {
        this.merchLat = merchLat;
    }

    public double getMerchLong() {
        return merchLong;
    }

    public void setMerchLong(double merchLong) {
        this.merchLong = merchLong;
    }

    public boolean isActualFraud() {
        return actualFraud;
    }

    public void setActualFraud(boolean actualFraud) {
        this.actualFraud = actualFraud;
    }

    @Override
    public String toString() {
        return "TransactionEvent{" +
                "transNum='" + transNum + '\'' +
                ", ccNum='" + ccNum + '\'' +
                ", eventTimeMs=" + eventTimeMs +
                ", merchant='" + merchant + '\'' +
                ", amount=" + amount +
                ", actualFraud=" + actualFraud +
                '}';
    }
}