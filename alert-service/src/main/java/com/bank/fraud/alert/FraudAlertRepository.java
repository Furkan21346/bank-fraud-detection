package com.bank.fraud.alert;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

// Spring Data JPA automatically generates the implementation and SQL queries at startup
public interface FraudAlertRepository extends JpaRepository<FraudAlertEntity, Long> {

    // SELECT * FROM fraud_alerts ORDER BY detected_at_ms DESC
    List<FraudAlertEntity> findAllByOrderByDetectedAtMsDesc();

    // SELECT * FROM fraud_alerts WHERE cc_num = ? ORDER BY detected_at_ms DESC
    List<FraudAlertEntity> findByCcNumOrderByDetectedAtMsDesc(String ccNum);

    // SELECT * FROM fraud_alerts WHERE rule_name = ? ORDER BY detected_at_ms DESC
    List<FraudAlertEntity> findByRuleNameOrderByDetectedAtMsDesc(String ruleName);

    // SELECT COUNT(*) FROM fraud_alerts WHERE rule_name = ?
    long countByRuleName(String ruleName);

    // SELECT COUNT(*) FROM fraud_alerts WHERE actual_fraud = ?
    long countByActualFraud(boolean actualFraud);
}