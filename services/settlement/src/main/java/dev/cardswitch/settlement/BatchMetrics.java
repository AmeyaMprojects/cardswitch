package dev.cardswitch.settlement;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Batch counts by status. CLOSED or MISMATCH staying above zero needs a human. */
@Component
public class BatchMetrics {
    public BatchMetrics(JdbcTemplate jdbc, MeterRegistry registry) {
        for (String status : new String[]{"OPEN", "CLOSED", "RECONCILED", "MISMATCH"}) {
            Gauge.builder("cardswitch.settlement.batches", () -> jdbc.queryForObject(
                            "SELECT count(*) FROM settlement_batches WHERE status = ?", Long.class, status))
                    .tag("status", status).register(registry);
        }
    }
}
