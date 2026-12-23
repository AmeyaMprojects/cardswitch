package dev.cardswitch.settlement;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Closes due batches, posts them to the ledger and reconciles them. */
@Component
public class SettlementJob {
    private static final Logger log = LoggerFactory.getLogger(SettlementJob.class);

    private final BatchService batches;
    private final LedgerClient ledger;
    private final Reconciler reconciler;
    private final ObjectMapper json;

    public SettlementJob(BatchService batches, LedgerClient ledger, Reconciler reconciler, ObjectMapper json) {
        this.batches = batches;
        this.ledger = ledger;
        this.reconciler = reconciler;
        this.json = json;
    }

    @Scheduled(fixedDelayString = "${settlement.close-check-ms}")
    public void closeDue() {
        run(false);
    }

    /**
     * Closes due batches (or all open ones if force), then settles every
     * closed batch, including any an earlier run could not finish. Returns the
     * reconciliation of each batch it settled.
     */
    public synchronized List<Reconciler.Result> run(boolean force) {
        batches.dueForClose(force).forEach(batches::close);
        List<Reconciler.Result> results = new ArrayList<>();
        for (UUID id : batches.unsettled()) {
            try {
                results.add(settle(batches.find(id).orElseThrow()));
            } catch (RuntimeException e) {
                // Still CLOSED, so the next run retries it. The ledger dedupes by batch ID.
                log.error("batch {}: not settled, will retry: {}", id, e.toString());
            }
        }
        return results;
    }

    private Reconciler.Result settle(BatchService.Batch batch) {
        if (batch.totalMinor() > 0) {
            batches.recordSettlement(batch.batchId(), ledger.postSettlement(batch));
        }
        Reconciler.Result result = reconciler.reconcile(batch.batchId());
        String status = result.clean() ? "RECONCILED" : "MISMATCH";
        try {
            batches.recordReconciliation(batch.batchId(), status, json.writeValueAsString(result));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
        log.info("batch {} merchant={} total={} {} mismatches={}",
                batch.batchId(), batch.merchantId(), batch.totalMinor(), status, result.mismatches().size());
        return result;
    }
}
