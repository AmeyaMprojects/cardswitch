package dev.cardswitch.settlement;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** Runs against a real PostgreSQL: see `make test-integration`. */
@EnabledIfEnvironmentVariable(named = "INTEGRATION", matches = "1")
class SettlementIT {
    private final JdbcTemplate jdbc = new JdbcTemplate(
            new DriverManagerDataSource(System.getenv("DB_URL"), "cardswitch", "cardswitch"));
    private final BatchService batches = new BatchService(jdbc, 5);
    private final LedgerClient ledger = mock(LedgerClient.class);
    private final SettlementJob job = new SettlementJob(batches, ledger, new Reconciler(jdbc), new ObjectMapper());

    @BeforeEach
    void clean() {
        jdbc.execute("""
                TRUNCATE settlement_lines, settlement_batches, ledger_entries, ledger_transactions, accounts, charges, vault_tokens CASCADE;
                INSERT INTO vault_tokens (token, pan_hmac, pan_cipher, bin, last4) VALUES ('tok', 'x', 'x', '411111', '1111');
                INSERT INTO accounts VALUES ('r', 'ASSET', 'USD'), ('p', 'LIABILITY', 'USD')""");
        when(ledger.postSettlement(any())).thenReturn(UUID.randomUUID());
    }

    private AuthEvent charge(long amount) {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO charges (charge_id, merchant_id, token, amount_minor, currency, status) VALUES (?, 'm', 'tok', ?, 'USD', 'APPROVED')", id, amount);
        return new AuthEvent(id.toString(), "m", "issuer-a", amount, "USD", null, Instant.now());
    }

    private void hold(AuthEvent ev) {
        UUID txn = UUID.randomUUID();
        // One statement, so the balance trigger sees both entries at commit.
        jdbc.update("""
                WITH t AS (INSERT INTO ledger_transactions (txn_id, idempotency_key, charge_id, kind)
                           VALUES (?, ?, ?, 'AUTH_HOLD') RETURNING txn_id)
                INSERT INTO ledger_entries (txn_id, account_id, direction, amount_minor)
                SELECT txn_id, a, d, ? FROM t, (VALUES ('r', 'DEBIT'), ('p', 'CREDIT')) e(a, d)""",
                txn, "hold:" + ev.chargeId(), UUID.fromString(ev.chargeId()), ev.amountMinor());
    }

    private BatchService.Batch only() {
        List<BatchService.Batch> all = batches.list("m");
        assertEquals(1, all.size());
        return all.get(0);
    }

    @Test
    void redeliveredEventCountsOnce() {
        AuthEvent ev = charge(500);
        hold(ev);
        batches.add(ev);
        batches.add(ev);
        job.run(true);
        assertEquals(500, only().totalMinor());
        assertEquals("RECONCILED", only().status());
    }

    @Test
    void reversedChargeLeavesOpenBatch() {
        AuthEvent ev = charge(500);
        batches.add(ev);
        assertTrue(batches.remove(ev.chargeId()));
        job.run(true);
        assertEquals(0, only().totalMinor());
    }

    @Test
    void failedLedgerPostingIsRetriedNotReconciled() {
        AuthEvent ev = charge(500);
        hold(ev);
        batches.add(ev);
        when(ledger.postSettlement(any())).thenThrow(new RuntimeException("ledger down"));
        job.run(true);
        assertEquals("CLOSED", only().status(), "an unpaid batch must not look finished");

        reset(ledger);
        when(ledger.postSettlement(any())).thenReturn(UUID.randomUUID());
        job.run(false);
        assertEquals("RECONCILED", only().status());
        job.run(false);
        verify(ledger, times(1)).postSettlement(any());
    }

    @Test
    void mismatchClearsOnceTheLateHoldArrives() {
        AuthEvent ev = charge(500);
        batches.add(ev);
        job.run(true);
        assertEquals("MISMATCH", only().status());
        hold(ev);
        job.run(false);
        assertEquals("RECONCILED", only().status());
    }
}
