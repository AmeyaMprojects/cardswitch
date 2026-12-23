package dev.cardswitch.ledger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import static dev.cardswitch.ledger.Posting.Direction.CREDIT;
import static dev.cardswitch.ledger.Posting.Direction.DEBIT;
import static org.junit.jupiter.api.Assertions.*;

/** Runs against a real PostgreSQL: see `make test-integration`. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "INTEGRATION", matches = "1")
class LedgerServiceIT {
    @Autowired LedgerService ledger;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE ledger_entries, ledger_transactions, accounts CASCADE");
    }

    private static Posting hold(String key, String currency) {
        return new Posting(key, null, "AUTH_HOLD", currency, List.of(
                new Posting.Entry("merchant:m:receivable", DEBIT, 1999),
                new Posting.Entry("issuer:a:payable", CREDIT, 1999)));
    }

    @Test
    void concurrentDuplicatesPostOnce() throws Exception {
        try (var pool = Executors.newFixedThreadPool(8)) {
            Callable<LedgerService.PostResult> post = () -> ledger.post(hold("hold:1", "USD"));
            long created = 0;
            for (var f : pool.invokeAll(java.util.Collections.nCopies(40, post))) {
                created += f.get().duplicate() ? 0 : 1;
            }
            assertEquals(1, created);
        }
        assertEquals(1999, ledger.balance("merchant:m:receivable").orElseThrow().balanceMinor());
        assertEquals(1999, ledger.balance("issuer:a:payable").orElseThrow().balanceMinor());
    }

    @Test
    void databaseRejectsUnbalancedTransactionAtCommit() {
        ledger.post(hold("hold:1", "USD")); // creates the accounts
        UUID id = UUID.randomUUID();
        Exception e = assertThrows(Exception.class, () -> tx.executeWithoutResult(s -> {
            jdbc.update("INSERT INTO ledger_transactions (txn_id, idempotency_key, kind) VALUES (?, 'bad', 'AUTH_HOLD')", id);
            jdbc.update("INSERT INTO ledger_entries (txn_id, account_id, direction, amount_minor) VALUES (?, 'merchant:m:receivable', 'DEBIT', 5)", id);
        }));
        String cause = NestedExceptionUtils.getMostSpecificCause(e).getMessage();
        assertTrue(cause.contains("unbalanced"), cause);
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM ledger_transactions WHERE txn_id = ?", Integer.class, id));
    }

    @Test
    void currencyMismatchLeavesNothingBehind() {
        ledger.post(hold("hold:1", "USD"));
        assertThrows(LedgerService.RejectedException.class, () -> ledger.post(hold("hold:2", "EUR")));
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM ledger_transactions", Integer.class));
    }
}
