package dev.cardswitch.settlement;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class LedgerClientTest {
    @Test
    void readsTheLedgersTransactionId() throws Exception {
        UUID txn = UUID.randomUUID();
        AtomicReference<String> sent = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/v1/postings", ex -> {
            sent.set(new String(ex.getRequestBody().readAllBytes()));
            byte[] body = ("{\"txn_id\":\"" + txn + "\",\"duplicate\":false}").getBytes();
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(201, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
        try {
            var batch = new BatchService.Batch(UUID.randomUUID(), "m", "USD", Instant.now(), Instant.now(), "CLOSED", 500);
            var client = new LedgerClient("http://localhost:" + server.getAddress().getPort());
            assertEquals(txn, client.postSettlement(batch));
            assertTrue(sent.get().contains("\"idempotency_key\":\"settle:" + batch.batchId() + "\""), sent.get());
        } finally {
            server.stop(0);
        }
    }
}
