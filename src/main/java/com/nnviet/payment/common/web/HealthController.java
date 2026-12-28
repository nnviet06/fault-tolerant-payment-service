package com.nnviet.payment.common.web;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.idempotency.IdempotencyCache;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** DB down returns 503; Redis down is reported but still 200, since it is only a cache. */
@RestController
public class HealthController {

    private final Tx tx;
    private final IdempotencyCache cache;

    public HealthController(Tx tx, IdempotencyCache cache) {
        this.tx = tx;
        this.cache = cache;
    }

    @GetMapping("/health")
    ResponseEntity<String> health() {
        try {
            tx.inTx(conn -> {
                try (var stmt = conn.createStatement()) {
                    return stmt.execute("SELECT 1");
                }
            });
        } catch (Exception e) {
            return Web.json(503, Json.object().put("status", "DOWN").put("db", "DOWN"));
        }
        return Web.json(200, Json.object()
                .put("status", "UP").put("db", "UP").put("redis", cache.isUp() ? "UP" : "DOWN"));
    }
}
