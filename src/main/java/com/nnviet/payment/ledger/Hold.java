package com.nnviet.payment.ledger;

import com.nnviet.payment.common.Json;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.UUID;

/**
 * One holds row. A hold reserves money without moving it, so only its commit writes a ledger entry.
 */
public record Hold(UUID id, UUID walletId, long amount, String status, Instant expiresAt) {

    public static final String ACTIVE = "ACTIVE";
    public static final String COMMITTED = "COMMITTED";
    public static final String ROLLED_BACK = "ROLLED_BACK";
    public static final String EXPIRED = "EXPIRED";

    public ObjectNode toJson() {
        return Json.object()
                .put("id", id.toString())
                .put("walletId", walletId.toString())
                .put("amount", amount)
                .put("status", status)
                .put("expiresAt", expiresAt.toString());
    }
}
