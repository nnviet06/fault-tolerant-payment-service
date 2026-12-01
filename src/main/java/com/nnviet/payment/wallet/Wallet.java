package com.nnviet.payment.wallet;

import io.vertx.core.json.JsonObject;

import java.util.UUID;

/**
 * One wallets row. balance = total owned, heldAmount = reserved by holds, available = spendable.
 * head is the chain head read with the row; null for a wallet built in code, not read from the DB.
 */
public record Wallet(UUID id, String ownerName, long balance, long heldAmount, ChainHead head) {

    /** A wallet not read from the DB (e.g. before insert): no chain head yet. */
    public Wallet(UUID id, String ownerName, long balance, long heldAmount) {
        this(id, ownerName, balance, heldAmount, null);
    }

    public long available() {
        return balance - heldAmount;
    }

    public JsonObject toJson() {
        return new JsonObject()
                .put("id", id.toString())
                .put("ownerName", ownerName)
                .put("balance", balance)
                .put("heldAmount", heldAmount)
                .put("available", available());
    }
}
