package com.nnviet.payment.wallet;

import com.nnviet.payment.common.web.Web;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.ext.web.Router;
import io.vertx.mutiny.ext.web.RoutingContext;

import java.util.UUID;
import java.util.concurrent.Executor;

/**
 * Wallet HTTP routes. Creating a wallet needs no Idempotency-Key: no money moves,
 * so a duplicate is just an empty wallet.
 */
public class WalletHandler {

    private final WalletService service;

    public WalletHandler(WalletService service) {
        this.service = service;
    }

    public void register(Router router, Executor requestThreads) {
        router.post("/wallets").handler(Web.blocking(requestThreads, this::create));
        router.get("/wallets/:id").handler(Web.blocking(requestThreads, this::get));
    }

    private void create(RoutingContext ctx) throws Exception {
        JsonObject body = Web.requireJsonBody(ctx);
        String ownerName = body.getString("ownerName");
        Web.respondJson(ctx, 201, service.create(ownerName).toJson());
    }

    private void get(RoutingContext ctx) throws Exception {
        UUID id = Web.requireUuid(ctx.pathParam("id"), "id");
        Web.respondJson(ctx, 200, service.get(id).toJson());
    }
}
