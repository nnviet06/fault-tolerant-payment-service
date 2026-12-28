package com.nnviet.payment.wallet;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.web.Web;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.node.ObjectNode;

/**
 * Wallet HTTP routes. Creating a wallet needs no Idempotency-Key: no money moves,
 * so a duplicate is just an empty wallet.
 */
@RestController
public class WalletController {

    private final WalletService service;

    public WalletController(WalletService service) {
        this.service = service;
    }

    @PostMapping("/wallets")
    ResponseEntity<String> create(HttpServletRequest request) throws Exception {
        ObjectNode body = Web.requireJsonBody(request);
        String ownerName = Json.text(body, "ownerName");
        return Web.json(201, service.create(ownerName).toJson());
    }

    @GetMapping("/wallets/{id}")
    ResponseEntity<String> get(@PathVariable String id) throws Exception {
        return Web.json(200, service.get(Web.requireUuid(id, "id")).toJson());
    }
}
