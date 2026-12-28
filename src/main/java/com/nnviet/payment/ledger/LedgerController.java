package com.nnviet.payment.ledger;

import com.nnviet.payment.common.Hashes;
import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.Money;
import com.nnviet.payment.common.db.Tx;
import com.nnviet.payment.common.errors.ValidationException;
import com.nnviet.payment.common.idempotency.IdempotencyService;
import com.nnviet.payment.common.web.Web;
import com.nnviet.payment.ledger.workflow.CommitHoldWorkflow;
import com.nnviet.payment.ledger.workflow.DepositWorkflow;
import com.nnviet.payment.ledger.workflow.HoldWorkflow;
import com.nnviet.payment.ledger.workflow.RollbackHoldWorkflow;
import com.nnviet.payment.ledger.workflow.TransferWorkflow;
import com.nnviet.payment.ledger.workflow.WithdrawWorkflow;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.UUID;

/**
 * Ledger HTTP routes. Every money movement enters here, needs an Idempotency-Key and is one
 * transaction. Request hashes use parsed values, so reordered JSON keys still replay.
 */
@RestController
public class LedgerController {

    private final Tx tx;
    private final IdempotencyService idempotency;
    private final LedgerRepository ledger;
    private final DepositWorkflow deposit;
    private final WithdrawWorkflow withdraw;
    private final TransferWorkflow transfer;
    private final HoldWorkflow hold;
    private final CommitHoldWorkflow commitHold;
    private final RollbackHoldWorkflow rollbackHold;

    public LedgerController(Tx tx, IdempotencyService idempotency, LedgerRepository ledger,
                            DepositWorkflow deposit, WithdrawWorkflow withdraw,
                            TransferWorkflow transfer, HoldWorkflow hold,
                            CommitHoldWorkflow commitHold, RollbackHoldWorkflow rollbackHold) {
        this.tx = tx;
        this.idempotency = idempotency;
        this.ledger = ledger;
        this.deposit = deposit;
        this.withdraw = withdraw;
        this.transfer = transfer;
        this.hold = hold;
        this.commitHold = commitHold;
        this.rollbackHold = rollbackHold;
    }

    @PostMapping("/deposits")
    ResponseEntity<String> deposit(HttpServletRequest request) throws Exception {
        String idemKey = requireIdemKey(request);
        ObjectNode body = Web.requireJsonBody(request);
        UUID walletId = Web.requireUuid(Json.text(body, "walletId"), "walletId");
        long amount = Money.requireAmount(body.get("amount"));
        String requestHash = Hashes.sha256Hex("POST|/deposits|" + walletId + "|" + amount);
        return respond(idempotency.execute(idemKey, requestHash, 201,
                conn -> deposit.run(conn, walletId, amount, idemKey)));
    }

    @PostMapping("/withdrawals")
    ResponseEntity<String> withdraw(HttpServletRequest request) throws Exception {
        String idemKey = requireIdemKey(request);
        ObjectNode body = Web.requireJsonBody(request);
        UUID walletId = Web.requireUuid(Json.text(body, "walletId"), "walletId");
        long amount = Money.requireAmount(body.get("amount"));
        String requestHash = Hashes.sha256Hex("POST|/withdrawals|" + walletId + "|" + amount);
        return respond(idempotency.execute(idemKey, requestHash, 201,
                conn -> withdraw.run(conn, walletId, amount, idemKey)));
    }

    @PostMapping("/transfers")
    ResponseEntity<String> transfer(HttpServletRequest request) throws Exception {
        String idemKey = requireIdemKey(request);
        ObjectNode body = Web.requireJsonBody(request);
        UUID fromWalletId = Web.requireUuid(Json.text(body, "fromWalletId"), "fromWalletId");
        UUID toWalletId = Web.requireUuid(Json.text(body, "toWalletId"), "toWalletId");
        long amount = Money.requireAmount(body.get("amount"));
        String requestHash = Hashes.sha256Hex(
                "POST|/transfers|" + fromWalletId + "|" + toWalletId + "|" + amount);
        return respond(idempotency.execute(idemKey, requestHash, 201,
                conn -> transfer.run(conn, fromWalletId, toWalletId, amount, idemKey)));
    }

    @PostMapping("/holds")
    ResponseEntity<String> hold(HttpServletRequest request) throws Exception {
        String idemKey = requireIdemKey(request);
        ObjectNode body = Web.requireJsonBody(request);
        UUID walletId = Web.requireUuid(Json.text(body, "walletId"), "walletId");
        long amount = Money.requireAmount(body.get("amount"));
        int ttlSeconds = requireTtlSeconds(body.get("ttlSeconds"));
        String requestHash = Hashes.sha256Hex(
                "POST|/holds|" + walletId + "|" + amount + "|" + ttlSeconds);
        return respond(idempotency.execute(idemKey, requestHash, 201,
                conn -> hold.run(conn, walletId, amount, ttlSeconds, idemKey)));
    }

    @PostMapping("/holds/{id}/commit")
    ResponseEntity<String> commitHold(@PathVariable String id, HttpServletRequest request)
            throws Exception {
        String idemKey = requireIdemKey(request);
        UUID holdId = Web.requireUuid(id, "hold id");
        ObjectNode body = Web.requireJsonBody(request);
        UUID destinationWalletId =
                Web.requireUuid(Json.text(body, "destinationWalletId"), "destinationWalletId");
        String requestHash = Hashes.sha256Hex(
                "POST|/holds/commit|" + holdId + "|" + destinationWalletId);
        return respond(idempotency.execute(idemKey, requestHash, 200,
                conn -> commitHold.run(conn, holdId, destinationWalletId, idemKey)));
    }

    @PostMapping("/holds/{id}/rollback")
    ResponseEntity<String> rollbackHold(@PathVariable String id, HttpServletRequest request)
            throws Exception {
        String idemKey = requireIdemKey(request);
        UUID holdId = Web.requireUuid(id, "hold id");
        Web.readBody(request); // not used, but a half-sent request must not run
        String requestHash = Hashes.sha256Hex("POST|/holds/rollback|" + holdId);
        return respond(idempotency.execute(idemKey, requestHash, 200,
                conn -> rollbackHold.run(conn, holdId, idemKey)));
    }

    @GetMapping("/ledger/entries")
    ResponseEntity<String> listEntries(HttpServletRequest request) throws Exception {
        String walletId = Web.queryParam(request, "walletId");
        int limit = parseLimit(Web.queryParam(request, "limit"));
        List<LedgerEntry> entries = tx.inTx(conn -> walletId == null
                ? ledger.listRecent(conn, limit)
                : ledger.listByWallet(conn,
                        Web.requireUuid(walletId, "walletId"), limit));
        ArrayNode json = Json.array();
        entries.forEach(e -> json.add(e.toJson()));
        return Web.json(200, Json.object().set("entries", json));
    }

    @GetMapping("/ledger/verify")
    ResponseEntity<String> verifyChain() throws Exception {
        return Web.json(200, tx.inTx(ledger::verifyChain).toJson());
    }

    private static String requireIdemKey(HttpServletRequest request) {
        String key = request.getHeader("Idempotency-Key");
        if (key == null || key.isBlank()) {
            throw new ValidationException(
                    "Idempotency-Key header is required on money operations");
        }
        return key.trim();
    }

    private static int requireTtlSeconds(JsonNode jsonValue) {
        if (jsonValue == null || jsonValue.isNull()) {
            throw new ValidationException("ttlSeconds is required");
        }
        if (!jsonValue.isInt()) {
            throw new ValidationException("ttlSeconds must be an integer between 1 and 86400");
        }
        int ttl = jsonValue.intValue();
        if (ttl < 1 || ttl > 86_400) {
            throw new ValidationException("ttlSeconds must be between 1 and 86400");
        }
        return ttl;
    }

    private static int parseLimit(String raw) {
        if (raw == null) {
            return 100;
        }
        try {
            int limit = Integer.parseInt(raw);
            if (limit < 1 || limit > 500) {
                throw new ValidationException("limit must be between 1 and 500");
            }
            return limit;
        } catch (NumberFormatException e) {
            throw new ValidationException("limit must be an integer");
        }
    }

    private static ResponseEntity<String> respond(IdempotencyService.IdemOutcome outcome) {
        return ResponseEntity.status(outcome.status())
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Idempotent-Replay", String.valueOf(outcome.replayed()))
                .body(Json.write(outcome.body()));
    }
}
