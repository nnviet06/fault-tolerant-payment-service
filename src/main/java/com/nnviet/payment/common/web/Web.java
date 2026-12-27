package com.nnviet.payment.common.web;

import com.nnviet.payment.common.errors.ValidationException;
import io.vertx.core.Handler;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;

import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/** Request/response helpers shared by the HTTP handlers. */
public final class Web {

    @FunctionalInterface
    public interface BlockingHandler {
        void handle(RoutingContext ctx) throws Exception;
    }

    private Web() {
    }

    /**
     * Runs a whole request on a pool thread, so the handler may block. What it throws goes to
     * ErrorMapper; a pool that is shutting down answers 503.
     */
    public static Handler<RoutingContext> blocking(Executor requestThreads,
                                                   BlockingHandler handler) {
        return ctx -> {
            try {
                requestThreads.execute(() -> {
                    try {
                        handler.handle(ctx);
                    } catch (Throwable failure) {
                        ctx.fail(failure);
                    }
                });
            } catch (RejectedExecutionException e) {
                ctx.fail(503);
            }
        };
    }

    public static JsonObject requireJsonBody(RoutingContext ctx) {
        JsonObject body;
        try {
            body = ctx.body().asJsonObject();
        } catch (Exception e) {
            throw new ValidationException("request body must be valid JSON");
        }
        if (body == null) {
            throw new ValidationException("request body is required");
        }
        return body;
    }

    public static UUID requireUuid(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw new ValidationException(fieldName + " is required");
        }
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException e) {
            throw new ValidationException(fieldName + " must be a UUID");
        }
    }

    public static void respondJson(RoutingContext ctx, int status, JsonObject body) {
        ctx.response()
                .setStatusCode(status)
                .putHeader("content-type", "application/json")
                .end(body.encode());
    }
}
