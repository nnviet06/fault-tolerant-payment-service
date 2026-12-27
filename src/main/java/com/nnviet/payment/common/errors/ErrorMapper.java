package com.nnviet.payment.common.errors;

import com.nnviet.payment.common.Json;
import io.vertx.ext.web.RoutingContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Turns failures into JSON errors: a DomainException keeps its status and code, anything else is 500.
 * Details of a 500 go to the log, not the client.
 */
public final class ErrorMapper {

    private static final Logger log = LoggerFactory.getLogger(ErrorMapper.class);

    private ErrorMapper() {
    }

    public static void handle(RoutingContext ctx) {
        Throwable failure = ctx.failure();
        DomainException domain = unwrap(failure);
        if (domain != null) {
            respond(ctx, domain.httpStatus(), domain.code(), domain.getMessage());
            return;
        }
        if (failure == null) {
            // ctx.fail(statusCode) without a throwable, e.g. 503 while shutting down
            int status = ctx.statusCode() > 0 ? ctx.statusCode() : 500;
            respond(ctx, status, "HTTP_" + status, "request failed with status " + status);
            return;
        }
        log.error("unhandled failure on {} {}", ctx.request().method(), ctx.request().path(), failure);
        respond(ctx, 500, "INTERNAL_ERROR", "unexpected server error");
    }

    private static DomainException unwrap(Throwable t) {
        if (t instanceof DomainException de) {
            return de;
        }
        if (t != null && t.getCause() instanceof DomainException de) {
            return de;
        }
        return null;
    }

    private static void respond(RoutingContext ctx, int status, String code, String message) {
        ObjectNode body = Json.object()
                .set("error", Json.object().put("code", code).put("message", message));
        ctx.response()
                .setStatusCode(status)
                .putHeader("content-type", "application/json")
                .end(Json.write(body));
    }
}
