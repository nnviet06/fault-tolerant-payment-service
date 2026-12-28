package com.nnviet.payment.common.web;

import com.nnviet.payment.common.Json;
import com.nnviet.payment.common.errors.ValidationException;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

/** Request/response helpers shared by the controllers. */
public final class Web {

    private static final int MAX_BODY_BYTES = 10 * 1024 * 1024;

    private Web() {
    }

    /** Reads the body as JSON whatever its Content-Type. */
    public static ObjectNode requireJsonBody(HttpServletRequest request) {
        byte[] raw = readBody(request);
        ObjectNode body;
        try {
            body = raw.length == 0 ? null : Json.parse(raw);
        } catch (RuntimeException e) {
            throw new ValidationException("request body must be valid JSON");
        }
        if (body == null) {
            throw new ValidationException("request body is required");
        }
        return body;
    }

    /** Waits for the whole body; over 10 MB is a 413. */
    public static byte[] readBody(HttpServletRequest request) {
        byte[] raw;
        try {
            raw = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        } catch (IOException e) {
            // the client stopped sending or went away
            throw new ValidationException("request body could not be read");
        }
        if (raw.length > MAX_BODY_BYTES) {
            throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE);
        }
        return raw;
    }

    /** Names ignore case, so a filter spelled differently is not silently dropped. */
    public static String queryParam(HttpServletRequest request, String name) {
        Map<String, String[]> params;
        try {
            params = request.getParameterMap();
        } catch (IllegalStateException e) {
            throw new ValidationException("query string is malformed");
        }
        for (Map.Entry<String, String[]> param : params.entrySet()) {
            if (param.getKey().equalsIgnoreCase(name)) {
                return param.getValue()[0];
            }
        }
        return null;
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

    public static ResponseEntity<String> json(int status, ObjectNode body) {
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Json.write(body));
    }
}
