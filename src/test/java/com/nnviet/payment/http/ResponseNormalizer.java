package com.nnviet.payment.http;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Replaces values that change on every run with placeholders, after checking their format.
 * The same value always gets the same placeholder, so links between responses are still compared.
 * A value in the wrong format is left as is, and the comparison fails on it.
 */
final class ResponseNormalizer {

    private static final long CLOCK_TOLERANCE_MS = 60_000;
    private static final Pattern UUID = Pattern.compile(
            "\\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\b");
    // the all-zero hash marks the start of a chain, so it is compared as is
    private static final Pattern HASH = Pattern.compile("\\b(?!0{64})[0-9a-f]{64}\\b");
    private static final Pattern TIME = Pattern.compile(
            "\\b\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(\\.\\d{1,9})?)?(?=Z|[+-]\\d{2}:\\d{2})");

    private final long startedAtMs = System.currentTimeMillis();
    private final Map<String, String> placeholders = new HashMap<>();
    private final Map<String, Integer> counters = new HashMap<>();

    /** Shows this id as {@code <id:name>} instead of a number. */
    void name(String id, String name) {
        placeholders.put(id, "<id:" + name + ">");
    }

    /** JSON objects are normalized field by field; any other body is kept as text. */
    Object body(String raw) {
        JsonObject json;
        try {
            json = new JsonObject(raw);
        } catch (RuntimeException e) {
            return text(raw);
        }
        return value("", json);
    }

    String text(String raw) {
        String result = replace(UUID, "id", raw);
        result = replace(HASH, "hash", result);
        return TIME.matcher(result).replaceAll("<time>");
    }

    /** JSON text with sorted keys: field order is ignored, but 5000 and 5000.0 differ. */
    static String canonical(JsonObject json) {
        return ((JsonObject) sorted(json)).encode();
    }

    private Object value(String field, Object value) {
        if (value instanceof JsonObject object) {
            JsonObject result = new JsonObject();
            object.forEach(e -> result.put(e.getKey(), value(e.getKey(), e.getValue())));
            return result;
        }
        if (value instanceof JsonArray array) {
            JsonArray result = new JsonArray();
            array.forEach(item -> result.add(value(field, item)));
            return result;
        }
        if (value instanceof String string) {
            return text(string);
        }
        if (value instanceof Integer || value instanceof Long) {
            long number = ((Number) value).longValue();
            if ("createdAtMs".equals(field) && isRecent(number)) {
                return "<time ms>";
            }
            // row ids keep counting between runs
            if (("seq".equals(field) || "firstBrokenSeq".equals(field)) && number > 0) {
                return placeholder("seq", "seq " + number);
            }
        }
        return value;
    }

    private boolean isRecent(long epochMs) {
        return epochMs >= startedAtMs - CLOCK_TOLERANCE_MS
                && epochMs <= System.currentTimeMillis() + CLOCK_TOLERANCE_MS;
    }

    private String replace(Pattern pattern, String kind, String raw) {
        return pattern.matcher(raw).replaceAll(
                match -> Matcher.quoteReplacement(placeholder(kind, match.group())));
    }

    private String placeholder(String kind, String value) {
        return placeholders.computeIfAbsent(value,
                v -> "<" + kind + ":" + counters.merge(kind, 1, Integer::sum) + ">");
    }

    private static Object sorted(Object value) {
        if (value instanceof JsonObject object) {
            Map<String, Object> fields = new TreeMap<>();
            object.forEach(e -> fields.put(e.getKey(), sorted(e.getValue())));
            JsonObject result = new JsonObject();
            fields.forEach(result::put);
            return result;
        }
        if (value instanceof JsonArray array) {
            JsonArray result = new JsonArray();
            array.forEach(item -> result.add(sorted(item)));
            return result;
        }
        return value;
    }
}
