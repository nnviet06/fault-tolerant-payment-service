package com.nnviet.payment.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.nnviet.payment.testsupport.Json;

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
    JsonNode body(String raw) {
        ObjectNode json;
        try {
            json = Json.parse(raw);
        } catch (IllegalArgumentException e) {
            return TextNode.valueOf(text(raw));
        }
        return value("", json);
    }

    String text(String raw) {
        String result = replace(UUID, "id", raw);
        result = replace(HASH, "hash", result);
        return TIME.matcher(result).replaceAll("<time>");
    }

    /** JSON text with sorted keys: field order is ignored, but 5000 and 5000.0 differ. */
    static String canonical(JsonNode json) {
        return sorted(json).toString();
    }

    private JsonNode value(String field, JsonNode value) {
        if (value instanceof ObjectNode object) {
            ObjectNode result = Json.object();
            object.properties().forEach(
                    e -> result.set(e.getKey(), value(e.getKey(), e.getValue())));
            return result;
        }
        if (value instanceof ArrayNode array) {
            ArrayNode result = Json.array();
            array.forEach(item -> result.add(value(field, item)));
            return result;
        }
        if (value.isTextual()) {
            return TextNode.valueOf(text(value.textValue()));
        }
        if (value.isInt() || value.isLong()) {
            long number = value.longValue();
            if ("createdAtMs".equals(field) && isRecent(number)) {
                return TextNode.valueOf("<time ms>");
            }
            // row ids keep counting between runs
            if (("seq".equals(field) || "firstBrokenSeq".equals(field)) && number > 0) {
                return TextNode.valueOf(placeholder("seq", "seq " + number));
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

    private static JsonNode sorted(JsonNode value) {
        if (value instanceof ObjectNode object) {
            Map<String, JsonNode> fields = new TreeMap<>();
            object.properties().forEach(e -> fields.put(e.getKey(), sorted(e.getValue())));
            ObjectNode result = Json.object();
            fields.forEach(result::set);
            return result;
        }
        if (value instanceof ArrayNode array) {
            ArrayNode result = Json.array();
            array.forEach(item -> result.add(sorted(item)));
            return result;
        }
        return value;
    }
}
