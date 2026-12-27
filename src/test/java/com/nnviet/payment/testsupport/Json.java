package com.nnviet.payment.testsupport;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * JSON for the tests that only see the service from outside, independent of the app's JSON library.
 * Reading is strict: a missing field or a wrong type throws instead of giving a default value.
 */
public final class Json {

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private Json() {
    }

    public static ObjectNode object() {
        return MAPPER.createObjectNode();
    }

    public static ArrayNode array() {
        return MAPPER.createArrayNode();
    }

    /** Throws IllegalArgumentException if the text is not exactly one JSON object. */
    public static ObjectNode parse(String text) {
        JsonNode node;
        try {
            node = MAPPER.readTree(text);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("not valid JSON: " + text, e);
        }
        if (node instanceof ObjectNode object) {
            return object;
        }
        throw new IllegalArgumentException("not a JSON object: " + text);
    }

    public static String text(JsonNode parent, String field) {
        JsonNode node = require(parent, field);
        if (!node.isTextual()) {
            throw wrongType(parent, field, "a string");
        }
        return node.textValue();
    }

    /** Whole numbers only: 5.0 is rejected. */
    public static long number(JsonNode parent, String field) {
        JsonNode node = require(parent, field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw wrongType(parent, field, "a 64-bit integer");
        }
        return node.longValue();
    }

    public static boolean bool(JsonNode parent, String field) {
        JsonNode node = require(parent, field);
        if (!node.isBoolean()) {
            throw wrongType(parent, field, "a boolean");
        }
        return node.booleanValue();
    }

    public static ObjectNode object(JsonNode parent, String field) {
        if (require(parent, field) instanceof ObjectNode object) {
            return object;
        }
        throw wrongType(parent, field, "an object");
    }

    public static ArrayNode array(JsonNode parent, String field) {
        if (require(parent, field) instanceof ArrayNode array) {
            return array;
        }
        throw wrongType(parent, field, "an array");
    }

    private static JsonNode require(JsonNode parent, String field) {
        JsonNode node = parent.get(field);
        if (node == null) {
            throw new IllegalArgumentException("field '" + field + "' is missing in " + parent);
        }
        return node;
    }

    private static IllegalArgumentException wrongType(JsonNode parent, String field,
                                                      String expected) {
        return new IllegalArgumentException(
                "field '" + field + "' is not " + expected + " in " + parent);
    }
}
