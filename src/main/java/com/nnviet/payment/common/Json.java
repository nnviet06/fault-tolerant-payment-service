package com.nnviet.payment.common;

import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.json.JsonReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Reads and writes all JSON of the service: requests, responses, events and stored responses. */
public final class Json {

    // comments and the nesting limit are not Jackson's defaults; they accept what 1.x accepted
    private static final JsonMapper MAPPER = JsonMapper.builder(JsonFactory.builder()
                    .streamReadConstraints(
                            StreamReadConstraints.builder().maxNestingDepth(1000).build())
                    .build())
            .enable(JsonReadFeature.ALLOW_JAVA_COMMENTS)
            .build();

    private Json() {
    }

    public static ObjectNode object() {
        return MAPPER.createObjectNode();
    }

    public static ArrayNode array() {
        return MAPPER.createArrayNode();
    }

    /** Throws if the text is not exactly one JSON object. */
    public static ObjectNode parse(String text) {
        return requireObject(MAPPER.readTree(text));
    }

    /** Same for a request body, which may also be the literal null: returns null for it. */
    public static ObjectNode parse(byte[] body) {
        JsonNode node = MAPPER.readTree(body);
        return node.isNull() ? null : requireObject(node);
    }

    public static String write(JsonNode json) {
        return MAPPER.writeValueAsString(json);
    }

    /** The field as Java text whatever its type, as in 1.x; null if it is missing or null. */
    public static String text(ObjectNode json, String field) {
        JsonNode value = json.get(field);
        return value == null || value.isNull()
                ? null : MAPPER.treeToValue(value, Object.class).toString();
    }

    private static ObjectNode requireObject(JsonNode node) {
        if (node instanceof ObjectNode object) {
            return object;
        }
        throw new IllegalArgumentException("not a JSON object");
    }
}
