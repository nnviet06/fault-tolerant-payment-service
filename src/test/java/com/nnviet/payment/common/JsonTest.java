package com.nnviet.payment.common;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Pins the JSON format of 1.x, which stored responses, events and clients depend on. */
class JsonTest {

    @Test
    void writesFieldsInOrderWithoutExtraEscapes() {
        ObjectNode json = Json.object().put("b", "a/b \"đ\"").put("a", 9_007_199_254_740_993L);
        assertEquals("{\"b\":\"a/b \\\"đ\\\"\",\"a\":9007199254740993}", Json.write(json));
    }

    @Test
    void acceptsCommentsButNothingAfterTheObject() {
        assertEquals("{\"a\":1}", Json.write(Json.parse("/* note */ {\"a\":1} // end")));
        assertThrows(RuntimeException.class, () -> Json.parse("{} {}"));
        assertThrows(RuntimeException.class, () -> Json.parse("[]"));
        assertThrows(RuntimeException.class, () -> Json.parse("null"));
    }

    @Test
    void accepts1000Levels() {
        Json.parse("{\"a\":" + "[".repeat(999) + "]".repeat(999) + "}");
        assertThrows(RuntimeException.class, () -> Json.parse(
                "{\"a\":" + "[".repeat(1000) + "]".repeat(1000) + "}"));
    }

    @Test
    void aRequestBodyMayBeNull() {
        assertNull(Json.parse("null".getBytes(StandardCharsets.UTF_8)));
        assertThrows(RuntimeException.class, () -> Json.parse(new byte[0]));
    }

    @Test
    void readsAnyTypeAsText() {
        ObjectNode json = Json.parse("{\"s\":\"x\",\"i\":42,\"d\":42.50,\"b\":true,"
                + "\"o\":{\"k\":[1,\"v\"]},\"n\":null}");
        assertEquals("x", Json.text(json, "s"));
        assertEquals("42", Json.text(json, "i"));
        assertEquals("42.5", Json.text(json, "d"));
        assertEquals("true", Json.text(json, "b"));
        assertEquals("{k=[1, v]}", Json.text(json, "o"));
        assertNull(Json.text(json, "n"));
        assertNull(Json.text(json, "missing"));
    }
}
