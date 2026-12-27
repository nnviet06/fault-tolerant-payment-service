package com.nnviet.payment.testsupport;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The reader must fail on bad input, or a scenario could pass on a response that lost a field. */
class JsonTest {

    private final ObjectNode json = Json.parse(
            "{\"s\":\"5\",\"n\":5000000000,\"f\":5.0,\"b\":false,\"o\":{\"id\":\"x\"},\"a\":[1],"
                    + "\"nil\":null}");

    @Test
    void readsFieldsOfTheRightType() {
        assertEquals("5", Json.text(json, "s"));
        assertEquals(5_000_000_000L, Json.number(json, "n"));
        assertFalse(Json.bool(json, "b"));
        assertEquals("x", Json.text(Json.object(json, "o"), "id"));
        assertEquals(1, Json.array(json, "a").size());
    }

    @Test
    void missingFieldFails() {
        rejects(() -> Json.text(json, "none"));
        rejects(() -> Json.number(json, "none"));
        rejects(() -> Json.bool(json, "none"));
        rejects(() -> Json.object(json, "none"));
        rejects(() -> Json.array(json, "none"));
    }

    @Test
    void wrongTypeFails() {
        rejects(() -> Json.text(json, "n"));
        rejects(() -> Json.text(json, "nil"));
        rejects(() -> Json.number(json, "s"));
        rejects(() -> Json.number(json, "f"));
        rejects(() -> Json.bool(json, "s"));
        rejects(() -> Json.object(json, "a"));
        rejects(() -> Json.array(json, "o"));
    }

    @Test
    void anythingButOneJsonObjectFails() {
        for (String text : new String[] {"", "null", "[]", "\"x\"", "{", "{} {}", "{\"a\":1,\"a\":2}"}) {
            rejects(() -> Json.parse(text));
        }
    }

    private static void rejects(Executable read) {
        assertThrows(IllegalArgumentException.class, read);
    }
}
